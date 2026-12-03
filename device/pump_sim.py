"""Virtual Industrial Water Pump Controller using mTLS MQTT."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import ssl
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PUMP] %(levelname)s %(message)s",
)
log = logging.getLogger("pump_sim")

ROOT_DIR = Path(__file__).resolve().parent.parent


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class VirtualWaterPump:
    """Simulates an industrial water pump PLC with dedup cache and fault interlocks."""

    def __init__(
        self,
        device_id: str = "pump-042",
        host: str = "127.0.0.1",
        port: int = 8883,
        certs_dir: Path | None = None,
        fault_mode: str = "none",
        hang_seconds: float = 0.0,
        dedup_db_path: str | Path | None = None,
        max_dedup_cache: int = 1000,
    ) -> None:
        self.device_id = device_id
        self.host = host
        self.port = port
        self.certs_dir = certs_dir or Path(os.getenv("CERTS_DIR", ROOT_DIR / "certs"))
        self.fault_mode = fault_mode
        self.hang_seconds = hang_seconds
        self.max_dedup_cache = max_dedup_cache

        self.running = False
        self.motor_executions = 0
        self.duplicate_count = 0
        self._seen_commands: OrderedDict[str, tuple[dict[str, Any], dict[str, Any] | None]] = OrderedDict()
        self._dedup_conn = sqlite3.connect(
            str(dedup_db_path) if dedup_db_path else ":memory:",
            check_same_thread=False,
        )
        self._dedup_conn.execute(
            """
            CREATE TABLE IF NOT EXISTS seen_commands (
                command_id TEXT PRIMARY KEY,
                receipt_json TEXT NOT NULL,
                exec_json TEXT,
                updated_at TEXT NOT NULL
            )
            """
        )
        self._dedup_conn.commit()
        for cmd_id, r_json, e_json in self._dedup_conn.execute(
            "SELECT command_id, receipt_json, exec_json FROM seen_commands ORDER BY rowid DESC LIMIT ?",
            (self.max_dedup_cache,),
        ).fetchall()[::-1]:
            self._seen_commands[cmd_id] = (
                json.loads(r_json),
                json.loads(e_json) if e_json else None,
            )

        self._lock = threading.Lock()
        self.connected_event = threading.Event()

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=device_id,
            clean_session=False,
            protocol=mqtt.MQTTv311,
        )
        self.client.tls_set(
            ca_certs=str(self.certs_dir / "ca.crt"),
            certfile=str(self.certs_dir / f"{device_id}.crt"),
            keyfile=str(self.certs_dir / f"{device_id}.key"),
            tls_version=ssl.PROTOCOL_TLS_CLIENT,
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        if reason_code == 0:
            topic = f"pumps/{self.device_id}/commands"
            client.subscribe(topic, qos=1)
            log.info("Pump %s connected (mTLS) and subscribed to %s", self.device_id, topic)
            self.connected_event.set()
        else:
            log.error("Pump %s failed to connect: %s", self.device_id, reason_code)

    def _publish_ack(self, ack_kind: str, payload: dict[str, Any]) -> None:
        topic = f"pumps/{self.device_id}/acks/{ack_kind}"
        info = self.client.publish(topic, json.dumps(payload), qos=1)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            log.warning("Failed to queue %s ACK on %s: rc=%s", ack_kind, topic, info.rc)

    def _record_seen(
        self,
        command_id: str,
        receipt_ack: dict[str, Any],
        exec_ack: dict[str, Any] | None,
    ) -> None:
        self._seen_commands[command_id] = (receipt_ack, exec_ack)
        self._seen_commands.move_to_end(command_id)
        while len(self._seen_commands) > self.max_dedup_cache:
            self._seen_commands.popitem(last=False)
        self._dedup_conn.execute(
            """
            INSERT INTO seen_commands (command_id, receipt_json, exec_json, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(command_id) DO UPDATE SET
                exec_json = COALESCE(excluded.exec_json, seen_commands.exec_json),
                updated_at = excluded.updated_at
            """,
            (
                command_id,
                json.dumps(receipt_ack),
                json.dumps(exec_ack) if exec_ack is not None else None,
                utc_now_iso(),
            ),
        )
        self._dedup_conn.commit()

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            cmd = json.loads(msg.payload.decode("utf-8"))
        except Exception as exc:
            log.warning("Invalid JSON command on %s: %s", msg.topic, exc)
            return

        # Process in worker thread so paho network loop stays responsive
        threading.Thread(target=self._process_command, args=(cmd,), daemon=True).start()

    def _process_command(self, cmd: dict[str, Any]) -> None:
        command_id = cmd.get("command_id")
        command_type = cmd.get("command_type")
        params = cmd.get("parameters") or {}

        if not command_id or not command_type:
            log.warning("Missing command_id or command_type: %s", cmd)
            return

        with self._lock:
            if command_id in self._seen_commands:
                self.duplicate_count += 1
                cached_receipt, cached_exec = self._seen_commands[command_id]
                log.info("Duplicate command_id=%s ignored (replaying cached ACKs)", command_id)
                self._publish_ack("receipt", cached_receipt)
                if cached_exec is not None:
                    self._publish_ack("execution", cached_exec)
                return

            receipt_ack = {
                "command_id": command_id,
                "device_id": self.device_id,
                "ack_type": "RECEIPT",
                "status": "RECEIVED",
                "timestamp": utc_now_iso(),
            }
            self._record_seen(command_id, receipt_ack, None)

        self._publish_ack("receipt", receipt_ack)
        log.info("Sent RECEIPT ACK for %s (%s)", command_id, command_type)

        # Simulate hang / offline delay if requested
        hang = float(params.get("simulate_hang_seconds", self.hang_seconds))
        if hang > 0:
            log.warning("Simulating controller hang for %.2fs on %s", hang, command_id)
            time.sleep(hang)

        # Execute command with safety interlock check
        fault = params.get("simulate_fault", self.fault_mode)
        time.sleep(0.15)  # simulate PLC actuation delay

        if command_type == "START_PUMP":
            if fault == "motor_fault":
                exec_ack = {
                    "command_id": command_id,
                    "device_id": self.device_id,
                    "ack_type": "EXECUTION",
                    "status": "FAILED",
                    "failure_reason": (
                        "MOTOR_FAULT: VFD overcurrent trip detected on phase B (fault_code=E-402)"
                    ),
                    "telemetry_snapshot": {
                        "motor_temp_c": 89.4,
                        "line_pressure_bar": 0.0,
                    },
                    "timestamp": utc_now_iso(),
                }
                log.error("Motor fault on START_PUMP (%s) -> reporting FAILED", command_id)
            else:
                self.running = True
                self.motor_executions += 1
                exec_ack = {
                    "command_id": command_id,
                    "device_id": self.device_id,
                    "ack_type": "EXECUTION",
                    "status": "EXECUTED",
                    "failure_reason": None,
                    "timestamp": utc_now_iso(),
                }
                log.info("Pump started (%s) -> reporting EXECUTED", command_id)
        elif command_type == "STOP_PUMP":
            self.running = False
            self.motor_executions += 1
            exec_ack = {
                "command_id": command_id,
                "device_id": self.device_id,
                "ack_type": "EXECUTION",
                "status": "EXECUTED",
                "failure_reason": None,
                "timestamp": utc_now_iso(),
            }
            log.info("Pump stopped (%s) -> reporting EXECUTED", command_id)
        else:
            exec_ack = {
                "command_id": command_id,
                "device_id": self.device_id,
                "ack_type": "EXECUTION",
                "status": "FAILED",
                "failure_reason": f"UNSUPPORTED_COMMAND: {command_type}",
                "timestamp": utc_now_iso(),
            }

        with self._lock:
            self._record_seen(command_id, receipt_ack, exec_ack)
        self._publish_ack("execution", exec_ack)

    def start(self) -> None:
        self.client.connect(self.host, self.port, keepalive=60)
        self.client.loop_start()
        if not self.connected_event.wait(timeout=10.0):
            raise TimeoutError("Virtual pump timed out connecting to MQTT broker")

    def stop(self) -> None:
        self.client.loop_stop()
        self.client.disconnect()
        self._dedup_conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Virtual Industrial Water Pump Simulator")
    parser.add_argument("--device-id", default="pump-042")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8883)
    parser.add_argument("--fault", choices=["none", "motor_fault"], default="none")
    parser.add_argument("--hang-seconds", type=float, default=0.0)
    args = parser.parse_args()

    pump = VirtualWaterPump(
        device_id=args.device_id,
        host=args.host,
        port=args.port,
        fault_mode=args.fault,
        hang_seconds=args.hang_seconds,
    )
    pump.start()
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        log.info("Shutting down virtual pump...")
        pump.stop()


if __name__ == "__main__":
    main()
