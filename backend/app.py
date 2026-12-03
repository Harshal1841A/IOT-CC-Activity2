"""FastAPI backend simulating API Gateway + Lambdas + EventBridge Scheduler."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import ssl
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException, Response, status
from pydantic import BaseModel, Field

from backend.db import CommandStore, utc_now_iso

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [BACKEND] %(levelname)s %(message)s",
)
log = logging.getLogger("backend")

ROOT_DIR = Path(__file__).resolve().parent.parent
CERTS_DIR = Path(os.getenv("CERTS_DIR", ROOT_DIR / "certs"))
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "8883"))
DB_PATH = os.getenv("DB_PATH", str(ROOT_DIR / "commands.db"))


class CommandRequest(BaseModel):
    device_id: str = Field(..., min_length=1, examples=["pump-042"])
    command_type: str = Field(..., min_length=1, examples=["START_PUMP"])
    command_id: str | None = Field(default=None, description="Optional client-supplied UUID")
    parameters: dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: float = Field(default=10.0, gt=0.1, le=3600.0)


class BackendRuntime:
    def __init__(self, db_path: str | Path = DB_PATH) -> None:
        self.store = CommandStore(db_path)
        self.loop: asyncio.AbstractEventLoop | None = None
        self.timeout_tasks: dict[str, asyncio.Task[None]] = {}
        self.mqtt_connected = asyncio.Event()
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="backend-service",
            protocol=mqtt.MQTTv311,
        )
        self.client.tls_set(
            ca_certs=str(CERTS_DIR / "ca.crt"),
            certfile=str(CERTS_DIR / "backend.crt"),
            keyfile=str(CERTS_DIR / "backend.key"),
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
            log.info("Connected to mTLS MQTT broker at %s:%s", MQTT_HOST, MQTT_PORT)
            client.subscribe("pumps/+/acks/+", qos=1)
            if self.loop:
                self.loop.call_soon_threadsafe(self.mqtt_connected.set)
        else:
            log.error("MQTT connection failed: %s", reason_code)

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except Exception as exc:
            log.warning("Invalid JSON ACK on %s: %s", msg.topic, exc)
            return

        if self.loop:
            self.loop.call_soon_threadsafe(self._handle_ack, msg.topic, payload)

    def _handle_ack(self, topic: str, payload: dict[str, Any]) -> None:
        command_id = payload.get("command_id")
        device_id = payload.get("device_id")
        ack_type = payload.get("ack_type")
        ack_status = payload.get("status")
        timestamp = payload.get("timestamp") or utc_now_iso()
        failure_reason = payload.get("failure_reason")

        if not command_id or not device_id or not ack_type:
            log.warning("Malformed ACK on %s: %s", topic, payload)
            return

        if ack_type == "RECEIPT" and ack_status == "RECEIVED":
            updated = self.store.mark_received(
                device_id=device_id,
                command_id=command_id,
                received_at=timestamp,
            )
            log.info(
                "Receipt ACK command_id=%s device=%s updated=%s",
                command_id,
                device_id,
                updated,
            )
        elif ack_type == "EXECUTION" and ack_status in ("EXECUTED", "FAILED"):
            updated = self.store.mark_terminal(
                device_id=device_id,
                command_id=command_id,
                status=ack_status,
                completed_at=timestamp,
                failure_reason=failure_reason,
            )
            log.info(
                "Execution ACK command_id=%s device=%s status=%s updated=%s reason=%s",
                command_id,
                device_id,
                ack_status,
                updated,
                failure_reason,
            )
            if updated:
                self._cancel_timeout(command_id)
        else:
            log.warning("Unrecognized ACK type/status on %s: %s", topic, payload)

    def _cancel_timeout(self, command_id: str) -> None:
        task = self.timeout_tasks.pop(command_id, None)
        if task and not task.done():
            task.cancel()

    def schedule_timeout(self, device_id: str, command_id: str, timeout_seconds: float) -> None:
        async def _timeout_coro() -> None:
            try:
                await asyncio.sleep(timeout_seconds)
                updated = self.store.mark_terminal(
                    device_id=device_id,
                    command_id=command_id,
                    status="TIMEOUT",
                    failure_reason=f"COMMAND_TIMEOUT: No execution ACK within {timeout_seconds}s",
                )
                if updated:
                    log.warning("Command timed out: command_id=%s device=%s", command_id, device_id)
            except asyncio.CancelledError:
                pass
            finally:
                self.timeout_tasks.pop(command_id, None)

        self.timeout_tasks[command_id] = asyncio.create_task(_timeout_coro())

    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        try:
            self.client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            self.client.loop_start()
            await asyncio.wait_for(self.mqtt_connected.wait(), timeout=10.0)
        except Exception:
            self.client.loop_stop()
            self.store.close()
            raise

    async def stop(self) -> None:
        for task in list(self.timeout_tasks.values()):
            task.cancel()
        self.timeout_tasks.clear()
        self.client.loop_stop()
        self.client.disconnect()
        self.store.close()


def create_app(db_path: str | Path = DB_PATH) -> FastAPI:
    runtime = BackendRuntime(db_path=db_path)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await runtime.start()
        try:
            yield
        finally:
            await runtime.stop()

    app = FastAPI(title="Pump Command Management API", lifespan=lifespan)
    app.state.runtime = runtime

    @app.post("/commands")
    async def submit_command(req: CommandRequest, response: Response) -> dict[str, Any]:
        cmd_id = req.command_id or f"cmd-{uuid.uuid4()}"
        record, created = runtime.store.create_command(
            command_id=cmd_id,
            device_id=req.device_id,
            command_type=req.command_type,
            parameters=req.parameters,
            timeout_seconds=req.timeout_seconds,
        )

        if not created:
            response.status_code = status.HTTP_200_OK
            return {"duplicate": True, "command": record}

        runtime.schedule_timeout(req.device_id, cmd_id, req.timeout_seconds)

        mqtt_payload = {
            "command_id": cmd_id,
            "device_id": req.device_id,
            "command_type": req.command_type,
            "parameters": req.parameters,
            "issued_at": record["created_at"],
            "timeout_seconds": req.timeout_seconds,
        }
        topic = f"pumps/{req.device_id}/commands"
        try:
            info = runtime.client.publish(topic, json.dumps(mqtt_payload), qos=1)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"MQTT publish failed with rc={info.rc}")
            await asyncio.to_thread(info.wait_for_publish, timeout=5.0)
        except Exception as exc:
            runtime._cancel_timeout(cmd_id)
            runtime.store.delete_if_accepted(cmd_id)
            log.error("Failed to publish command_id=%s to %s: %s", cmd_id, topic, exc)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Failed to dispatch command to MQTT broker",
            ) from exc

        log.info("Published command_id=%s to %s", cmd_id, topic)

        response.status_code = status.HTTP_202_ACCEPTED
        return {"duplicate": False, "command": record}

    @app.get("/commands/{command_id}")
    async def get_command(command_id: str) -> dict[str, Any]:
        record = runtime.store.get_command(command_id)
        if not record:
            raise HTTPException(status_code=404, detail="Command not found")
        return record

    @app.get("/commands")
    async def list_commands(device_id: str | None = None) -> list[dict[str, Any]]:
        return runtime.store.list_commands(device_id=device_id)

    return app


app = create_app()
