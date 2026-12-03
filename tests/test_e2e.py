"""End-to-end tests for the virtual industrial water pump command system."""

from __future__ import annotations

import json
import socket
import ssl
import subprocess
import time
from pathlib import Path

import paho.mqtt.client as mqtt
import pytest
from fastapi.testclient import TestClient

from backend.app import create_app
from certs.generate_certs import main as generate_certs_main
from device.pump_sim import VirtualWaterPump

ROOT_DIR = Path(__file__).resolve().parent.parent
MOSQUITTO_EXE = Path(r"C:\Program Files (x86)\Mosquitto\mosquitto.exe")


def _wait_for_port(host: str, port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.5)
            if sock.connect_ex((host, port)) == 0:
                return
        time.sleep(0.1)
    raise TimeoutError(f"Port {host}:{port} did not open within {timeout}s")


def _poll_until(client: TestClient, command_id: str, target_statuses: set[str], timeout: float = 8.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        resp = client.get(f"/commands/{command_id}")
        assert resp.status_code == 200
        last = resp.json()
        if last["status"] in target_statuses:
            return last
        time.sleep(0.1)
    raise AssertionError(f"Command {command_id} did not reach {target_statuses}; last={last}")


@pytest.fixture(scope="module")
def certs_ready() -> Path:
    certs_dir = ROOT_DIR / "certs"
    if not (certs_dir / "pump-042.crt").exists():
        generate_certs_main()
    return certs_dir


@pytest.fixture(scope="module")
def mosquitto_broker(certs_ready: Path):
    if not MOSQUITTO_EXE.exists():
        pytest.skip(f"Mosquitto not found at {MOSQUITTO_EXE}")
    proc = subprocess.Popen(
        [str(MOSQUITTO_EXE), "-c", str(ROOT_DIR / "mosquitto" / "mosquitto.conf")],
        cwd=str(ROOT_DIR),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_for_port("127.0.0.1", 8883, timeout=10.0)
        yield proc
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture()
def env(mosquitto_broker, tmp_path: Path):
    db_path = tmp_path / "test_commands.db"
    dedup_path = tmp_path / "pump_dedup.db"
    app = create_app(db_path=db_path)
    pump = VirtualWaterPump(device_id="pump-042", dedup_db_path=dedup_path)
    pump.start()
    try:
        with TestClient(app) as client:
            yield client, pump
    finally:
        pump.stop()


def test_happy_path_start_and_stop(env) -> None:
    client, pump = env
    resp = client.post(
        "/commands",
        json={
            "device_id": "pump-042",
            "command_type": "START_PUMP",
            "parameters": {"target_flow_lpm": 450},
            "timeout_seconds": 5.0,
        },
    )
    assert resp.status_code == 202
    body = resp.json()
    assert body["duplicate"] is False
    cmd_id = body["command"]["command_id"]
    assert body["command"]["status"] == "ACCEPTED"

    final = _poll_until(client, cmd_id, {"EXECUTED", "FAILED", "TIMEOUT"})
    assert final["status"] == "EXECUTED"
    assert final["received_at"] is not None
    assert final["completed_at"] is not None
    assert final["failure_reason"] is None
    assert pump.running is True


def test_motor_fault_records_failed(env) -> None:
    client, pump = env
    resp = client.post(
        "/commands",
        json={
            "device_id": "pump-042",
            "command_type": "START_PUMP",
            "parameters": {"simulate_fault": "motor_fault"},
            "timeout_seconds": 5.0,
        },
    )
    assert resp.status_code == 202
    cmd_id = resp.json()["command"]["command_id"]

    final = _poll_until(client, cmd_id, {"EXECUTED", "FAILED", "TIMEOUT"})
    assert final["status"] == "FAILED"
    assert final["received_at"] is not None
    assert "MOTOR_FAULT" in (final["failure_reason"] or "")
    assert pump.running is False


def test_timeout_and_late_ack_ignored(env) -> None:
    client, _pump = env
    resp = client.post(
        "/commands",
        json={
            "device_id": "pump-042",
            "command_type": "START_PUMP",
            "parameters": {"simulate_hang_seconds": 1.8},
            "timeout_seconds": 0.7,
        },
    )
    assert resp.status_code == 202
    cmd_id = resp.json()["command"]["command_id"]

    timed_out = _poll_until(client, cmd_id, {"TIMEOUT"}, timeout=5.0)
    assert timed_out["status"] == "TIMEOUT"
    assert "COMMAND_TIMEOUT" in (timed_out["failure_reason"] or "")

    # Wait for the delayed EXECUTION ACK to arrive and verify state stays TIMEOUT
    time.sleep(1.5)
    after_late_ack = client.get(f"/commands/{cmd_id}").json()
    assert after_late_ack["status"] == "TIMEOUT"


def test_duplicate_command_prevention_api_and_mqtt(env) -> None:
    client, pump = env
    cmd_id = "cmd-dedup-test-001"
    payload = {
        "device_id": "pump-042",
        "command_id": cmd_id,
        "command_type": "START_PUMP",
        "timeout_seconds": 5.0,
    }

    r1 = client.post("/commands", json=payload)
    assert r1.status_code == 202
    assert r1.json()["duplicate"] is False
    _poll_until(client, cmd_id, {"EXECUTED"})
    assert pump.motor_executions == 1

    # Layer 1: API-level duplicate submission
    r2 = client.post("/commands", json=payload)
    assert r2.status_code == 200
    assert r2.json()["duplicate"] is True
    assert r2.json()["command"]["status"] == "EXECUTED"
    assert pump.motor_executions == 1

    # Layer 2: Simulated MQTT QoS 1 redelivery directly to pump topic
    certs_dir = ROOT_DIR / "certs"
    replay = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="backend-service-replay",
        protocol=mqtt.MQTTv311,
    )
    replay.tls_set(
        ca_certs=str(certs_dir / "ca.crt"),
        certfile=str(certs_dir / "backend.crt"),
        keyfile=str(certs_dir / "backend.key"),
        tls_version=ssl.PROTOCOL_TLS_CLIENT,
    )
    replay.connect("127.0.0.1", 8883, keepalive=30)
    replay.loop_start()
    try:
        info = replay.publish(
            "pumps/pump-042/commands",
            json.dumps(
                {
                    "command_id": cmd_id,
                    "device_id": "pump-042",
                    "command_type": "START_PUMP",
                    "parameters": {},
                }
            ),
            qos=1,
        )
        info.wait_for_publish(timeout=5.0)
        time.sleep(0.4)
    finally:
        replay.loop_stop()
        replay.disconnect()

    assert pump.duplicate_count == 1
    assert pump.motor_executions == 1


def test_mtls_acl_isolation(env) -> None:
    """Verify pump-042's X.509 cert cannot spoof ACKs for another device (pump-999)."""
    client, _pump = env
    certs_dir = ROOT_DIR / "certs"

    # Backend creates a command for pump-999
    r = client.post(
        "/commands",
        json={
            "device_id": "pump-999",
            "command_id": "cmd-acl-spoof-001",
            "command_type": "START_PUMP",
            "timeout_seconds": 1.2,
        },
    )
    assert r.status_code == 202

    # Attacker connects with pump-042's valid cert and tries to publish ACK for pump-999
    spoof = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="pump-042-spoof",
        protocol=mqtt.MQTTv311,
    )
    spoof.tls_set(
        ca_certs=str(certs_dir / "ca.crt"),
        certfile=str(certs_dir / "pump-042.crt"),
        keyfile=str(certs_dir / "pump-042.key"),
        tls_version=ssl.PROTOCOL_TLS_CLIENT,
    )
    spoof.connect("127.0.0.1", 8883, keepalive=30)
    spoof.loop_start()
    try:
        spoof.publish(
            "pumps/pump-999/acks/execution",
            json.dumps(
                {
                    "command_id": "cmd-acl-spoof-001",
                    "device_id": "pump-999",
                    "ack_type": "EXECUTION",
                    "status": "EXECUTED",
                }
            ),
            qos=1,
        )
        time.sleep(0.4)
    finally:
        spoof.loop_stop()
        spoof.disconnect()

    # Mosquitto ACL should have blocked the publish; command must remain ACCEPTED then TIMEOUT
    state = client.get("/commands/cmd-acl-spoof-001").json()
    assert state["status"] != "EXECUTED"
    final = _poll_until(client, "cmd-acl-spoof-001", {"TIMEOUT"}, timeout=3.0)
    assert final["status"] == "TIMEOUT"


def test_persistent_dedup_survives_pump_restart(mosquitto_broker, tmp_path: Path) -> None:
    """Verify dedup cache persisted in SQLite prevents re-execution after pump restart."""
    db_path = tmp_path / "restart_commands.db"
    dedup_path = tmp_path / "restart_pump_dedup.db"
    certs_dir = ROOT_DIR / "certs"
    app = create_app(db_path=db_path)

    with TestClient(app) as client:
        pump1 = VirtualWaterPump(device_id="pump-042", dedup_db_path=dedup_path)
        pump1.start()
        try:
            r = client.post(
                "/commands",
                json={
                    "device_id": "pump-042",
                    "command_id": "cmd-restart-001",
                    "command_type": "START_PUMP",
                    "timeout_seconds": 5.0,
                },
            )
            assert r.status_code == 202
            _poll_until(client, "cmd-restart-001", {"EXECUTED"})
            assert pump1.motor_executions == 1
        finally:
            pump1.stop()

        # Restart pump with same persistent dedup DB and replay the MQTT command
        pump2 = VirtualWaterPump(device_id="pump-042", dedup_db_path=dedup_path)
        pump2.start()
        try:
            replay = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id="backend-service-replay2",
                protocol=mqtt.MQTTv311,
            )
            replay.tls_set(
                ca_certs=str(certs_dir / "ca.crt"),
                certfile=str(certs_dir / "backend.crt"),
                keyfile=str(certs_dir / "backend.key"),
                tls_version=ssl.PROTOCOL_TLS_CLIENT,
            )
            replay.connect("127.0.0.1", 8883, keepalive=30)
            replay.loop_start()
            try:
                info = replay.publish(
                    "pumps/pump-042/commands",
                    json.dumps(
                        {
                            "command_id": "cmd-restart-001",
                            "device_id": "pump-042",
                            "command_type": "START_PUMP",
                            "parameters": {},
                        }
                    ),
                    qos=1,
                )
                info.wait_for_publish(timeout=5.0)
                time.sleep(0.4)
            finally:
                replay.loop_stop()
                replay.disconnect()

            assert pump2.duplicate_count == 1
            assert pump2.motor_executions == 0
        finally:
            pump2.stop()
