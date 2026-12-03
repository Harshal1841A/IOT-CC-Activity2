"""Live end-to-end demonstration of the Industrial Water Pump Command System."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT_DIR = Path(__file__).resolve().parent
MOSQUITTO_EXE = Path(r"C:\Program Files (x86)\Mosquitto\mosquitto.exe")
PYTHON_EXE = sys.executable


def wait_for_port(host: str, port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex((host, port)) == 0:
                return
        time.sleep(0.1)
    raise TimeoutError(f"Timed out waiting for {host}:{port}")


def poll_command(client: httpx.Client, command_id: str, terminal: set[str], timeout: float = 6.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = client.get(f"/commands/{command_id}")
        r.raise_for_status()
        data = r.json()
        if data["status"] in terminal:
            return data
        time.sleep(0.1)
    raise TimeoutError(f"Command {command_id} did not reach {terminal}")


def main() -> None:
    demo_db = ROOT_DIR / "demo_commands.db"
    if demo_db.exists():
        demo_db.unlink()

    env = os.environ.copy()
    env["DB_PATH"] = str(demo_db)

    print("1. Starting Mosquitto mTLS broker on 127.0.0.1:8883...")
    mosq = subprocess.Popen(
        [str(MOSQUITTO_EXE), "-c", str(ROOT_DIR / "mosquitto" / "mosquitto.conf")],
        cwd=str(ROOT_DIR),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    wait_for_port("127.0.0.1", 8883)

    print("2. Starting FastAPI backend on http://127.0.0.1:8000...")
    api = subprocess.Popen(
        [PYTHON_EXE, "-m", "uvicorn", "backend.app:app", "--host", "127.0.0.1", "--port", "8000"],
        cwd=str(ROOT_DIR),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    wait_for_port("127.0.0.1", 8000)

    print("3. Starting Virtual Water Pump (pump-042) over mTLS...\n")
    pump = subprocess.Popen(
        [PYTHON_EXE, str(ROOT_DIR / "device" / "pump_sim.py"), "--device-id", "pump-042"],
        cwd=str(ROOT_DIR),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    time.sleep(1.0)

    try:
        with httpx.Client(base_url="http://127.0.0.1:8000", timeout=5.0) as client:
            # Scenario 1: Happy path
            print("--- Scenario 1: START_PUMP (Normal) ---")
            r1 = client.post(
                "/commands",
                json={
                    "device_id": "pump-042",
                    "command_id": "cmd-demo-001",
                    "command_type": "START_PUMP",
                    "parameters": {"target_flow_lpm": 450},
                    "timeout_seconds": 5.0,
                },
            )
            print("POST /commands ->", r1.status_code, r1.json()["command"]["status"])
            res1 = poll_command(client, "cmd-demo-001", {"EXECUTED", "FAILED", "TIMEOUT"})
            print("Final DB state ->", json.dumps(res1, indent=2))

            # Scenario 2: Motor fault -> FAILED
            print("\n--- Scenario 2: START_PUMP (Motor Fault) ---")
            r2 = client.post(
                "/commands",
                json={
                    "device_id": "pump-042",
                    "command_id": "cmd-demo-002",
                    "command_type": "START_PUMP",
                    "parameters": {"simulate_fault": "motor_fault"},
                    "timeout_seconds": 5.0,
                },
            )
            print("POST /commands ->", r2.status_code, r2.json()["command"]["status"])
            res2 = poll_command(client, "cmd-demo-002", {"EXECUTED", "FAILED", "TIMEOUT"})
            print("Final DB state ->", json.dumps(res2, indent=2))

            # Scenario 3: Timeout
            print("\n--- Scenario 3: START_PUMP (Controller Hang -> TIMEOUT) ---")
            r3 = client.post(
                "/commands",
                json={
                    "device_id": "pump-042",
                    "command_id": "cmd-demo-003",
                    "command_type": "START_PUMP",
                    "parameters": {"simulate_hang_seconds": 1.6},
                    "timeout_seconds": 0.6,
                },
            )
            print("POST /commands ->", r3.status_code, r3.json()["command"]["status"])
            res3 = poll_command(client, "cmd-demo-003", {"TIMEOUT"})
            print("Final DB state ->", json.dumps(res3, indent=2))

            # Scenario 4: Duplicate command prevention
            print("\n--- Scenario 4: Duplicate command_id (cmd-demo-001) ---")
            r4 = client.post(
                "/commands",
                json={
                    "device_id": "pump-042",
                    "command_id": "cmd-demo-001",
                    "command_type": "START_PUMP",
                    "timeout_seconds": 5.0,
                },
            )
            print("POST /commands ->", r4.status_code, "duplicate=", r4.json()["duplicate"], "status=", r4.json()["command"]["status"])

            print("\n--- Command Ledger Summary (GET /commands) ---")
            for row in client.get("/commands").json():
                print(
                    f"  {row['command_id']} | {row['device_id']} | {row['command_type']} | "
                    f"status={row['status']} | reason={row['failure_reason']}"
                )
    finally:
        for proc in (pump, api, mosq):
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
        if demo_db.exists():
            demo_db.unlink()
        print("\nCleanly stopped virtual pump, backend API, and Mosquitto broker.")


if __name__ == "__main__":
    main()
