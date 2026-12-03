# Industrial Water Pump Command Management Simulation

Local zero-cost Python simulation of the AWS IoT Core + API Gateway/Lambda + DynamoDB + EventBridge Scheduler architecture.

## Project Structure

- `certs/generate_certs.py` — Generates local Root CA, Mosquitto server cert, `backend-service` client cert, and `pump-042` X.509 device cert.
- `mosquitto/mosquitto.conf` & `mosquitto/acl.conf` — Eclipse Mosquitto broker with TLS 1.2+ mutual authentication (`require_certificate true`) and per-device ACLs (`%u` CN mapping).
- `backend/db.py` — SQLite command ledger enforcing monotonic state transitions (`ACCEPTED` -> `RECEIVED` -> `EXECUTED` | `FAILED` | `TIMEOUT`).
- `backend/app.py` — FastAPI command API, mTLS MQTT client, ACK processor, and per-command `asyncio` timeout scheduler.
- `device/pump_sim.py` — Virtual industrial water pump controller with deduplication cache and fault/hang simulation modes.
- `tests/test_e2e.py` — End-to-end pytest suite covering happy path, `START_PUMP` motor fault (`FAILED`), timeout + late-ACK rejection, and API/MQTT duplicate prevention.

## Quick Start (PowerShell)

1. **Generate X.509 certificates**:
   ```powershell
   .\.venv\Scripts\python.exe certs\generate_certs.py
   ```
2. **Run automated end-to-end tests**:
   ```powershell
   .\.venv\Scripts\python.exe -m pytest -v
   ```
3. **Manual interactive run** (3 terminals):
   - Terminal 1 (Mosquitto mTLS broker):
     `& "C:\Program Files (x86)\Mosquitto\mosquitto.exe" -c mosquitto\mosquitto.conf`
   - Terminal 2 (Backend API):
     `.\.venv\Scripts\python.exe -m uvicorn backend.app:app --port 8000`
   - Terminal 3 (Virtual Pump in motor-fault mode):
     `.\.venv\Scripts\python.exe device\pump_sim.py --device-id pump-042 --fault motor_fault`
