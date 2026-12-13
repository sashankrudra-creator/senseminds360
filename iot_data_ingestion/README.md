# SenseMinds 360 GCB-4 Gas Monitoring – MQTT Ingestion & Handoff API

Offline-first local MQTT pipeline and read API matching the v1 team-handoff specification (`gas.device`, `gas.reading`, `gas.processing_batch`).

## Architecture

```text
GCB-4 Transmitters (RS-485 / Modbus RTU)
  -> Raspberry Pi Gateway (SQLite outbox + reading_id UUID + MQTT QoS 1)
  -> Local Mosquitto Broker (port 1883, LAN)
  -> subscriber.py -> PostgreSQL (gas.device, gas.reading, gas.processing_batch)
                   -> publishes commit ACK to iot/gcb4/ack
  -> FastAPI (api.py) -> GET /api/v1/gas/readings (for Processing / Frontend)
```

## Running Locally (CMD)

1. **Start Ingestion Subscriber (writes to PostgreSQL & sends ACKs):**
   ```cmd
   cd /d D:\aismartlive\iot_data_ingestion
   venv\Scripts\activate.bat
   set DB_BACKEND=postgres
   set DATABASE_URL=postgresql://postgres:<YOUR_POSTGRES_PASSWORD>@127.0.0.1:5432/iot_gas_monitoring
   set MQTT_USERNAME=iot_pi
   set MQTT_PASSWORD=<YOUR_MQTT_PASSWORD>
   python subscriber.py
   ```

2. **Start FastAPI Read Server (`GET /api/v1/gas/readings`):**
   ```cmd
   cd /d D:\aismartlive\iot_data_ingestion
   venv\Scripts\activate.bat
   set DB_BACKEND=postgres
   set DATABASE_URL=postgresql://postgres:<YOUR_POSTGRES_PASSWORD>@127.0.0.1:5432/iot_gas_monitoring
   uvicorn api:app --host 0.0.0.0 --port 8000
   ```
   Open interactive docs at http://127.0.0.1:8000/docs

## Automated Tests

```cmd
venv\Scripts\python.exe -m unittest discover -p "test_*.py" -v
```
