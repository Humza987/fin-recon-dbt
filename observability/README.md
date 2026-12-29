# Observability & Streaming Stack

Local containerized stack combining **Redpanda** (Kafka-compatible broker), **Prometheus**, **Pushgateway**, and **Grafana** to monitor pipeline execution, reconciliation metrics, and simulated intraday GL event streaming.

## Service Endpoints
| Service | Endpoint | Notes |
|---|---|---|
| **Grafana** | http://localhost:3000 | Default credentials: `admin` / `admin`; dashboard folder **Fin Recon** |
| **Prometheus** | http://localhost:9090 | Scrapes Pushgateway and Redpanda every 15 seconds |
| **Pushgateway** | http://localhost:9091 | Receives pushed metrics from batch scripts and dbt runs |
| **Redpanda (Kafka API)** | `localhost:19092` | Broker metrics exposed at http://localhost:9644/public_metrics |

## Usage
1. **Start the stack:**
   ```powershell
   cd observability
   docker compose up -d
   ```
2. **Push dbt execution metrics** (reads `target/run_results.json`):
   ```powershell
   cd ..
   python observability/scripts/push_dbt_metrics.py
   ```
3. **Validate reconciliation counts and push finance metrics:**
   ```powershell
   python observability/scripts/push_recon_business_metrics.py
   ```
4. **Run the simulated Kafka GL event stream** (separate terminals):
   ```powershell
   pip install kafka-python-ng
   python observability/scripts/kafka_producer.py
   ```
   ```powershell
   python observability/scripts/kafka_consumer.py
   ```
5. **View dashboard:** open http://localhost:3000 → **Dashboards → Fin Recon → Fin Recon — dbt + Kafka Overview**.
6. **Shut down:**
   ```powershell
   cd observability
   docker compose down
   ```

## Notes
- Grafana datasource and dashboard definitions are provisioned as code under `grafana/provisioning/`.
- Streaming events published to `sap.gl.events` are simulated for pipeline telemetry and are currently decoupled from Databricks `raw` ingestion.
