# V2X Dashboard

A real-time vehicle tracking dashboard that consumes Basic Safety Messages (BSMs) from the [JPO ODE](https://github.com/usdot-jpo-ode/jpo-ode) Kafka bus and displays vehicle positions on an interactive map.

## Architecture

```
JPO ODE  →  Kafka (topic.OdeBsmJson)  →  Node.js backend  →  WebSocket  →  Browser (Leaflet map)
```

- **Backend**: Node.js (Express + KafkaJS + ws) — consumes BSMs and forwards position data to browser clients via WebSocket
- **Frontend**: Vanilla HTML/JS with [Leaflet.js](https://leafletjs.com/) + OpenStreetMap
- **Deployment**: Docker Compose, attaches to the ODE's Docker network

## Prerequisites

- Docker and Docker Compose
- JPO ODE stack running (`jpo-ode_default` Docker network must exist)

## Quick Start

1. Start the JPO ODE stack first (from the `jpo-ode` directory):
   ```bash
   docker compose up -d
   ```

2. Start the dashboard (from this directory):
   ```bash
   docker compose up --build -d
   ```

3. Open `http://localhost:3000` in your browser.

## Testing with Sample Data

Upload a BSM log file to the ODE to generate messages on the Kafka topic:

```bash
curl -X POST http://localhost:8080/upload/rxMsg.gz \
  -F "file=@/path/to/rxMsg_BSM_and_TIM.gz"
```

Sample files are located in `jpo-ode/data/`.

## Configuration

Environment variables (set in `.env` or `docker-compose.yml`):

| Variable         | Default              | Description                        |
|------------------|----------------------|------------------------------------|
| `KAFKA_BROKER`   | `kafka:9092`         | Kafka broker address               |
| `KAFKA_TOPIC`    | `topic.OdeBsmJson`   | Kafka topic to consume             |
| `DASHBOARD_PORT` | `3000`               | Host port for the dashboard        |

## Useful Commands

```bash
# View live logs
docker compose logs -f v2x-dashboard

# Restart without rebuilding
docker compose restart

# Rebuild and restart (after code changes)
docker compose up --build -d

# Stop
docker compose down
```

## Verify Kafka Messages

```bash
docker exec -it jpo-ode-kafka-1 \
  /opt/bitnami/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic topic.OdeBsmJson \
  --from-beginning \
  --max-messages 5
```

## Notes

- The ODE publishes BSMs with ZSTD compression. The dashboard uses `fzstd` (pure JS) to handle decompression transparently.
- BSM lat/long values from the ODE are integers in 1/10 microdegrees and are converted to decimal degrees (`÷ 10,000,000`).
- The map auto-fits to keep all active vehicles in view using `flyToBounds`.
