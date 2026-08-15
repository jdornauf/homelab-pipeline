# Homelab Streaming Pipeline

A self-contained streaming data pipeline for a homelab (Proxmox + Docker), built with **Kafka-compatible messaging (Redpanda)**, a **GCP Pub/Sub emulator**, **Apache Beam** running on a real **Apache Flink** cluster, and **Postgres** as the durable store.

Two input sources feed a single pipeline that:
1. Writes every raw event to a durable `events` table.
2. Groups events sharing a `business_id` field, merges them into a business object, upserts the result into a `business_objects` table, and publishes it back out to Pub/Sub.

See [`architecture-context.drawio`](./architecture-context.drawio) for the full system diagram (open with [diagrams.net](https://app.diagrams.net)).

## Stack

| Component | Role |
|---|---|
| [Redpanda](https://redpanda.com) | Kafka-API-compatible broker (input source #1) |
| GCP Pub/Sub emulator | Input source #2, and output sink for business objects |
| [Apache Beam](https://beam.apache.org) (Python SDK, portable runner) | Stream processing logic |
| [Apache Flink](https://flink.apache.org) | Distributed execution engine for the Beam pipeline |
| Postgres 16 | Durable storage for raw events and merged business objects |
| Redpanda Console / Adminer | Web UIs for inspecting topics / the database |

## Prerequisites

- Docker + Docker Compose (Docker Desktop on Mac/Windows, or Docker Engine on Linux/Proxmox)
- On Apple Silicon (M1/M2/M3): a couple of images are `amd64`-only and run under emulation — already pinned via `platform: linux/amd64` in `docker-compose.yml`. Remove those pins if deploying on x86.
- At least 4 CPUs / 6–8 GB RAM allocated to Docker (Flink + Beam + everything else is not lightweight).

## Quick start

```bash
# 0. Set up local environment variables (Postgres credentials)
cp .env.example .env
# edit .env if you want a different password — defaults work out of the box

# 1. Bring up the infrastructure
docker compose up -d redpanda redpanda-console pubsub-emulator postgres adminer jobmanager taskmanager beam-job-server beam-worker-pool

# 2. Confirm everything is healthy
docker compose ps

# 3. Build and submit the pipeline (stays attached — it's a streaming job, it won't exit)
docker compose build beam-pipeline beam-worker-pool
docker compose up beam-pipeline
```

## Web UIs

| Service | URL |
|---|---|
| Redpanda Console | http://localhost:18080 |
| Flink Web UI | http://localhost:8084 |
| Adminer (Postgres) | http://localhost:8083 |

Adminer login: System `PostgreSQL`, Server `postgres`, Username `homelab`, Password `changeme`, Database `pipeline`.

## Sending test events

**Via Kafka/Redpanda:**
```bash
docker exec -it redpanda rpk topic create my-topic   # first time only
docker exec -it redpanda rpk topic produce my-topic
```
Then type a JSON line and press Enter, e.g.:
```json
{"business_id": "order-1", "status": "created", "customer": "alice"}
```

**Via Pub/Sub emulator** (the `gcloud` CLI does *not* honor `PUBSUB_EMULATOR_HOST` — use the Python client library instead, e.g. via the pipeline's own image):
```bash
docker compose run --rm -e PUBSUB_EMULATOR_HOST=pubsub-emulator:8085 beam-pipeline python -c "
from google.cloud import pubsub_v1
from google.api_core.exceptions import AlreadyExists
import json

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path('local-project', 'incoming-events')
try:
    publisher.create_topic(request={'name': topic_path})
except AlreadyExists:
    pass

data = json.dumps({'business_id': 'order-1', 'status': 'shipped'}).encode('utf-8')
future = publisher.publish(topic_path, data=data)
print('Published:', future.result(timeout=10))
"
```

## Checking results

```bash
# Raw events (every message from either source)
docker exec -it postgres psql -U homelab -d pipeline -c "SELECT * FROM events;"

# Merged business objects
docker exec -it postgres psql -U homelab -d pipeline -c "SELECT business_key, event_count, payload FROM business_objects;"
```

Events sharing the same `business_id` get merged into one business object within ~5–30 seconds (configurable via `COMBINE_EARLY_FIRING_SECONDS` / `COMBINE_WINDOW_SECONDS`), and the result is also published back to the `business-objects` Pub/Sub topic.

## Configuration

All pipeline behavior is controlled via environment variables on the `beam-pipeline` service in `docker-compose.yml`:

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_TOPIC` | `my-topic` | Kafka/Redpanda input topic |
| `PUBSUB_INPUT_TOPIC` / `PUBSUB_INPUT_SUBSCRIPTION` | `incoming-events` / `incoming-events-sub` | Pub/Sub input topic + subscription |
| `PUBSUB_OUTPUT_TOPIC` | `business-objects` | Where merged business objects get published |
| `BUSINESS_KEY_FIELD` | `business_id` | JSON field used to group/merge events |
| `COMBINE_WINDOW_SECONDS` | `30` | Fixed window size for the merge step |
| `COMBINE_EARLY_FIRING_SECONDS` | `5` | How often partial merge results fire before window close |

## Architecture notes

- **Events without `business_id`** still land in the raw `events` table, but are skipped from the merge path (there's no key to group them by).
- **Merge strategy** is a shallow dict merge — later events overwrite earlier fields with the same name (last-write-wins), and `source_events` in the resulting business object retains the full list of raw events that contributed to it.
- **Postgres resilience**: both write paths reconnect automatically once if the connection drops (e.g. Postgres restarts) rather than crashing the whole pipeline.
- **Why a separate SDK worker pool?** Flink's TaskManager executes the actual Python `DoFn` code by calling out to a long-lived worker process (`beam-worker-pool`), not by calling back into the one-shot `beam-pipeline` submitter container. `beam-worker-pool` shares TaskManager's network namespace (`network_mode: service:taskmanager`) so their control-channel handshake resolves correctly across containers.

## Repo structure

```
.
├── docker-compose.yml       # Full stack definition
├── Dockerfile.beam          # Image for beam-pipeline & beam-worker-pool
├── pipeline.py               # The actual Beam pipeline
├── init.sql                  # Postgres schema (events, business_objects)
└── architecture-context.drawio  # System architecture diagram
```

## Known limitations

- The Pub/Sub emulator has no persistence — topics/subscriptions are recreated automatically by the pipeline on startup, but any in-flight messages are lost on container restart.
- `gcloud pubsub` CLI commands only ever talk to real GCP, never the emulator — use the Python client library for manual testing (see above).
- This is a homelab/dev setup, not hardened for production: default credentials, no TLS, no auth on any of the web UIs.
