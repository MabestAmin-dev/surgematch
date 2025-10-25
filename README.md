# SurgeMatch (starter)

A minimal rider–driver matching simulator with Kafka + Redis and Prometheus metrics.

## What it does
- Java simulator produces `rider_events` and `driver_events` to Kafka.
- Go matcher consumes events, tracks available drivers in Redis, and emits `matches` events.
- Idempotency via Redis `SETNX` per event key.
- Basic backpressure by limiting consumer buffering and synchronous production.
- Metrics exposed at `:2112/metrics` (Prometheus scrapes; Grafana included).

## Run
```bash
docker compose up --build
# Grafana: http://localhost:3000 (admin / admin on first run)
# Prometheus: http://localhost:9090
# Matcher metrics: http://localhost:2112/metrics
```
## Topics
- `rider_events`, `driver_events`, `matches`

## TODO
- Add gRPC query API to matcher for match lookups.
- Add geo proximity queues and distance-aware matching.
- Add canary + alerting rules in Prometheus/Grafana.