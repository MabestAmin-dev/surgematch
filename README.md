# SurgeMatch

A multi-service surge matching playground featuring a Java simulator, a Go-based matcher, and first-class observability.

## Capabilities
- **Event pipeline:** Kafka topics `rider_events`, `driver_events`, `matches` orchestrate the full matching lifecycle.
- **Redis-backed state:** Geospatial indexing (`GEOADD/GEORADIUS`) keeps the nearest drivers hot and prunes stale entries automatically.
- **Heuristic matcher:** The Go matcher estimates pickup ETA, produces match artifacts, and publishes structured events.
- **Ops tooling:** Prometheus metrics, Grafana dashboards, and now a lightweight HTTP API for inspecting matches and drivers.

## Architecture at a Glance
```
Java simulator ──► Kafka (riders/drivers)
			  │
			  ▼
		  Go matcher + Redis ◄── Prometheus/Grafana
			  │
			  ▼
		     Kafka `matches`
```

### Matcher configuration (env vars)
| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka bootstrap servers |
| `REDIS_ADDR` | `localhost:6379` | Redis endpoint |
| `METRICS_PORT` | `2112` | Prometheus scrape port |
| `HTTP_PORT` | `8080` | Public HTTP API for driver/match introspection |
| `MATCH_RADIUS_METERS` | `1200` | Search radius for candidate drivers |
| `MAX_DRIVER_RESULTS` | `25` | Maximum driver candidates to evaluate per rider |
| `DRIVER_TTL` | `10m` | Time-to-live before drivers are evicted from Redis |

## Running the stack
```bash
docker compose up --build

# Useful endpoints
# Grafana:   http://localhost:3000 (admin / admin on first run)
# Prometheus: http://localhost:9090
# Matcher metrics: http://localhost:2112/metrics
# Matcher API:     http://localhost:8080/
```

## HTTP API quick tour
- `GET /matches/rider/{riderID}` – latest match record for a rider.
- `GET /matches/driver/{driverID}` – match currently assigned to a driver.
- `GET /drivers/{driverID}` – last known driver state (lat/lon/timestamp).

## Metrics highlights
- `surgematch_messages_total{topic,status}` – Kafka consumption with dedupe insights.
- `surgematch_process_latency_ms` – end-to-end processing time per event.
- `surgematch_match_distance_m` – pickup distance histogram (meters).
- `surgematch_match_eta_seconds` – estimated pickup ETA histogram (seconds).
- `surgematch_matches_total` – cumulative matches produced.

## Next steps
- Harden consumer with retry/DLQ strategy and circuit breaking around Redis.
- Expand matcher heuristics with surge pricing inputs and driver preferences.
- Add contract tests + load tests for high-volume simulation scenarios.