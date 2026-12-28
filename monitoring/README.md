# TaskMesh Observability

Default health endpoints and runtime flags are unchanged. Metrics scrape endpoints are opt-in.
Activate the `observability` Spring profile in addition to any existing profiles, not in place of them. On backend it exposes Prometheus and metrics to ADMIN JWT only and enables a 30-second aggregate sampler. On worker it opens a separate loopback-only management port (9094; use TASKMESH_WORKER_METRICS_PORT for additional workers). Do not bind worker management externally. Run the existing startup scripts with their normal isolated or development configuration. Never use production credentials for local monitoring.

## Native local Prometheus / Grafana

Install the two tools separately if not already installed. Run from `monitoring/`:

```sh
mkdir -p .local
chmod 700 .local
# Paste a short-lived backend ADMIN JWT without echoing it or putting it in command history.
python3 -c 'import getpass,os,pathlib; os.umask(0o077); pathlib.Path(".local/backend.jwt").write_text(getpass.getpass("Backend ADMIN JWT: "))'
chmod 600 .local/backend.jwt
promtool check config prometheus.yml
prometheus --config.file=prometheus.yml --storage.tsdb.path=data --web.listen-address=127.0.0.1:9090
```

In local Grafana, add a Prometheus datasource at `http://127.0.0.1:9090`, import `taskmesh-dashboard.json`, and select that datasource. Bind Grafana to 127.0.0.1, change default credentials, and do not expose it publicly. Rotate the JWT file when it expires; do not commit tokens. This uses native processes, not additional default Docker containers. For each additional worker add its dedicated management port as a scrape target. Confirm worker and backend target `up` values in Prometheus; then inspect the imported dashboard. Automated tests verify the backend exposition in a Spring MVC test context but do not replace real live scrape/visual verification.

## Semantics

Lifecycle counters are committed event counters, not durable exactly-once totals. Terminal durations are scheduled-to-completed, not attempt runtime. Runtime timers count scheduler calls; degraded/failed/skipped are separate; reported mutations are coordinator summaries, not additive global job totals. The aggregate query uses one PostgreSQL statement and a fixed one-hour window. Worker capacity is durable database capacity, not Redis live availability. Heartbeat overdue is a diagnostic threshold (three configured intervals), not a change to worker presence policy. Distributed attempt duration and status are derived from execution_attempts; local attempts are not represented by that table. Missing duration samples and stale/unavailable snapshots return null or NaN, not zero. No unique IDs are metric labels. Gauges are sampled only on authorized API access or opt-in polling. Large tables may need query-plan/load tuning in a later performance phase.
