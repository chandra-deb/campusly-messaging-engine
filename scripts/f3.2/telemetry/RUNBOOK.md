# F3.2 role-local telemetry runbook

This runbook is for one disposable Linux role host at a time.  It does not
provision cloud guests, use provider APIs, touch production, or assume Docker.
Run every command from the repository root unless a step says otherwise.

## 1. Preflight

```bash
python3 --version                     # 3.11+; 3.12 tested
test -d /sys/fs/cgroup && test -f /sys/fs/cgroup/cgroup.controllers
command -v psql || true               # optional, PostgreSQL source only
command -v ping || true               # optional, ICMP block only
command -v openssl || true            # tests only
```

The collector reads cgroup v2, `/proc` and `/sys`.  It binds no listener and
opens only loopback service sockets.  A role host that cannot provide cgroup v2
should run with `--no-cgroup` and record that decision; the gate will warn.

## 2. Private service credentials

Only the PostgreSQL and Redis role hosts, or a role host that runs them, need
this file.  Keep it outside the evidence directory and outside the repository.

```bash
install -d -m 700 "$HOME/.config/f3.2"
install -m 600 /dev/null "$HOME/.config/f3.2/services.env"
cat > "$HOME/.config/f3.2/services.env" <<'EOF'
F3_PG_DSN=postgresql://f32_telemetry:REPLACE_ME@127.0.0.1:5432/messaging?sslmode=disable
F3_REDIS_URL=redis://monitor:REPLACE_ME@127.0.0.1:6379/0
EOF
chmod 600 "$HOME/.config/f3.2/services.env"
```

Create dedicated read-only roles once, using an administrator connection on the
database host:

```sql
CREATE ROLE f32_telemetry LOGIN PASSWORD 'REPLACE_ME';
GRANT CONNECT ON DATABASE messaging TO f32_telemetry;
GRANT pg_monitor TO f32_telemetry;
ALTER ROLE f32_telemetry SET default_transaction_read_only = on;
-- Only if pg_stat_statements is installed and the extension owner allows it:
GRANT SELECT ON public.pg_stat_statements TO f32_telemetry;
```

Redis ACL (the same observer shape used by F3.1, with a different name):

```text
ACL SETUSER monitor on >REPLACE_ME resetchannels -@all +ping +info +pubsub|numsub
```

The telemetry client also sets `default_transaction_read_only=on` in
`PGOPTIONS`, so a mistaken write fails even if the role is over-privileged.
Never put a password on a command line.  The accepted forms are the private env
file above or specially named process variables.

## 3. Name the clock domain

Pick one explicit, stable identity per role-host boot:

```bash
export RUN_ID="f3.2-$(date -u +%Y%m%dT%H%M%SZ)"
export ROLE="api"
export HOST_ALIAS="api-a"
export CLOCK_DOMAIN="$RUN_ID/$ROLE/$HOST_ALIAS/monotonic"
```

Do not use a provider hostname, IP, public DNS name or a value reused after a
reboot.  Every record carries this ID and a wall+monotonic bracket.  The
controller records its synchronization uncertainty separately and passes
`--sync-uncertainty-ns`; telemetry never subtracts clocks from different
domains.

## 4. Qualify the role host

Run the gate before any pilot or measured trial, after stopping unrelated
services.  The defaults are provisional; override floors only with a recorded
decision.

```bash
python3 scripts/f3.2/telemetry/host_gate.py \
  --role "$ROLE" \
  --clock-domain "$CLOCK_DOMAIN" \
  --host-alias "$HOST_ALIAS" \
  --seconds 30 \
  --data-path /srv/f3.2/pgdata \
  --fsync-path /srv/f3.2/pgdata \
  --output "runs/$RUN_ID/host/$ROLE.json"
```

Role notes:

- **PostgreSQL role:** use `--data-path` and `--fsync-path` on the durable data
  mount.  fsync is enabled by default for `--role postgres`.
- **Generator role:** do not add `--require-docker`; Docker is not used.  Use
  `--docker skip` to make that explicit.
- **Compose hosts:** `--docker auto` records Docker if present and does not fail
  if absent.  Use `--docker require` only when the run truly depends on Docker.
- **Containers:** select the target with `--cgroup-pid PID` or
  `--cgroup-path PATH` (relative to the cgroup mount); do not guess a Compose
  path.
- `--require-cgroup` makes a missing v2 mount fatal instead of a warning.

Exit 0 means PASS (or WARN without `--strict`), 1 means FAIL, 2 means invalid
arguments.  Preserve WARN and FAIL reports; do not rerun until the report is
green.

## 5. Choose local ops endpoints

Only loopback endpoints are accepted.  Use the administrative path, not a
public service port:

```bash
# API host (API and worker)
--ops api=http://127.0.0.1:8090/metrics \
--ops worker=http://127.0.0.1:8091/metrics

# Edge host
--ops edge=http://127.0.0.1:8093/metrics
```

Add metric prefixes with `--metric-prefix`; the default is `messaging_`.
Do not point `--ops` at a public listener, a reverse proxy or an exporter that
carries high-cardinality labels.  Unknown labels are dropped.

## 6. Start the collector

Start it before admissions/load and stop it with a stop file after drain.  The
`--stop-file` may not exist at start.

```bash
mkdir -p "runs/$RUN_ID/raw/telemetry"
touch "runs/$RUN_ID/run/collector.stop"
rm -f "runs/$RUN_ID/run/collector.stop"
```

API/worker host example:

```bash
python3 scripts/f3.2/telemetry/collector.py \
  --role api \
  --clock-domain "$CLOCK_DOMAIN" \
  --host-alias "$HOST_ALIAS" \
  --run-id "$RUN_ID" --cell C --rep 1 \
  --out "runs/$RUN_ID/raw/telemetry/api.jsonl" \
  --interval 1.0 \
  --duration 300 \
  --stop-file "runs/$RUN_ID/run/collector.stop" \
  --ops api=http://127.0.0.1:8090/metrics \
  --ops worker=http://127.0.0.1:8091/metrics \
  --service-env "$HOME/.config/f3.2/services.env" \
  --pg-psql /usr/bin/psql \
  --rooms-file "runs/$RUN_ID/private/rooms.txt" \
  --cgroup-pid <api-or-worker-scope-pid>
```

If API and worker share a host but need separate cgroup samples, run one
collector per service scope (different `--out` files and `--cgroup-pid`
values), or select the parent systemd/cgroup slice explicitly with
`--cgroup-path`.  Do not guess a Compose project path; the controller passes
the measured PID.  Omit the selector only when the collector's own cgroup is
the intended scope; record that choice.

Generator example (no database, broker, Docker or cgroup assumption):

```bash
python3 scripts/f3.2/telemetry/collector.py \
  --role generator \
  --clock-domain "$CLOCK_DOMAIN" \
  --host-alias "$HOST_ALIAS" \
  --run-id "$RUN_ID" --cell C --rep 1 \
  --out "runs/$RUN_ID/raw/telemetry/generator.jsonl" \
  --interval 1.0 \
  --duration 300 \
  --stop-file "runs/$RUN_ID/run/collector.stop" \
  --no-pg --no-redis \
  --nic eth0 \
  --cgroup-pid <generator-scope-pid>
```

Set `--cgroup-pid` to the measured generator's scope when the controller knows
it; otherwise omit it (the collector's own cgroup) and record that limitation.
The generator role never needs Docker or a database/broker credential.

PostgreSQL role: add `--service-env`, `--pg-psql`, `--pg-data-path` and
`--no-redis`.  Redis role: add `--service-env`, `--rooms-file` and `--no-pg`.
If `pg_stat_statements` is not installed, the collector records
`pg_section_missing` and continues; do not install extensions during a trial.

The `--rooms-file` is one synthetic room ID per line; comments start with `#`.
Aliases are `room_0001`, `room_0002`, ... in file order and are the only room
identifiers written to evidence.

To stop:

```bash
touch "runs/$RUN_ID/run/collector.stop"
# wait for the process to exit, then check the stop record
tail -n 1 "runs/$RUN_ID/raw/telemetry/api.jsonl"
```

SIGTERM/SIGINT also stop cleanly.  A collection error is an `errors` entry and
does not abort the run.  Exit 1 with zero samples means the run had no telemetry
coverage; treat it as a failed attempt, not a reason to delete evidence.

## 7. Probe the permitted paths

Use one probe process per role host.  The target host/IP stays in the command
line and is not written to evidence; only the alias is.  Use the lab CA for the
private ingress certificate.

Idle and in-trial path checks from the generator:

```bash
python3 scripts/f3.2/telemetry/probe.py \
  --role generator --clock-domain "$CLOCK_DOMAIN" --host-alias "$HOST_ALIAS" \
  --run-id "$RUN_ID" --cell C --rep 1 \
  --target ingress=https://lab.example/healthz \
  --ca-file "$HOME/.config/f3.2/lab-ca.pem" \
  --count 10 --interval 1.0 --timeout 2.0 \
  --icmp-every 5 \
  --out "runs/$RUN_ID/raw/probes/generator-ingress.jsonl"
```

TCP path checks from API/worker/edge hosts (connect only):

```bash
python3 scripts/f3.2/telemetry/probe.py \
  --role edge --clock-domain "$CLOCK_DOMAIN" --host-alias "$HOST_ALIAS" \
  --run-id "$RUN_ID" --cell C --rep 1 \
  --target pg=tcp://10.0.0.12:5432 \
  --target redis=tcp://10.0.0.13:6379 \
  --count 10 --interval 1.0 --timeout 1.0 \
  --out "runs/$RUN_ID/raw/probes/edge-private.jsonl"
```

Only probe permitted private paths.  Do not probe a public database/Redis port.
The probe is a path and TLS check, not a load test: at most eight targets and a
total of ten target attempts per second.  `--icmp-every 0` disables ICMP.  TCP
retransmission counters are reported separately; a TCP timeout is not called
packet loss.  A failed probe is preserved; use `--fail-on-error` only when the
qualification step needs a nonzero exit.

## 8. Record and seal

```bash
find "runs/$RUN_ID" -type f -printf '%m %p\n' | sort
python3 -m json.tool "runs/$RUN_ID/host/$ROLE.json" >/dev/null
tail -n 1 "runs/$RUN_ID/raw/telemetry/$ROLE.jsonl"
```

- Mode 0700/0600 for run directories and raw files is expected.
- Never copy `services.env`, a DSN/URL, a password, a CA private key or a
  provider inventory into the run directory.
- Check for accidental addressing before archiving:
  `grep -RInE '([0-9]{1,3}\.){3}[0-9]{1,3}|password|secret' runs/$RUN_ID`
  should show only intentional manifest facts, never credentials.
- Keep the raw JSONL; do not replace counters with derived percentages.  The
  analyzer derives rates per clock domain and reports missing/error coverage.
- Compute `checksums.sha256` only after all collectors and probes have exited.

## 9. Tests and interface check

```bash
python3 -B -m unittest discover \
  -s scripts/f3.2/telemetry/tests -t scripts/f3.2/telemetry

python3 scripts/f3.2/telemetry/collector.py --help >/dev/null
python3 scripts/f3.2/telemetry/probe.py --help >/dev/null
python3 scripts/f3.2/telemetry/host_gate.py --help >/dev/null
```

The test suite uses only local loopback servers, a temporary fake `psql`, a
temporary RESP server and an `openssl` self-signed certificate.  It does not
need PostgreSQL, Redis, Docker, network access or provider credentials.

## 10. Failure handling

| Symptom | Action |
| --- | --- |
| `credential_file_permissions` | `chmod 600` the service env file; do not weaken the collector. |
| `psql_missing` | Install the PostgreSQL client or omit the PG source for that role. |
| `pg_unavailable` / `pg_section_missing` | Check the dedicated role's grants/extension; preserve the error record. |
| `redis_wrongpass` / `redis_noperm` | Reissue the read-only ACL user; do not add write commands. |
| `ops_http_status` | Fix the local ops path; do not use a public metrics port. |
| `tls_verify` | Use the correct lab CA / `--server-name`; never disable verification. |
| `cpu_throttle` / `cgroup_oom` | Treat the role allocation as failed; record the attempt and requalify. |
| `clock` WARN/FAIL | Check NTP/step behaviour; use wall+mono bracket uncertainty; do not mix domains. |
| zero samples on exit 1 | Preserve the file and logs; check `--duration`, stop file and cgroup selector. |

A failed attempt is data.  Do not rerun until green and delete the failure.

## 11. What this runbook does not do

It does not start the messaging stack, provision cloud guests, configure the TLS
ingress/firewall, generate the invite/room roster, run the load generator, or
seal a complete F3.2 evidence archive.  Those belong to the controller and the
client/trial workstreams.  It also does not probe WSS upgrade/ready or perform a
PostgreSQL/Redis fault matrix; those are separate F3.2/F5 work.
