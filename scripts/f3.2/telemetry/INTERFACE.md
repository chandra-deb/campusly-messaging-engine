# F3.2 role-local telemetry interface

Status: implementation interface for the F3.2 distributed lab.  It is
independent of the F3.1 evidence and does not modify the frozen F3.1 scripts.
All timestamps, records and error categories are versioned; consumers must
check `schema` before interpreting a file.

## Files and entry points

| File | Purpose |
| --- | --- |
| `collector.py` | Sample cgroup v2, Linux counters, local ops metrics, PostgreSQL and Redis on one role host. |
| `probe.py` | Low-rate bounded TCP and certificate-validated HTTPS path probes with optional ICMP reporting. |
| `host_gate.py` | Role-aware qualification gate using the frozen F3.1 facts, with cgroup/limits and optional Docker. |
| `schema.py` | Version, clock brackets, label policy, JSONL writer and private env-file reader. |
| `cgroup.py` | cgroup v2 reader (CPU, throttle, memory, OOM, pressure, pids; optional per-container labels). |
| `procfs.py` | `/proc` and `/sys` counters (CPU/steal, swap, FD, NIC, pressure, diskstats). |
| `prometheus.py` | Bounded local ops parser, label filter and loopback-only scraper. |
| `services.py` | Read-only PostgreSQL/Redis sampling and synthetic aliases. |
| `compat.py` | Read-only import of the frozen F3.1 parser/fact helpers. |
| `tests/` | Pure-stdlib unit and local integration tests. |

Run only on a Linux role host.  The package uses the Python standard library;
`psql` is optional and only needed for PostgreSQL counters.  `ping` is optional
and only needed for the separate ICMP block.  `openssl` is only used by the
test suite to create a disposable self-signed certificate.

## Record envelope and clock contract

Every `collector`/`probe` record contains:

```json
{
  "schema": "f3.2-telemetry/1",
  "type": "sample_start | sample | sample_stop | probe_start | probe | probe_stop",
  "role": "api",
  "clock_domain": "<run-id>/<role>/<host-alias>/monotonic",
  "run_id": "f3.2-...",
  "cell": "C",
  "rep": 1,
  "host_alias": "api-a",
  "seq": 12
}
```

`clock_domain` is required and explicit.  Use one distinct, stable ID for each
role-host boot, for example `f3.2-20261207T.../edge/edge-a/monotonic`.  Do not
reuse an ID after a reboot and do not derive it from a provider hostname.

Every sample/probe/start/stop has a paired bracket:

| Field | Meaning |
| --- | --- |
| `t_mono_start_ns`, `t_mono_end_ns` | `CLOCK_MONOTONIC` bracket in this clock domain. |
| `t_wall_start_ns`, `t_wall_end_ns` | `CLOCK_REALTIME` bracket, anchor only. |
| `wall_mono_offset_start_ns`, `wall_mono_offset_end_ns` | `wall - mono` at each edge. |
| `wall_span_ns` | Wall span; may differ from monotonic cost after an NTP step. |
| `sampling_cost_ns` | `t_mono_end_ns - t_mono_start_ns` for the bracket's work. |

All durations (sampling cost, source cost, interval, schedule slip and probe
durations) come from monotonic time.  Never subtract monotonic values from two
clock domains.  Cross-host alignment uses the wall bracket plus the controller's
`--sync-uncertainty-ns` and must exclude ambiguous boundaries.  `host_gate`
reports the drift between the two wall-minus-mono offsets as a check.

`sample.interval_ns` is the monotonic distance from the previous sample start
(zero for the first sample).  `schedule_slip_ns` is the actual bracket start
minus the scheduled start; positive means the collector is late.  `overrun` is
true when the sample cost exceeds the configured interval.

## Sample records

`sample_start` carries `config` (interval, duration, source status, metric
prefixes, label allowlist, Python/kernel, user Hz, clock names, sync
uncertainty) and `startup_errors`.  It contains no endpoint, path, DSN, room ID
or credential.

`sample` carries:

```json
{
  "type": "sample",
  "metrics": [
    {"source": "cgroup", "name": "cgroup_cpu_usage_usec_total",
     "value": 123, "kind": "counter", "unit": "usec",
     "labels": {"scope": "self"}}
  ],
  "errors": [
    {"source": "pg", "category": "pg_section_missing", "detail": "wal"}
  ],
  "source_cost_ns": {"procfs": 1234, "cgroup": 2345},
  "interval_ns": 1000000000,
  "schedule_slip_ns": 12345,
  "overrun": false
}
```

Metrics are raw counter/gauge values.  The collector does not replace
cumulative counters with percentages, so a consumer can derive rates from the
same clock domain and choose its own interval.  `kind` is `counter` or `gauge`;
`unit` is a short token such as `usec`, `bytes`, `pages`, `ticks`, `percent`,
`ms`, `count`, `blocks` or `unknown`.  Unknown cgroup `memory.stat` keys are
emitted as `_value` gauges rather than being mislabelled as bytes.

`sample_stop` carries `samples`, `errors`, `overruns`, `stop_reason`
(`complete`, `duration`, `stop_signal`, `stop_file`), `duration_ns` and
`records_written`.

## Metric sources and names

The exact names are intentionally mechanical and stable.  The important groups:

| Source | Examples |
| --- | --- |
| `host` | `host_cpu_{user,nice,system,idle,iowait,irq,softirq,steal}_ticks_total`, `host_vmstat_pswpin_total`, `host_memory_available_bytes`, `host_pressure_cpu_some_avg10_percent`, `host_fd_limit_soft`, `host_file_nr_allocated`, `host_nic_rx_bytes_total` |
| `cgroup` | `cgroup_cpu_usage_usec_total`, `cgroup_cpu_throttled_periods_total`, `cgroup_cpu_quota_vcpus`, `cgroup_memory_current_bytes`, `cgroup_memory_events_oom_kill_total`, `cgroup_memory_pressure_some_avg10_percent`, `cgroup_pids_current` |
| `ops:<alias>` | Allowlisted local Prometheus metrics, e.g. `messaging_requests_total`, `messaging_ws_connections_active` |
| `pg` | `pg_db_xact_commit_total`, `pg_db_blocks_read_total`, `pg_db_temp_bytes_total`, `pg_wait_backends`, `pg_bg_buffers_clean_total`, `pg_wal_wal_bytes_total`, `pg_statements_calls_total`, `pg_statement_calls_total{stmt_alias=...}` |
| `redis` | `redis_connected_clients`, `redis_used_memory`, `redis_total_commands_processed`, `redis_pubsub_numsub{room_alias="room_0001"}`, `redis_pubsub_numsub_total`, `redis_pubsub_numsub_zero` |

When `--cgroup-target` is used, every `cgroup_*` metric also carries the
operator-chosen `container` label (for example `{"scope": "explicit",
"container": "api"}`).  Without it, the labels are exactly the legacy
`{"scope": ...}` set.

NIC and disk names are replaced by `nic0`, `disk0`, ...; the raw interface or
device name never leaves the host.  PostgreSQL statement fingerprints are
`stmt_` plus the first 12 hex characters of SHA-256 of `queryid`; query text,
`queryid`, database name, user, client address and application name are never
emitted.  Redis room IDs are emitted only as `room_0001` aliases in rooms-file
order.

## Label policy

Only these keys are accepted:

```
backend_type, code, container, context, database, device, iface, kind, le,
method, mountpoint, object, quantile, role, room_alias, route, scope, service,
state, status, stmt_alias, unit, wait_event, wait_event_type
```

Values must be printable ASCII, at most 96 characters.  A trusted local source
that passes an unknown key is rejected; the Prometheus reader drops unknown
keys and counts the drop in `ops_dropped_samples_total`.  A service therefore
cannot add `instance`, `pod`, `ip`, `host` or a raw room/statement identifier to
public evidence.  Metric names must match the Prometheus name grammar.

## cgroup selection and optional files

The legacy selectors are unchanged: `--cgroup-path REL` or `--cgroup-pid PID`,
defaulting to the collector's own cgroup.  The collector never discovers a
Docker or Compose container.

`--cgroup-target <alias>=pid:<pid>` and
`--cgroup-target <alias>=path:<relpath>` are repeatable (maximum eight) and
instantiate one reader per target, all resolved under `--cgroup-root`.  The
alias must match the safe-source grammar and is the only container identifier
written to evidence; it becomes the `container` label on every cgroup metric.
Aliases must be unique, and `--cgroup-target` cannot be combined with
`--cgroup-pid`, `--cgroup-path` or `--no-cgroup`.

`sample_start.config.sources.cgroup` describes the aggregate:

```json
{"enabled": true, "status": "ready",
 "targets": [
   {"container": "api", "scope": "explicit", "v2": true, "status": "ready"},
   {"container": "edge", "scope": "pid", "v2": true, "status": "ready"}]}
```

`status` is `ready` when every target is readable, `partial` when only some
are, and `error` when none is; a target that could not be constructed keeps a
null `scope` and adds an `error` category.  All ready targets are sampled every
tick, and `source_cost_ns.cgroup` is their combined cost.

Kernels built without PSI (for example the Freestyle Linux 6.1.102 image) omit
`cpu.pressure` and `memory.pressure`.  The reader records one
`cgroup_missing_file` per absent optional file in `startup_errors` and then
skips it for the rest of the run, so a one-second sample never repeats a
condition the kernel cannot change.  The same one-shot latch covers a kernel
booted with `psi=0`, where the files exist but every read fails with
`EOPNOTSUPP`/`ENOTSUP`.  Missing core files (`cpu.stat`, `memory.current`, ...)
and real read/parse failures are still reported on every sample.

With repeated `--cgroup-target` selectors, every per-sample cgroup error also
carries the `container` alias of the reader that produced it, so two targets
failing the same file are distinguishable in evidence.  A target that could not
be constructed keeps its alias in `startup_errors[].detail`.

## Local ops scrape

`--ops alias=http://127.0.0.1:8093/metrics` is repeatable (maximum eight).
Only loopback hosts (`localhost`, `127.0.0.0/8`, `::1`) are accepted; userinfo,
query strings, fragments, non-HTTP schemes and non-loopback addresses are
rejected before the run.  HTTP redirects are not followed.  The default metric
prefix allowlist is `messaging_`; add prefixes with repeated `--metric-prefix`.
Responses are bounded by `--ops-max-bytes` (default 1 MiB) and the scrape
timeout is bounded by `--ops-timeout` (default 1 s).  HTTPS loopback endpoints
are certificate-validated; `--ops-ca-file` may name a lab CA.

Every sample name is looked up against the exposition's `# TYPE` declarations.
A histogram or summary declares its family name (`# TYPE <base> histogram`), so
`<base>_bucket`, `<base>_sum` and `<base>_count` are classified as counters
while `<base>{quantile=...}` remains a gauge.  The filter keeps every
allowlisted dimension used by the dashboards, including `le`, `role`, `route`,
`status`, `kind` and `container`.

## PostgreSQL and Redis contract

The collector never discovers Compose services or role paths.  It reads a
private env file (or named process variables):

```dotenv
F3_PG_DSN=postgresql://f32_telemetry:<password>@127.0.0.1:5432/messaging?sslmode=disable
F3_REDIS_URL=redis://monitor:<password>@127.0.0.1:6379/0
```

- `--service-env FILE` must be an owner-owned regular file with mode `0600`
  (no group/world access, no symlink).  If omitted, `F3_PG_DSN` and
  `F3_REDIS_URL` are read from the process environment.
- `--pg-dsn-var`/`--redis-url-var` select different variable names.
- PostgreSQL endpoints must be loopback or a local Unix socket
  (`/var/run/...`, `/run/...`, `/tmp/...`).  Redis endpoints must be loopback.
- The PostgreSQL client is invoked with `PGPASSWORD` in the environment (never
  in argv), `PGOPTIONS` forcing `default_transaction_read_only=on`, a 5 s
  statement timeout and a 1 s lock timeout.  The role itself also carries
  `default_transaction_read_only = on` (`init-telemetry.sh`), so a client that
  omits `PGOPTIONS` is still read-only.  The SQL is fixed; it is fed on
  stdin.  `pg_stat_statements` is read only for `queryid` and numeric counters,
  never `query`.
- Redis uses a bounded RESP2 client.  It sends only `AUTH`, optional `SELECT`,
  `INFO` and `PUBSUB NUMSUB`.  It never runs `CONFIG`, `KEYS`, `SCAN` or a
  keyspace dump.
- Missing credentials, parse failures, missing `psql`, permission errors and
  unreachable services become sanitized `errors` entries, not fatal exceptions.
  The collector continues with the remaining sources.

In the split-role cluster, `deployments/cluster/init-telemetry.sh` creates
`f32_telemetry` with `NOSUPERUSER NOCREATEDB NOCREATEROLE`, no direct schema
grants and `pg_read_all_stats`; PostgreSQL preloads `pg_stat_statements` and
enables `compute_query_id`, so statement counters exist without installing an
extension during a trial.  Both the database and the broker also publish guest
loopback ports, so the collector uses `127.0.0.1` and never spends a VPC
round trip or exposes a public service port.  The broker is capped at one vCPU
and 2 GiB, and the `monitor` user has zero channel access.

## Probe interface

`probe.py --target alias=tcp://host:port` measures DNS (`dns_ns`) and TCP
connect (`connect_ns`).  `probe.py --target alias=https://host/path` additionally
performs a certificate-validated TLS handshake (`tls_ns`, `tls_verified`,
`tls_version`, `cert_expires_in_s`) and an HTTP/1.1 GET (`http_send_ns`,
`http_ttfb_ns`, `http_total_ns`, `http_status`, `response_bytes`).  The total is
always monotonic.

The TLS context is the system trust store, optionally extended with
`--ca-file`; there is deliberately no insecure option.  Use
`--server-name alias=name` when the URL host is an address and the certificate
name differs.  Target aliases, not hosts/IPs, are written to evidence; query
strings and userinfo are rejected.

`tcp_retransmits` and `tcp_total_retransmits` come from Linux `TCP_INFO`.  They
are advisory and never converted into IP packet loss.  `--icmp-every N` adds an
independent `icmp` block from a bounded `ping -c 1`; it reports
`status`/`loss_percent`/`rtt_avg_ms` when the host allows ICMP, else
`unavailable`.  A TCP timeout is labelled `connect_timeout`, a refusal
`connect_refused`, and an unreachable network `connect_unreachable`.

Probe error classes: `dns`, `connect_timeout`, `connect_refused`,
`connect_unreachable`, `connect_reset`, `connect_error`, `tls_verify`,
`tls_handshake`, `tls_timeout`, `http_protocol`, `http_status`, `internal`.
`icmp` is reported separately.  A probe failure is evidence and does not fail
the process unless `--fail-on-error` is set.

The rate is bounded: at most eight targets, interval at least 0.2 s, total
target attempts per second at most ten, and `--count` at most 10,000.  The
number of targets and attempts must be kept small; this is a path check, not a
load generator.

## Host gate interface

`host_gate.py` reuses `scripts/host_qualify.py` facts (`_cpu_facts`,
`_meminfo`, `_disk`, `_fsync_probe`, `_idle_baseline`, `_docker_facts`) without
editing that file.  It then applies role defaults:

| Role | RAM floor | Disk floor | vCPU floor | nofile floor | fsync | Docker |
| --- | --- | --- | --- | --- | --- | --- |
| `generator` | 1.0 GiB | 2 GiB | 1 | 4096 | no | auto |
| `api`/`edge` | 1.5 GiB | 4 GiB | 1 | 4096 | no | auto |
| `postgres` | 3.0 GiB | 8 GiB | 2 | 4096 | yes | auto |
| `redis` | 0.75 GiB | 2 GiB | 1 | 4096 | no | auto |
| `ingress`/`observer` | 0.5 GiB | 1 GiB | 1 | 2048 | no | auto |

The floors are provisional defaults and are overridden explicitly with
`--min-mem-gib`, `--min-disk-gib`, `--min-vcpus`, `--min-nofile`,
`--fsync`/`--no-fsync` and `--docker auto|require|skip`.  An unknown role uses a
generic policy.  Docker is never required on a generator; `auto` records it if
present and reports `skip` if absent.  `--require-cgroup` turns a missing v2
mount into a failure rather than a warning.

Checks include memory/disk floors, idle CPU/load/steal/swap, fsync, cgroup v2,
effective CPU quota/affinity, cgroup memory limit and headroom, OOM events,
throttled-period ratio, PSI, pids, FD limits/system FDs, wall-minus-mono clock
drift and Docker availability.  `status` is `FAIL`, `WARN` or `PASS`; `--strict`
promotes WARN to exit 1.

The output contains no hostname, IP, cgroup path or credential.  The disk and
fsync facts are stripped of their path and marked with a `scope`.

## Exit codes

| Command | 0 | 1 | 2 |
| --- | --- | --- | --- |
| `collector.py` | stopped normally with at least one sample | no sample written | invalid CLI/output or fatal writer error |
| `probe.py` | attempts completed (failures are evidence) | no attempt, or `--fail-on-error` with a failure | invalid CLI/output |
| `host_gate.py` | PASS, or WARN without `--strict` | FAIL, or WARN with `--strict` | invalid CLI |

## Integration contract for the F3.2 controller

Suggested evidence layout:

```
<run-dir>/host/<role>.json
<run-dir>/raw/telemetry/<role>.jsonl
<run-dir>/raw/probes/<probe-alias>.jsonl
```

The controller supplies `--run-id`, `--cell`, `--rep`, `--clock-domain`,
`--host-alias`, `--sync-uncertainty-ns`, the role's `--ops` aliases, the
private `--service-env`, the `--rooms-file`, and the role's cgroup selector
(`--cgroup-pid`, `--cgroup-path`, or repeated `--cgroup-target`).
The collector runs before load and is stopped with `--stop-file` after drain;
the probe runs during the idle window and, at low rate, during a trial.  The
`host_gate` output should be copied before any measured attempt.

The rooms file is one synthetic room ID per line; comments start with `#`.
Aliases are assigned in file order (`room_0001`, ...), and the raw IDs are
never written.  The controller should generate this file from the private trial
config, not from a role config path.  If PostgreSQL/Redis are not on the role
host, omit those sources rather than exposing a public port.

## Known gaps / non-goals

- No WSS upgrade probe or WebSocket ping; the task prioritizes TCP and HTTPS.
  A WSS probe needs the edge protocol and belongs with the client harness.
- `TCP_INFO` offset parsing is Linux-specific and advisory.  On an unexpected
  layout it returns `null`; it is not used to infer packet loss.
- ICMP uses the `ping` binary and is intentionally optional.  Raw ICMP sockets
  and privileged probes are not used.
- DNS resolution itself is not bounded by `--timeout`; the underlying resolver
  controls it.  Use a hostname with a known resolver or an IP plus
  `--server-name` when this matters.
- PostgreSQL sampling requires the `psql` client.  A pure-Python wire client was
  not added.  `pg_stat_io` (PostgreSQL 16+) and replication slots are not
  sampled; the selected database, WAL, bgwriter/checkpointer and statement
  counters are the bounded set.
- Redis TLS (`rediss://`), Sentinel/Cluster, keyspace dumps and per-room key
  names are unsupported.
- cgroup v1 is unsupported. Docker/Compose discovery is intentionally absent;
  select a PID, a cgroup path, or an explicit `--cgroup-target` alias set.
- The gate's role floors are provisional until qualification; freeze overrides
  in the run manifest.  The gate does not prove application correctness.
- No provider credential, cloud API, F4 aggregation, production deployment or
  push is used by this package.
