# F3.2 role-local telemetry

Reusable, read-only telemetry for the F3.2 distributed A2 lab.  It is designed
to run beside one role on one Linux guest and to keep raw, clock-bracketed
evidence for the trial analyzer.

- [INTERFACE.md](INTERFACE.md) — record schema, labels, clock domains,
  credential contract, probe classes and known gaps.
- [RUNBOOK.md](RUNBOOK.md) — preflight, role commands, evidence hygiene,
  failure handling and tests.
- `collector.py` — cgroup v2 + Linux counters + local ops Prometheus + PG/Redis.
- `probe.py` — bounded TCP and certificate-validated HTTPS path probe.
- `host_gate.py` — role-aware qualification reusing frozen F3.1 facts.
- `tests/` — 63 pure-stdlib tests, local loopback servers and a disposable
  self-signed certificate.

It does not modify `scripts/f3.1/collect_metrics.py` or
`scripts/host_qualify.py`; `compat.py` imports their stable helpers read-only.

```bash
python3 -B -m unittest discover \
  -s scripts/f3.2/telemetry/tests -t scripts/f3.2/telemetry
```

No public metrics/database/Redis listener, Docker dependency, provider
credential, live cloud call, F4 code or production deployment is used.
