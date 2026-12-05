# First two-core pilot

Run `f3.1-pilot-b2c-001`, seed 101: 20 Go readers + 5 Python parity, 20 sends/s,
Postgres on cores `0,1`, services on core `2`, readers on core `3`,
`max_in_flight=16`.

It passed: 2,935 sent, 0 skipped, 58,700/58,700 bodies, parity 14,675 records,
p50 180.5 ms, p95 374.7 ms, p99 471.7 ms, DB 48.7% per core mean / 70.5% max.

This pilot preceded the five-repetition resource cell `f3.1-b2c-601..605`,
which is the authoritative cell. Its 48.7% per-core / 70.5% max and 0.97-core
figures are **pilot-only** and must not be quoted as Cell B. The complete pilot
raw is kept outside git on the measurement host (52 MB); it is **absent from
this checkout**, so the committed summary cannot be regenerated from git alone.
The copied `checksums.sha256` verifies the raw when it is restored from the
measurement host.
