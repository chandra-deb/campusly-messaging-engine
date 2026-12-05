# First two-core pilot

Run `f3.1-pilot-b2c-001`, seed 101: 20 Go readers + 5 Python parity, 20 sends/s,
Postgres on cores `0,1`, services on core `2`, readers on core `3`,
`max_in_flight=16`.

It passed: 2,935 sent, 0 skipped, 58,700/58,700 bodies, parity 14,675 records,
p50 180.5 ms, p95 374.7 ms, p99 471.7 ms, DB 48.7% per core mean / 70.5% max.

This pilot preceded the five-repetition resource cell `f3.1-b2c-601..605`,
which is the authoritative cell. The complete pilot raw is kept outside git at
`.local/f3.1/runs/f3.1-pilot-b2c-001` (52 MB) and on the Codespace; the copied
`checksums.sha256` verifies it when restored.
