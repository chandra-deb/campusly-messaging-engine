# Deploy and trial attempts, 2026-12-07

Times are approximate controller-local UTC.

The successful `deploy.json` is the fourth deploy attempt. The earlier
failures are recorded here because their console transcripts were not
kept as separate files; the journal and the guest state were preserved
through each attempt and no attempt was deleted.

1. **03:44 UTC — provider control-plane TLS EOF.** `deploy` completed
   uploads and service starts but the `exec-await` call used by the
   ingress health wait hit `SSL: UNEXPECTED_EOF_WHILE_READING` against
   the provider API. The journal still described five VMs and five VPC
   rules; no lab resource was lost. The command was retried.
2. **03:56 UTC — same control-plane TLS EOF.** The retry reached the
   same ingress wait and failed the same way. The cause was then found
   on the guest: the ingress container was restarting because the
   `scratch` image contained a dynamically linked proxy binary
   (`exec /f32proxy: no such file or directory`). Fixed by building the
   proxy with `CGO_ENABLED=0` in `18195a5`.
3. **03:58 UTC — proxy never ready.** With a static binary the ingress
   stayed up, but the host-side `/readyz` probe returned
   `ConnectionResetError` because the admin listener bound container
   loopback while Docker published the port to the container address.
   Fixed by binding `172.31.240.11:8094` while the host mapping stays
   `127.0.0.1:8094` in `5665c5d`.
4. **04:03 UTC — deploy passed.** Identical engine image on both engine
   hosts, `migrate: exited 0`, PostgreSQL and Redis healthy,
   `proxy_ready: 200`.
5. **04:03 UTC — functional trial passed** but reported the generator
   telemetry collector missing. The generator host had never received
   the telemetry tool. Fixed in `c7f702e`; the failed run is preserved
   under `functional-attempt-1/`.
6. **04:09 UTC — functional trial passed** with five telemetry files;
   preserved under `functional/`.
7. **04:23 UTC — pilot smoke attempt 1 completed** but its telemetry
   files were stale copies from the functional run. Fixed by deleting
   each role's output before starting its collector and by rejecting
   telemetry without the current run ID in `4706332`; preserved under
   `pilot-smoke-attempt-1/`.
8. **04:32–04:47 UTC — pilot smoke attempt 2 completed its run** but the
   provider control plane stalled during telemetry collection. Direct
   and proxied probes both hung; the driver was killed, the four
   collected role files were kept, and the run was sealed manually. The
   generator file is absent. Preserved under `pilot-smoke-attempt-2/`.
   The stop condition was invoked: no 50/5 cell ran.
