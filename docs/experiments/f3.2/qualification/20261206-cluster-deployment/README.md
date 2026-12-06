# Split-role deployment proof, 2026-12-06

A five-guest window used to prove the deployment harness, not to measure
the system. One functional trial with four readers in one room. No
capacity claim follows from any number here.

## What ran

`scripts/f3.2/cluster.py` on a journaled five-guest cluster:
`deploy` (image built once on the controller, shipped to both engine
guests, roles started in dependency order) → `route` (managed TLS to the
API-host proxy) → `trial` (rooms prepared on the controller with the
issuer key, client executed on the generator, run directory collected
and sealed) → `down`.

## What it proves

- Both engine guests loaded the same image ID
  `sha256:4b426d5398e6bcf270e7849320d0faf5ffa53189e89a493d30589a9feff618e8`.
- The one-shot migration exited 0 before the API started.
- PostgreSQL and Redis reached `healthy` under their real Compose files,
  including the `init-db.sh` application role and the broker ACL users.
- The API answered through the ingress proxy, and the edge was reachable
  across the service VPC.
- Four readers subscribed over `wss://` through the managed ingress; the
  proxy forwarded every upgrade to the edge over the permitted VPC path.
- 14 offers, 14 accepted writes, 14 canonical rows, 56 recipient
  deliveries, 56 history fetches, 0 failures, audit complete, checksums
  verified.
- Teardown returned the account inventory to zero VMs, VPCs and TLS
  rules.

## What it does not prove

Nothing about throughput, latency, or capacity. The trial is small and
short by design, and its artifacts were produced to test deployment
mechanics.

## Defects the run found

These are the reason the window was spent before any pilot:

1. `fs/write` lands files owned by `root`, so 0600 uploads were
   unreadable by the unprivileged exec user. Fixed by chowning the
   uploaded tree to the guest user instead of loosening secret modes.
2. The ingress proxy was published on the VPC address, so the managed
   ingress returned 502. The TLS route is a separate control from the VM
   firewall: the proxy must listen on all interfaces, while the data
   ports stay VPC-only.
3. The ingress service had no `command`, so the container ran the base
   image's default `python3` and crash-looped.
4. `wait_service` demanded a healthcheck from services that do not
   define one.
5. The cached image archive was keyed only on the binary hash, so a
   second tag reloaded the first tag's name and the image-ID assertion
   failed.
6. A cached archive could be reused across a tag change.

## Two environment conditions, not lab defects

- The workstation's IPv6 path to the disposable domain fails while
  in-provider IPv6 works, which is consistent with the earlier archived
  address-family result.
- The workstation carries an HTTP proxy environment that does not admit
  the lab domain, which surfaced as TLS read timeouts against both the
  lab and the provider control plane. The driver now bypasses proxies
  for lab endpoints; `prepare` runs with `no_proxy` set to the domain.
