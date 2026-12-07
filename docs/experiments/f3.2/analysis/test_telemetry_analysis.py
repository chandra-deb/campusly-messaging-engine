#!/usr/bin/env python3
"""Pure-stdlib tests for analyze_telemetry.py.

Run directly:
    python3 -B docs/experiments/f3.2/analysis/test_telemetry_analysis.py -v

The fixtures are synthetic and hand-computable.  They deliberately use
different monotonic bases and wall-mono offsets per role so a cross-host
monotonic subtraction would be visible as a wrong rate or a wrong window.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

import analyze_telemetry as telemetry

HERE = Path(__file__).resolve().parent
MB = 1024 * 1024
GIB = 1024**3
ROOM = "00000000-0000-0000-0000-0000000000a1"
MESSAGE_IDS = {
    (ROOM, seq): f"00000000-0000-0000-0000-{seq:012d}" for seq in range(1, 65)
}
BODY_BYTES = 128
HINT_NS = 2_000_000
APPLIED_NS = 50_000_000

GEN_BASE = 1_000_000_000_000
WALL_OFFSET = 1_700_000_000_000_000_000
WARMUP_SECONDS = 2
MEASURE_SECONDS = 6
DRAIN_SECONDS = 2
START_OFFSET_SECONDS = 2
TOTAL_SAMPLES = 16

ROLE_BASES = {
    "api": 5_000_000_000_000,
    "edge": 6_000_000_000_000,
    "postgres": 7_000_000_000_000,
    "redis": 8_000_000_000_000,
    "generator": GEN_BASE,
}


def body_sha(room: str, seq: int) -> str:
    return hashlib.sha256(f"body:{room}:{seq}".encode()).hexdigest()


def step_value(seq: int, steps: list[tuple[int, int]], base: int = 0) -> int:
    value = base
    for at, amount in steps:
        if seq >= at:
            value += amount
    return value


def write_jsonl(path: Path, records: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(record, separators=(",", ":"), sort_keys=True)
                  for record in records) + "\n",
        encoding="utf-8",
    )


def metric(source: str, name: str, value: int | float,
           labels: dict | None = None, kind: str | None = None) -> dict:
    record = {"source": source, "name": name, "value": value}
    if labels:
        record["labels"] = labels
    if kind:
        record["kind"] = kind
    return record


def histogram_metrics(prefix: str, label_set: dict, seq: int,
                      count_per_seq: int = 1) -> list[dict]:
    """A small cumulative histogram with a 20 ms mean."""
    count = 4 * count_per_seq * seq
    # 25 % in the first bucket, then 50 %, 75 % and 100 % of the observations
    # in progressively wider buckets; the sum still fixes the exact mean.
    return [
        metric("ops:api", f"{prefix}_bucket", count // 4,
               {**label_set, "le": "0.005"}, "counter"),
        metric("ops:api", f"{prefix}_bucket", count // 2,
               {**label_set, "le": "0.01"}, "counter"),
        metric("ops:api", f"{prefix}_bucket", 3 * count // 4,
               {**label_set, "le": "0.05"}, "counter"),
        metric("ops:api", f"{prefix}_bucket", count,
               {**label_set, "le": "0.1"}, "counter"),
        metric("ops:api", f"{prefix}_bucket", count,
               {**label_set, "le": "+Inf"}, "counter"),
        metric("ops:api", f"{prefix}_sum", 0.02 * count, label_set, "counter"),
        metric("ops:api", f"{prefix}_count", count, label_set, "counter"),
    ]


def host_metrics(role: str, seq: int, cfg: dict) -> list[dict]:
    # Constant per-sample deltas: 10 user + 5 system + 85 idle = 100 ticks,
    # so busy% is 15 unless the steal increment is raised.
    values = {
        "user": 10_000 + seq * 10,
        "nice": 0,
        "system": 5_000 + seq * 5,
        "idle": 50_000 + seq * (85 - cfg.get("steal_increment", 0)),
        "iowait": 100,
        "irq": 200,
        "softirq": 300,
        "steal": 400 + seq * cfg.get("steal_increment", 0),
    }
    records = [
        metric("host", f"host_cpu_{name}_ticks_total", value, {"role": role}, "counter")
        for name, value in values.items()
    ]
    records += [
        metric("host", "host_logical_cpus", 4, {"role": role}, "gauge"),
        metric("host", "host_user_hz", 100, {"role": role}, "gauge"),
        metric("host", "host_memory_available_bytes", 3 * GIB, {"role": role}, "gauge"),
        metric("host", "host_vmstat_pswpin_total", 0, {"role": role}, "counter"),
        metric("host", "host_vmstat_pswpout_total", 0, {"role": role}, "counter"),
        metric("host", "host_nic_rx_bytes_total", 1000 * seq,
               {"role": role, "iface": "nic0"}, "counter"),
        metric("host", "host_nic_tx_bytes_total", 2000 * seq,
               {"role": role, "iface": "nic0"}, "counter"),
        metric("host", "host_nic_rx_errors_total", 0,
               {"role": role, "iface": "nic0"}, "counter"),
        metric("host", "host_nic_tx_errors_total", 0,
               {"role": role, "iface": "nic0"}, "counter"),
        metric("host", "host_nic_rx_dropped_total", 0,
               {"role": role, "iface": "nic0"}, "counter"),
        metric("host", "host_nic_tx_dropped_total", 0,
               {"role": role, "iface": "nic0"}, "counter"),
    ]
    return records


def cgroup_metrics(labels: dict, seq: int, cfg: dict,
                   quota: float, memory_max: int) -> list[dict]:
    return [
        metric("cgroup", "cgroup_cpu_usage_usec_total", 100_000 * seq, labels, "counter"),
        metric("cgroup", "cgroup_cpu_user_usec_total", 60_000 * seq, labels, "counter"),
        metric("cgroup", "cgroup_cpu_system_usec_total", 40_000 * seq, labels, "counter"),
        metric("cgroup", "cgroup_cpu_quota_vcpus", quota, labels, "gauge"),
        metric("cgroup", "cgroup_cpu_period_usec", 100_000, labels, "gauge"),
        metric("cgroup", "cgroup_cpu_periods_total", 100 * seq, labels, "counter"),
        metric("cgroup", "cgroup_cpu_throttled_periods_total",
               cfg.get("throttled_periods", 0) * seq, labels, "counter"),
        metric("cgroup", "cgroup_cpu_throttled_usec_total",
               cfg.get("throttled_usec", 0) * seq, labels, "counter"),
        metric("cgroup", "cgroup_memory_max_bytes", memory_max, labels, "gauge"),
        metric("cgroup", "cgroup_memory_current_bytes", 100 * MB, labels, "gauge"),
        metric("cgroup", "cgroup_memory_events_oom_kill_total",
               cfg.get("oom_kill", 0) * seq, labels, "counter"),
        metric("cgroup", "cgroup_pids_current", 12, labels, "gauge"),
    ]


def setup_values(cfg: dict) -> dict:
    architecture = cfg["architecture"]
    readers = cfg["readers"]
    writes = cfg["writes"]
    deliveries = writes * readers
    if architecture == "A3":
        subscriptions = cfg.get("subscriptions", 1)
        broker_frames = cfg.get("broker_frames", writes)
    else:
        subscriptions = cfg.get("subscriptions", readers)
        broker_frames = cfg.get("broker_frames", deliveries)
    return {
        "deliveries": deliveries,
        "subscriptions": subscriptions,
        "broker_frames": broker_frames,
        "hints": cfg.get("hints", deliveries),
    }


def engine_metrics(role: str, seq: int, cfg: dict) -> list[dict]:
    architecture = cfg["architecture"]
    values = setup_values(cfg)
    records: list[dict] = []
    if role == "api":
        records += [
            metric("ops:api", "messaging_requests_total", 10 * seq,
                   {"role": "api"}, "counter"),
            metric("ops:api", "messaging_api_requests_total", 4 * seq,
                   {"route": "send", "status": "2xx", "role": "api"}, "counter"),
            metric("ops:api", "messaging_api_requests_total", 2 * seq,
                   {"route": "history", "status": "2xx", "role": "api"}, "counter"),
            metric("ops:api", "messaging_api_requests_total", seq,
                   {"route": "other", "status": "4xx", "role": "api"}, "counter"),
            metric("ops:api", "messaging_db_pool_in_use_connections", 2,
                   {"role": "api"}, "gauge"),
            metric("ops:api", "messaging_db_pool_wait_total", 0,
                   {"role": "api"}, "counter"),
            metric("ops:api", "messaging_db_pool_max_open_connections", 10,
                   {"role": "api"}, "gauge"),
            *histogram_metrics("messaging_api_request_duration_seconds",
                               {"route": "send", "role": "api"}, seq),
            *histogram_metrics("messaging_api_request_duration_seconds",
                               {"route": "history", "role": "api"}, seq),
        ]
        published = step_value(seq, cfg.get("published_steps", [(5, cfg["writes"])]))
        delivered = step_value(
            seq, cfg.get("delivered_steps", [(5, values["broker_frames"])])
        )
        retries = step_value(seq, cfg.get("retry_steps", []))
        backlog = cfg.get("backlog_at", lambda s: cfg["writes"] if 5 <= s < 10 else 0)(seq)
        records += [
            metric("ops:worker", "messaging_outbox_published_total", published,
                   {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_publish_success_total", published,
                   {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_publish_attempts_total",
                   published + retries, {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_publish_errors_total", 0,
                   {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_delivered_subscribers_total",
                   delivered, {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_retries_scheduled_total", retries,
                   {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_claims_total",
                   published + 2, {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_claim_errors_total", 0,
                   {"role": "worker"}, "counter"),
            metric("ops:worker", "messaging_outbox_backlog", backlog,
                   {"role": "worker"}, "gauge"),
            metric("ops:worker", "messaging_outbox_oldest_unpublished_age_seconds", 0,
                   {"role": "worker"}, "gauge"),
            metric("ops:worker", "messaging_db_pool_in_use_connections", 1,
                   {"role": "worker"}, "gauge"),
            metric("ops:worker", "messaging_db_pool_wait_total", 0,
                   {"role": "worker"}, "counter"),
        ]
        if cfg.get("omit_retries"):
            records = [
                record for record in records
                if record["name"] != "messaging_outbox_retries_scheduled_total"
            ]
        for phase in ("claim", "publish", "mark"):
            for le, count in (("0.001", 2 * seq), ("0.01", 2 * seq), ("+Inf", 2 * seq)):
                records.append(
                    metric("ops:worker", "messaging_outbox_phase_duration_seconds_bucket",
                           count, {"kind": phase, "le": le}, "counter")
                )
            records += [
                metric("ops:worker", "messaging_outbox_phase_duration_seconds_sum",
                       0.002 * 2 * seq, {"kind": phase}, "counter"),
                metric("ops:worker", "messaging_outbox_phase_duration_seconds_count",
                       2 * seq, {"kind": phase}, "counter"),
            ]
        records += [
            metric("ops:proxy", "messaging_proxy_requests_total", 3 * seq,
                   {"role": "proxy"}, "counter"),
            metric("ops:proxy", "messaging_proxy_upstream_errors_total", 0,
                   {"role": "proxy"}, "counter"),
            metric("ops:proxy", "messaging_proxy_ws_upgrades_total", seq,
                   {"role": "proxy"}, "counter"),
            metric("ops:proxy", "messaging_proxy_ws_active", 1,
                   {"role": "proxy"}, "gauge"),
        ]
        for le, count in (("0.01", seq), ("0.1", 2 * seq), ("+Inf", 2 * seq)):
            records.append(
                metric("ops:proxy", "messaging_proxy_request_duration_seconds_bucket",
                       count, {"le": le}, "counter")
            )
        records += [
            metric("ops:proxy", "messaging_proxy_request_duration_seconds_sum",
                   0.02 * 2 * seq, {}, "counter"),
            metric("ops:proxy", "messaging_proxy_request_duration_seconds_count",
                   2 * seq, {}, "counter"),
        ]
    if role == "edge":
        broker = step_value(
            seq, cfg.get("broker_steps", [(5, values["broker_frames"])])
        )
        hints = step_value(seq, cfg.get("hint_steps", [(5, values["hints"])]))
        revalidations = step_value(
            seq, cfg.get("revalidation_steps", [(5, values["hints"])])
        )
        records += [
            metric("ops:edge", "messaging_ws_connections_active", cfg["readers"],
                   {"role": "edge"}, "gauge"),
            metric("ops:edge", "messaging_ws_connections_pending", 0,
                   {"role": "edge"}, "gauge"),
            metric("ops:edge", "messaging_ws_subscriptions_active",
                   values["subscriptions"], {"role": "edge"}, "gauge"),
            metric("ops:edge", "messaging_ws_broker_frames_received_total", broker,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_hints_enqueued_total", hints,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_hints_duplicates_total", 0,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_hints_sent_total", hints,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_revalidations_total", revalidations,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_revalidation_errors_total", 0,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_slow_consumer_closes_total",
                   cfg.get("slow_consumer_closes", 0), {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_revocation_closes_total",
                   cfg.get("revocation_closes", 0), {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_admissions_total", cfg["readers"],
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_ws_admission_failures_total", 0,
                   {"role": "edge"}, "counter"),
            metric("ops:edge", "messaging_db_pool_in_use_connections", 1,
                   {"role": "edge"}, "gauge"),
            metric("ops:edge", "messaging_db_pool_wait_total", 0,
                   {"role": "edge"}, "counter"),
        ]
        for kind in ("hint", "idle"):
            for le, count in (("0.001", seq), ("0.01", 2 * seq), ("+Inf", 2 * seq)):
                records.append(
                    metric("ops:edge", "messaging_ws_revalidation_duration_seconds_bucket",
                           count, {"kind": kind, "le": le}, "counter")
                )
            records += [
                metric("ops:edge", "messaging_ws_revalidation_duration_seconds_sum",
                       0.002 * 2 * seq, {"kind": kind}, "counter"),
                metric("ops:edge", "messaging_ws_revalidation_duration_seconds_count",
                       2 * seq, {"kind": kind}, "counter"),
            ]
        for le, count in (("0.0005", seq), ("0.005", 2 * seq), ("+Inf", 2 * seq)):
            records.append(
                metric("ops:edge", "messaging_ws_hint_write_duration_seconds_bucket",
                       count, {"le": le}, "counter")
            )
        records += [
            metric("ops:edge", "messaging_ws_hint_write_duration_seconds_sum",
                   0.001 * 2 * seq, {}, "counter"),
            metric("ops:edge", "messaging_ws_hint_write_duration_seconds_count",
                   2 * seq, {}, "counter"),
        ]
    if role == "postgres":
        records += [
            metric("pg", "pg_db_xact_commit_total", 10 * seq, {}, "counter"),
            metric("pg", "pg_db_xact_rollback_total", 0, {}, "counter"),
            metric("pg", "pg_db_blocks_read_total", 5 * seq, {}, "counter"),
            metric("pg", "pg_db_blocks_hit_total", 100 * seq, {}, "counter"),
            metric("pg", "pg_wal_wal_bytes_total", 1000 * seq, {}, "counter"),
            metric("pg", "pg_wal_wal_sync_time_total", 2 * seq, {}, "counter"),
            metric("pg", "pg_statements_calls_total", 10 * seq, {}, "counter"),
            metric("pg", "pg_statements_exec_time_ms_total", 50 * seq, {}, "counter"),
            metric("pg", "pg_wait_backends", 2,
                   {"wait_event_type": "Client", "wait_event": "ClientRead",
                    "state": "idle", "backend_type": "client backend"}, "gauge"),
        ]
        for alias, scale in (("stmt_a", 5), ("stmt_b", 2)):
            records += [
                metric("pg", "pg_statement_total_exec_time_ms", scale * seq,
                       {"stmt_alias": alias}, "counter"),
                metric("pg", "pg_statement_calls_total", 3 * seq,
                       {"stmt_alias": alias}, "counter"),
            ]
    if role == "redis":
        values = setup_values(cfg)
        records += [
            metric("redis", "redis_connected_clients", 5, {}, "gauge"),
            metric("redis", "redis_used_memory", 1 * GIB, {}, "gauge"),
            metric("redis", "redis_used_memory_rss", 1200 * MB, {}, "gauge"),
            metric("redis", "redis_pubsub_numsub_total", values["subscriptions"],
                   {}, "gauge"),
            metric("redis", "redis_pubsub_numsub_zero", 0, {}, "gauge"),
            metric("redis", "redis_pubsub_numsub_max",
                   values["subscriptions"], {}, "gauge"),
            metric("redis", "redis_pubsub_numsub_rooms", 1, {}, "gauge"),
            metric("redis", "redis_pubsub_channels", 1, {}, "gauge"),
            metric("redis", "redis_pubsub_patterns", 0, {}, "gauge"),
            metric("redis", "redis_pubsub_numsub", values["subscriptions"],
                   {"room_alias": "room_0001"}, "gauge"),
            metric("redis", "redis_total_commands_processed", 100 * seq, {}, "counter"),
            metric("redis", "redis_total_net_input_bytes", 1000 * seq, {}, "counter"),
            metric("redis", "redis_total_net_output_bytes", 2000 * seq, {}, "counter"),
        ]
    return records


def make_run(
    tmp: str,
    name: str = "trial",
    *,
    architecture: str = "A2",
    readers: int = 3,
    writes: int = 2,
    measure_seconds: int = MEASURE_SECONDS,
    missing_roles: tuple[str, ...] = (),
    ntp_step_ns: int = 0,
    ntp_step_seq: int = 8,
    sync_uncertainty: dict[str, int] | None = None,
    redis_quota: float = 1.0,
    redis_memory_max: int = 2 * GIB,
    redis_cgroup: bool = True,
    artifacts: bool = True,
    cfg_extra: dict | None = None,
) -> tuple[Path, dict]:
    run = Path(tmp) / name
    (run / "run").mkdir(parents=True)
    (run / "telemetry").mkdir()
    (run / "raw").mkdir()
    sync = {"generator": 0, "api": 0, "edge": 0, "postgres": 0, "redis": 0}
    if sync_uncertainty:
        sync.update(sync_uncertainty)
    cfg = {
        "architecture": architecture,
        "readers": readers,
        "writes": writes,
        "measure_seconds": measure_seconds,
        "sync": sync,
        "redis_quota": redis_quota,
        "redis_memory_max": redis_memory_max,
        "redis_cgroup": redis_cgroup,
        "steal_increment": 0,
        "oom_kill": 0,
        "slow_consumer_closes": 0,
        "revocation_closes": 0,
    }
    if cfg_extra:
        cfg.update(cfg_extra)
    warmup_end = GEN_BASE + (START_OFFSET_SECONDS + WARMUP_SECONDS) * 1_000_000_000
    measure_end = warmup_end + measure_seconds * 1_000_000_000
    drain_cutoff = measure_end + DRAIN_SECONDS * 1_000_000_000
    start_ns = GEN_BASE + START_OFFSET_SECONDS * 1_000_000_000
    actual_end = measure_end + cfg.get("final_ack_late_ns", 25_000_000)
    send_done = {
        "start_ns": start_ns,
        "warmup_end_ns": warmup_end,
        "measure_end_ns": measure_end,
        "actual_end_ns": actual_end,
        "drain_cutoff_ns": drain_cutoff,
        "offered": writes,
        "sent": cfg.get("sent_override", writes),
        "failed": 0,
        "skipped": 0,
        "last_seq_by_room": {ROOM: writes},
    }
    (run / "run" / "send.done").write_text(
        json.dumps(send_done, indent=2) + "\n", encoding="utf-8"
    )
    manifest = {
        "schema_version": 2,
        "run_id": name,
        "cell": "C",
        "rep": 0,
        "seed": 7,
        "git_sha": "0123456789abcdef0123456789abcdef01234567",
        "architecture": architecture,
        "run_kind": "pilot",
        "rooms": [{"room_id": ROOM, "readers": [f"human:r{i}" for i in range(1, readers + 1)]}],
        "workload": {
            "warmup_seconds": WARMUP_SECONDS,
            "measure_seconds": measure_seconds,
            "drain_seconds": DRAIN_SECONDS,
            "offered_rate_per_second": 1,
        },
    }
    (run / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    # Raw accounting.
    canonical = []
    writes_rows = []
    for seq in range(1, writes + 1):
        message_id = MESSAGE_IDS[(ROOM, seq)]
        scheduled = start_ns + (seq - 1) * 1_000_000_000
        send_start = scheduled + 100_000
        ack = send_start + 2_000_000
        canonical.append(
            {
                "room_id": ROOM,
                "seq": seq,
                "message_id": message_id,
                "sender": "human:sender",
                "body_bytes": BODY_BYTES,
                "body_sha256": body_sha(ROOM, seq),
            }
        )
        writes_rows.append(
            {
                "v": 1,
                "type": "write",
                "run_id": name,
                "rep": 0,
                "seed": 7,
                "offer_index": seq,
                "phase": "warmup" if seq <= writes // 2 else "measure",
                "client_key": f"key-{seq}",
                "room_id": ROOM,
                "seq": seq,
                "message_id": message_id,
                "scheduled_ns": scheduled,
                "send_start_ns": send_start,
                "ack_ns": ack,
                "status": 201,
                "body_bytes": BODY_BYTES,
                "body_sha256": body_sha(ROOM, seq),
                "recipients": readers,
                "error": "",
            }
        )
    if cfg.get("canonical_override") is not None:
        canonical = canonical[: cfg["canonical_override"]]
    recipients = []
    for seq in range(1, writes + 1):
        scheduled = start_ns + (seq - 1) * 1_000_000_000
        for index in range(1, readers + 1):
            recipients.append(
                {
                    "v": 1,
                    "type": "recipient",
                    "run_id": name,
                    "rep": 0,
                    "room_id": ROOM,
                    "seq": seq,
                    "recipient": f"human:r{index}",
                    "hint_ns": scheduled + HINT_NS,
                    "applied_ns": scheduled + APPLIED_NS,
                    "status": "ok",
                    "fetch_count": 1,
                    "trigger": "hint",
                    "message_id": MESSAGE_IDS[(ROOM, seq)],
                    "body_sha256": body_sha(ROOM, seq),
                    "body_bytes": BODY_BYTES,
                    "error": "",
                }
            )
    write_jsonl(run / "raw" / "canonical.jsonl", canonical)
    write_jsonl(run / "raw" / "writes.jsonl", writes_rows)
    write_jsonl(run / "raw" / "recipients.jsonl", recipients)
    write_jsonl(
        run / "raw" / "fetches.jsonl",
        [
            {
                "v": 1, "type": "fetch", "run_id": name, "rep": 0,
                "room_id": ROOM, "seq": record["seq"],
                "recipient": record["recipient"], "attempt": 1,
                "after": 0, "start_ns": record["hint_ns"],
                "end_ns": record["applied_ns"], "status": 200,
                "pages": 1, "messages": 1, "max_seq": record["seq"],
                "trigger": "hint", "applied_through": record["seq"], "error": "",
            }
            for record in recipients
        ],
    )

    # Role telemetry.
    for role in telemetry.ROLES:
        if role in missing_roles:
            continue
        base = ROLE_BASES[role]
        offset = WALL_OFFSET + (GEN_BASE - base)
        records = []
        step = ntp_step_ns if role == "generator" else 0
        records.append(
            {
                "schema": "f3.2-telemetry/1",
                "type": "sample_start",
                "role": role,
                "clock_domain": f"{name}/{role}/host/monotonic",
                "run_id": name,
                "cell": "C",
                "rep": 0,
                "seq": 0,
                "t_mono_start_ns": base,
                "t_mono_end_ns": base + 20_000,
                "t_wall_start_ns": base + offset,
                "t_wall_end_ns": base + offset + 20_000,
                "wall_mono_offset_start_ns": offset,
                "wall_mono_offset_end_ns": offset,
                "wall_span_ns": 20_000,
                "sampling_cost_ns": 20_000,
                "config": {
                    "interval_ns": 1_000_000_000,
                    "sync_uncertainty_ns": sync[role],
                    "sources": {
                        "cgroup": {"enabled": True, "scope": "self", "v2": True},
                        "procfs": {"enabled": True},
                        "ops": (
                            [{"alias": "api"}, {"alias": "worker"}, {"alias": "proxy"}]
                            if role == "api" else
                            ([{"alias": "edge"}] if role == "edge" else [])
                        ),
                        "pg": {"enabled": role == "postgres"},
                        "redis": {"enabled": role == "redis"},
                    },
                },
                "startup_errors": cfg.get("startup_errors", []),
            }
        )
        for seq in range(TOTAL_SAMPLES + 1):
            mono_start = base + seq * 1_000_000_000
            applied_offset = offset + (step if (role == "generator" and seq >= ntp_step_seq) else 0)
            mono_end = mono_start + 20_000
            wall_start = mono_start + applied_offset
            wall_end = mono_end + applied_offset
            metrics = host_metrics(role, seq, cfg)
            if role == "redis" and cfg["redis_cgroup"]:
                metrics += cgroup_metrics(
                    cfg.get("redis_cgroup_labels") or {"container": "redis"}, seq, cfg,
                    cfg["redis_quota"], cfg["redis_memory_max"],
                )
            elif role != "redis":
                metrics += cgroup_metrics(
                    {"scope": "self"}, seq, cfg, -1.0, -1,
                )
                if role == "api":
                    metrics += cgroup_metrics({"container": "worker"}, seq, cfg, -1.0, -1)
                    metrics += cgroup_metrics({"container": "ingress"}, seq, cfg, -1.0, -1)
            metrics += engine_metrics(role, seq, cfg)
            sample = {
                "schema": "f3.2-telemetry/1",
                "type": "sample",
                "role": role,
                "clock_domain": f"{name}/{role}/host/monotonic",
                "run_id": name,
                "cell": "C",
                "rep": 0,
                "seq": seq,
                "t_mono_start_ns": mono_start,
                "t_mono_end_ns": mono_end,
                "t_wall_start_ns": wall_start,
                "t_wall_end_ns": wall_end,
                "wall_mono_offset_start_ns": applied_offset,
                "wall_mono_offset_end_ns": applied_offset,
                "wall_span_ns": 20_000,
                "interval_ns": 0 if seq == 0 else 1_000_000_000,
                "schedule_slip_ns": 0,
                "overrun": cfg.get("overrun", False) and role == "api" and seq == 3,
                "metrics": metrics,
                "errors": list(cfg.get("sample_errors") or []),
            }
            if cfg.get("wrong_run_id") and role == "api" and seq == 1:
                sample["run_id"] = "not-this-run"
            records.append(sample)
        records.append(
            {
                "schema": "f3.2-telemetry/1",
                "type": "sample_stop",
                "role": role,
                "clock_domain": f"{name}/{role}/host/monotonic",
                "run_id": name,
                "cell": "C",
                "rep": 0,
                "seq": TOTAL_SAMPLES + 1,
                "samples": TOTAL_SAMPLES + 1,
                "errors": cfg.get("stop_errors", 0),
                "overruns": 0,
                "stop_reason": "complete",
                "duration_ns": (TOTAL_SAMPLES + 1) * 1_000_000_000,
                "records_written": TOTAL_SAMPLES + 3,
                "t_mono_start_ns": base + (TOTAL_SAMPLES + 1) * 1_000_000_000,
                "t_mono_end_ns": base + (TOTAL_SAMPLES + 1) * 1_000_000_000 + 20_000,
                "t_wall_start_ns": base + (TOTAL_SAMPLES + 1) * 1_000_000_000 + offset,
                "t_wall_end_ns": base + (TOTAL_SAMPLES + 1) * 1_000_000_000 + offset + 20_000,
                "wall_mono_offset_start_ns": offset,
                "wall_mono_offset_end_ns": offset,
            }
        )
        write_jsonl(run / "telemetry" / f"{role}.jsonl", records)
    return run, cfg


def analyze_run(run: Path, *, architecture: str | None = None,
                strict_redis_cap: bool = False, out_name: str = "analysis") -> tuple[dict, Path]:
    out = run / out_name
    artifact = telemetry.analyze(
        run, out, architecture=architecture, strict_redis_cap=strict_redis_cap
    )
    return artifact, out


class AlignmentTest(unittest.TestCase):
    def test_boundary_samples_are_excluded_from_interior_rates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp,
                sync_uncertainty={"api": 2_000_000},
                cfg_extra={
                    "published_steps": [(4, 1), (10, 1)],
                    "delivered_steps": [(4, 3), (10, 3)],
                    "broker_steps": [(4, 3), (10, 3)],
                    "hint_steps": [(4, 3), (10, 3)],
                    "revalidation_steps": [(4, 3), (10, 3)],
                },
            )
            artifact, out = analyze_run(run)
            api_window = artifact["windows"]["roles"]["api"]
            # The sample on the scheduled warmup boundary and the sample on the
            # scheduled measure boundary are both ambiguous under 2 ms + drift.
            self.assertEqual(api_window["delta_ns"], 2_000_000)
            self.assertEqual(api_window["window_mode"], "interior")
            self.assertEqual(api_window["interior_seqs"], [5, 6, 7, 8, 9])
            self.assertNotIn(4, api_window["interior_seqs"])
            self.assertNotIn(10, api_window["interior_seqs"])
            # A counter stepped exactly on both excluded boundaries: the
            # interior engine view sees no step, while the outer quiescent
            # envelope reconciles both integer increments.
            worker = artifact["engine"]["worker"]
            self.assertEqual(
                worker["counters"]["messaging_outbox_published_total"]["delta"], 0
            )
            api_container = artifact["roles"]["api"]["containers"]["api"]
            # Four one-second intervals remain inside the 2 ms-shrunk window.
            self.assertEqual(api_container["usage_usec_delta"], 400_000)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["coverage"]["status"], "pass")
            gate5 = json.loads((out / "gate5_reconciliation.json").read_text(encoding="utf-8"))
            self.assertEqual(gate5["checks"]["writes_to_outbox"]["status"], "pass")
            self.assertEqual(gate5["checks"]["writes_to_outbox"]["observed"], 2)
            self.assertEqual(gate5["checks"]["writes_to_outbox"]["delta"], 0)
            self.assertEqual(gate5["status"], "pass")

    def test_generator_ntp_step_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, ntp_step_ns=10_000_000)
            artifact, out = analyze_run(run)
            generator = artifact["windows"]["generator"]
            self.assertTrue(generator["ntp_step_detected"])
            self.assertGreater(generator["wall_mono_offset_drift_ns"], 5_000_000)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["resource_hygiene"]["status"], "fail")
            self.assertIn(
                "ntp_step",
                " ".join(checks["checks"]["resource_hygiene"]["detail"]["violations"]),
            )

    def test_missing_generator_is_incomplete_not_a_crash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, missing_roles=("generator",))
            artifact, out = analyze_run(run)
            self.assertFalse(artifact["windows"]["mapping_available"])
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["files_present"]["status"], "fail")
            self.assertEqual(checks["status"], "incomplete")
            self.assertTrue((out / "figures" / "latency-waterfall.svg").is_file())


class CoverageAndEvidenceTest(unittest.TestCase):
    def test_fallback_bracket_cannot_pass_coverage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # api's 3 s uncertainty leaves no sample fully inside the
            # 2 s-shrunk measure window; only a boundary bracket remains.
            run, _cfg = make_run(tmp, sync_uncertainty={"api": 3_000_000_000})
            artifact, out = analyze_run(run)
            api_window = artifact["windows"]["roles"]["api"]
            self.assertEqual(api_window["window_mode"], "fallback_bracket")
            self.assertEqual(api_window["interior_samples"], 2)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            coverage = checks["checks"]["coverage"]
            self.assertEqual(coverage["detail"]["roles"]["api"]["window_mode"], "fallback_bracket")
            self.assertFalse(coverage["detail"]["roles"]["api"]["ok"])
            self.assertEqual(coverage["status"], "fail")

    def test_missing_redis_file_returns_incomplete_instead_of_crashing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, missing_roles=("redis",))
            artifact, out = analyze_run(run)
            self.assertFalse(artifact["engine"]["redis"]["available"])
            self.assertEqual(artifact["engine"]["redis"]["pubsub_rooms"], {})
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["redis_cap"]["status"], "warn")
            self.assertEqual(checks["checks"]["files_present"]["status"], "fail")
            self.assertEqual(checks["status"], "incomplete")
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            self.assertEqual(
                gate5["checks"]["active_subscriptions"]["status"], "unavailable"
            )
            self.assertEqual(gate5["status"], "incomplete")

    def test_per_sample_cgroup_errors_fail_collector_health(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp,
                cfg_extra={
                    "sample_errors": [
                        {"source": "cgroup", "category": "cgroup_read", "detail": "cpu.stat"}
                    ]
                },
            )
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            health = checks["checks"]["collector_health"]
            self.assertEqual(health["status"], "fail")
            self.assertFalse(health["detail"]["roles"]["api"]["ok"])
            self.assertEqual(
                health["detail"]["roles"]["api"]["sample_error_counts"], {"cgroup": 17}
            )
            self.assertEqual(checks["status"], "fail")

    def test_once_only_host_pressure_missing_passes_collector_health(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            notices = [
                {"source": "host", "category": "pressure_missing", "detail": "cpu"},
                {"source": "host", "category": "pressure_missing", "detail": "memory"},
                {"source": "host", "category": "pressure_missing", "detail": "io"},
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") == 0:
                    record["errors"] = list(notices)
                elif record.get("type") == "sample_stop":
                    record["errors"] = 3
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            health = checks["checks"]["collector_health"]
            self.assertEqual(health["status"], "pass")
            api_health = health["detail"]["roles"]["api"]
            self.assertTrue(api_health["ok"])
            self.assertEqual(api_health["sample_stop_errors"], 3)
            self.assertEqual(api_health["actionable_stop_errors"], 0)
            self.assertEqual(api_health["sample_error_counts"], {})
            self.assertEqual(len(api_health["optional_capability_notices"]), 3)

    def test_repeated_pressure_missing_fails_collector_health(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") in (0, 1):
                    record["errors"] = [
                        {"source": "host", "category": "pressure_missing", "detail": "cpu"}
                    ]
                elif record.get("type") == "sample_stop":
                    record["errors"] = 2
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            health = checks["checks"]["collector_health"]
            self.assertEqual(health["status"], "fail")
            api_health = health["detail"]["roles"]["api"]
            self.assertFalse(api_health["ok"])
            self.assertEqual(api_health["actionable_stop_errors"], 1)
            self.assertEqual(api_health["sample_error_counts"], {"host": 1})

    def test_extra_stop_error_or_lower_stop_error_with_benign_notices_fails(self) -> None:
        for stop_err, expected_actionable in ((4, 1), (2, 2)):
            with tempfile.TemporaryDirectory() as tmp:
                run, _cfg = make_run(tmp)
                api_path = run / "telemetry" / "api.jsonl"
                records = [
                    json.loads(line)
                    for line in api_path.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                notices = [
                    {"source": "host", "category": "pressure_missing", "detail": "cpu"},
                    {"source": "host", "category": "pressure_missing", "detail": "memory"},
                    {"source": "host", "category": "pressure_missing", "detail": "io"},
                ]
                for record in records:
                    if record.get("type") == "sample" and record.get("seq") == 0:
                        record["errors"] = list(notices)
                    elif record.get("type") == "sample_stop":
                        record["errors"] = stop_err
                write_jsonl(api_path, records)
                _artifact, out = analyze_run(run)
                checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
                health = checks["checks"]["collector_health"]
                self.assertEqual(health["status"], "fail")
                api_health = health["detail"]["roles"]["api"]
                self.assertFalse(api_health["ok"])
                self.assertEqual(api_health["sample_error_counts"], {})
                self.assertEqual(api_health["actionable_stop_errors"], expected_actionable)

    def test_midrun_pressure_missing_and_list_stop_errors_and_missing_stop_fail(self) -> None:
        # 1. Mid-run pressure_missing after host_pressure_cpu_* was already observed
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") == 0:
                    record["metrics"].append(
                        metric("host", "host_pressure_cpu_some_avg10_percent", 0.5)
                    )
                elif record.get("type") == "sample" and record.get("seq") == 5:
                    record["errors"] = [
                        {"source": "host", "category": "pressure_missing", "detail": "cpu"}
                    ]
                elif record.get("type") == "sample_stop":
                    record["errors"] = 1
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["collector_health"]["status"], "fail")
            self.assertEqual(
                checks["checks"]["collector_health"]["detail"]["roles"]["api"]["sample_error_counts"],
                {"host": 1},
            )

        # 2. List-form sample_stop.errors with real error dicts cannot be masked by benign notices
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") == 0:
                    record["errors"] = [
                        {"source": "host", "category": "pressure_missing", "detail": "cpu"},
                        {"source": "host", "category": "pressure_missing", "detail": "memory"},
                        {"source": "host", "category": "pressure_missing", "detail": "io"},
                    ]
                elif record.get("type") == "sample_stop":
                    record["errors"] = [
                        {"source": "services", "category": "boom"},
                        {"source": "services", "category": "boom"},
                        {"source": "services", "category": "boom"},
                    ]
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            api_health = checks["checks"]["collector_health"]["detail"]["roles"]["api"]
            self.assertFalse(api_health["ok"])
            self.assertEqual(api_health["actionable_stop_errors"], 3)

        # 3. Missing sample_stop fails collector_health even when only notices occurred
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            kept = []
            for record in records:
                if record.get("type") == "sample_stop":
                    continue
                if record.get("type") == "sample" and record.get("seq") == 0:
                    record["errors"] = [
                        {"source": "host", "category": "pressure_missing", "detail": "cpu"}
                    ]
                kept.append(record)
            write_jsonl(api_path, kept)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["collector_health"]["status"], "fail")
            self.assertFalse(checks["checks"]["collector_health"]["detail"]["roles"]["api"]["ok"])

    def test_generator_without_cgroup_is_not_applicable_for_oom(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            gen_path = run / "telemetry" / "generator.jsonl"
            records = [
                json.loads(line)
                for line in gen_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample_start":
                    record.setdefault("config", {}).setdefault("sources", {})["cgroup"] = {
                        "enabled": False,
                        "status": "disabled",
                    }
                elif record.get("type") == "sample":
                    record["metrics"] = [
                        m for m in record.get("metrics", []) if m.get("source") != "cgroup"
                    ]
            write_jsonl(gen_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            hygiene = checks["checks"]["resource_hygiene"]
            self.assertEqual(hygiene["status"], "pass")
            self.assertEqual(hygiene["detail"]["oom_missing_roles"], [])
            self.assertEqual(hygiene["detail"]["oom_not_applicable_roles"], ["generator"])

    def test_generator_with_cgroup_enabled_and_missing_oom_is_incomplete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            gen_path = run / "telemetry" / "generator.jsonl"
            records = [
                json.loads(line)
                for line in gen_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample_start":
                    record.setdefault("config", {}).setdefault("sources", {})["cgroup"] = {
                        "enabled": True,
                        "status": "ready",
                    }
                elif record.get("type") == "sample":
                    record["metrics"] = [
                        m for m in record.get("metrics", []) if m.get("source") != "cgroup"
                    ]
            write_jsonl(gen_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            hygiene = checks["checks"]["resource_hygiene"]
            self.assertEqual(hygiene["status"], "incomplete")
            self.assertIn("generator", hygiene["detail"]["oom_missing_roles"])
            self.assertNotIn("generator", hygiene["detail"]["oom_not_applicable_roles"])

    def test_per_container_oom_coverage_flags_missing_sibling_container(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample_start":
                    record.setdefault("config", {}).setdefault("sources", {})["cgroup"] = {
                        "enabled": True,
                        "status": "ready",
                        "targets": [
                            {"container": "api", "scope": "pid", "status": "ready"},
                            {"container": "worker", "scope": "pid", "status": "ready"},
                        ],
                    }
                elif record.get("type") == "sample":
                    record["metrics"] = [
                        m
                        for m in record.get("metrics", [])
                        if not (
                            m.get("source") == "cgroup"
                            and m.get("name") == "cgroup_memory_events_oom_kill_total"
                            and (m.get("labels") or {}).get("container") == "worker"
                        )
                    ]
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            hygiene = checks["checks"]["resource_hygiene"]
            self.assertEqual(hygiene["status"], "incomplete")
            self.assertIn("api", hygiene["detail"]["oom_missing_roles"])
            self.assertIn("api:worker", hygiene["detail"]["oom_missing_containers"])

    def test_zero_byte_and_missing_sample_start_do_not_crash_analyzer(self) -> None:
        # 1. Zero-byte role file produces structured failure instead of AttributeError
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            (run / "telemetry" / "api.jsonl").write_text("", encoding="utf-8")
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["files_present"]["status"], "fail")
            self.assertIn("api", checks["checks"]["files_present"]["detail"]["missing_or_empty"])

        # 2. Role file with samples but no sample_start produces structured failure
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip() and json.loads(line).get("type") != "sample_start"
            ]
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["run_id_integrity"]["status"], "fail")

    def test_pressure_missing_guards_and_positive_list_stop_errors(self) -> None:
        # 1. Sample-0 pressure_missing fails if a pressure metric also appears
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") == 0:
                    record["metrics"].append(
                        metric("host", "host_pressure_cpu_some_avg10_percent", 0.2)
                    )
                    record["errors"] = [
                        {"source": "host", "category": "pressure_missing", "detail": "cpu"}
                    ]
                elif record.get("type") == "sample_stop":
                    record["errors"] = 1
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["collector_health"]["status"], "fail")

        # 2. Late pressure_missing (seq 5) fails even with zero pressure metrics
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") == 5:
                    record["errors"] = [
                        {"source": "host", "category": "pressure_missing", "detail": "cpu"}
                    ]
                elif record.get("type") == "sample_stop":
                    record["errors"] = 1
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["collector_health"]["status"], "fail")

        # 3. Positive list-form sample_stop.errors with only benign notices passes
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            notices = [
                {"source": "host", "category": "pressure_missing", "detail": "cpu"},
                {"source": "host", "category": "pressure_missing", "detail": "memory"},
            ]
            for record in records:
                if record.get("type") == "sample" and record.get("seq") == 0:
                    record["errors"] = list(notices)
                elif record.get("type") == "sample_stop":
                    record["errors"] = list(notices)
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["collector_health"]["status"], "pass")

    def test_unobserved_configured_container_and_oom_kill_with_missing_sibling(self) -> None:
        # 1. Configured target absent from samples marks container missing
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample_start":
                    record.setdefault("config", {}).setdefault("sources", {})["cgroup"] = {
                        "enabled": True,
                        "status": "ready",
                        "targets": [
                            {"container": "api", "scope": "pid", "status": "ready"},
                            {"container": "worker", "scope": "pid", "status": "ready"},
                            {"container": "ghost_sidecar", "scope": "pid", "status": "ready"},
                        ],
                    }
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            hygiene = checks["checks"]["resource_hygiene"]
            self.assertEqual(hygiene["status"], "incomplete")
            self.assertIn("api:ghost_sidecar", hygiene["detail"]["oom_missing_containers"])

        # 2. Observed OOM kill on one container still fails even when a sibling lacks OOM
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            api_path = run / "telemetry" / "api.jsonl"
            records = [
                json.loads(line)
                for line in api_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample_start":
                    record.setdefault("config", {}).setdefault("sources", {})["cgroup"] = {
                        "enabled": True,
                        "status": "ready",
                        "targets": [
                            {"container": "api", "scope": "pid", "status": "ready"},
                            {"container": "worker", "scope": "pid", "status": "ready"},
                        ],
                    }
                elif record.get("type") == "sample":
                    kept = []
                    for m in record.get("metrics", []):
                        if (
                            m.get("source") == "cgroup"
                            and m.get("name") == "cgroup_memory_events_oom_kill_total"
                            and (m.get("labels") or {}).get("container") == "worker"
                        ):
                            continue
                        if (
                            m.get("source") == "cgroup"
                            and m.get("name") == "cgroup_memory_events_oom_kill_total"
                            and (m.get("labels") or {}).get("scope") == "self"
                            and record.get("seq", 0) >= 5
                        ):
                            m = dict(m, value=1)
                        kept.append(m)
                    record["metrics"] = kept
            write_jsonl(api_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            hygiene = checks["checks"]["resource_hygiene"]
            self.assertEqual(hygiene["status"], "fail")
            self.assertEqual(hygiene["detail"]["oom_kill_delta"], 1)

    def test_container_role_cannot_opt_out_of_cgroup_oom_hygiene(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, redis_cgroup=False)
            redis_path = run / "telemetry" / "redis.jsonl"
            records = [
                json.loads(line)
                for line in redis_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for record in records:
                if record.get("type") == "sample_start":
                    record.setdefault("config", {}).setdefault("sources", {})["cgroup"] = {
                        "enabled": False,
                        "status": "disabled",
                    }
            write_jsonl(redis_path, records)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            hygiene = checks["checks"]["resource_hygiene"]
            self.assertEqual(hygiene["status"], "incomplete")
            self.assertIn("redis", hygiene["detail"]["oom_missing_roles"])
            self.assertNotIn("redis", hygiene["detail"]["oom_not_applicable_roles"])

    def test_legacy_explicit_scope_maps_to_role_container(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp, cfg_extra={"redis_cgroup_labels": {"scope": "explicit"}}
            )
            artifact, out = analyze_run(run, strict_redis_cap=True)
            self.assertIn("redis", artifact["roles"]["redis"]["containers"])
            self.assertEqual(
                artifact["roles"]["redis"]["containers"]["redis"]["quota_vcpus"], 1.0
            )
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["redis_cap"]["status"], "pass")
            self.assertEqual(checks["checks"]["redis_cap"]["detail"]["container"], "redis")

    def test_missing_raw_accounting_makes_delivery_checks_unavailable(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            (run / "raw" / "canonical.jsonl").unlink()
            (run / "raw" / "writes.jsonl").unlink()
            _artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            for name in ("publish_subscriber_sum", "ws_hints_written",
                         "recipient_bodies_applied"):
                self.assertEqual(gate5["checks"][name]["status"], "unavailable", name)
            # The outbox check still sees a real mismatch: canonical writes are
            # absent while the worker reports publishes, so Gate 5 fails.
            self.assertEqual(gate5["status"], "fail")

    def test_verified_recipients_dedupe_and_require_declared_readers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            raw = telemetry.load_raw(run)
            manifest = telemetry.load_manifest(run)
            first = dict(raw["recipients"]["records"][0])
            raw["recipients"]["records"].append(dict(first))
            raw["recipients"]["records"].append(
                {**first, "recipient": "human:stranger"}
            )
            count, source = telemetry._verified_recipients(raw, manifest)
            self.assertEqual(source, "recipients_joined_to_canonical")
            # 2 writes × 3 declared readers; the duplicate and the undeclared
            # recipient must not inflate the count.
            self.assertEqual(count, 6)


class RedisCapTest(unittest.TestCase):
    def test_one_vcpu_two_gib_cap_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            _artifact, out = analyze_run(run, strict_redis_cap=True)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            cap = checks["checks"]["redis_cap"]
            self.assertEqual(cap["status"], "pass")
            self.assertTrue(cap["detail"]["quota_ok"])
            self.assertTrue(cap["detail"]["memory_ok"])

    def test_cap_mismatch_fails_only_in_strict_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, redis_quota=2.0, redis_memory_max=1 * GIB)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["redis_cap"]["status"], "warn")
            self.assertEqual(checks["status"], "pass")
            strict_out = run / "analysis-strict"
            telemetry.analyze(run, strict_out, strict_redis_cap=True)
            strict = json.loads(
                (strict_out / "telemetry_checks.json").read_text(encoding="utf-8")
            )
            self.assertEqual(strict["checks"]["redis_cap"]["status"], "fail")
            self.assertEqual(strict["status"], "fail")

    def test_missing_redis_cgroup_fails_when_strict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, redis_cgroup=False)
            _artifact, out = analyze_run(run, strict_redis_cap=True)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["redis_cap"]["status"], "fail")

    def test_missing_redis_cgroup_warns_without_strict_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, redis_cgroup=False)
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["redis_cap"]["status"], "warn")
            # No Redis cgroup means no OOM evidence for that role, so the
            # resource-hygiene check is honestly incomplete, not a pass.
            self.assertEqual(
                checks["checks"]["resource_hygiene"]["status"], "incomplete"
            )
            self.assertIn(
                "redis",
                checks["checks"]["resource_hygiene"]["detail"]["oom_missing_roles"],
            )
            self.assertEqual(checks["status"], "incomplete")
            self.assertTrue(
                any("redis_cap" in warning for warning in checks["warnings"])
            )


class GateFiveTest(unittest.TestCase):
    def test_a2_two_publishes_three_subscribers_six_frames(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, architecture="A2")
            artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            self.assertEqual(gate5["status"], "pass")
            self.assertEqual(gate5["denominators"]["expected_subs"], 3)
            self.assertEqual(gate5["denominators"]["expected_deliveries"], 6)
            self.assertEqual(gate5["denominators"]["expected_broker_frames"], 6)
            for name, check in gate5["checks"].items():
                self.assertEqual(check["status"], "pass", name)
            self.assertEqual(gate5["checks"]["writes_to_outbox"]["observed"], 2)
            self.assertEqual(gate5["checks"]["active_subscriptions"]["observed"], 3)
            self.assertEqual(gate5["checks"]["publish_subscriber_sum"]["observed"], 6)
            self.assertEqual(gate5["checks"]["broker_frames_received"]["observed"], 6)
            self.assertEqual(gate5["checks"]["ws_hints_written"]["observed"], 6)
            self.assertEqual(gate5["checks"]["recipient_bodies_applied"]["observed"], 6)
            self.assertEqual(
                artifact["engine"]["edge"]["subscriptions_active_steady"], 3
            )

    def test_a3_two_publishes_one_subscription_two_frames(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, architecture="A3")
            artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            self.assertEqual(gate5["status"], "pass")
            self.assertEqual(gate5["architecture"], "A3")
            self.assertEqual(gate5["denominators"]["expected_subs"], 1)
            self.assertEqual(gate5["denominators"]["expected_deliveries"], 6)
            self.assertEqual(gate5["denominators"]["expected_broker_frames"], 2)
            for name, check in gate5["checks"].items():
                self.assertEqual(check["status"], "pass", name)
            self.assertEqual(gate5["checks"]["active_subscriptions"]["observed"], 1)
            self.assertEqual(gate5["checks"]["publish_subscriber_sum"]["observed"], 2)
            self.assertEqual(gate5["checks"]["broker_frames_received"]["observed"], 2)
            self.assertEqual(gate5["checks"]["ws_hints_written"]["observed"], 6)
            self.assertEqual(gate5["checks"]["recipient_bodies_applied"]["observed"], 6)
            self.assertEqual(
                artifact["engine"]["edge"]["subscriptions_active_steady"], 1
            )

    def test_publish_subscriber_shortfall_is_a_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp,
                cfg_extra={
                    "delivered_steps": [(5, 5)],
                    "broker_steps": [(5, 5)],
                },
            )
            _artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            self.assertEqual(gate5["status"], "fail")
            self.assertEqual(gate5["checks"]["publish_subscriber_sum"]["status"], "fail")
            self.assertEqual(gate5["checks"]["publish_subscriber_sum"]["delta"], -1)
            self.assertEqual(gate5["checks"]["broker_frames_received"]["status"], "pass")
            self.assertEqual(gate5["checks"]["ws_hints_written"]["status"], "pass")

    def test_absent_retry_counter_does_not_relax_equality(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp,
                cfg_extra={
                    "omit_retries": True,
                    "delivered_steps": [(5, 5)],
                    "broker_steps": [(5, 5)],
                },
            )
            _artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            check = gate5["checks"]["publish_subscriber_sum"]
            self.assertIsNone(check["detail"]["publish_retries"])
            self.assertFalse(check["detail"]["redelivery_observed"])
            self.assertEqual(check["status"], "fail")

    def test_observed_retry_relaxes_to_at_least_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp,
                cfg_extra={
                    "retry_steps": [(5, 1)],
                    "delivered_steps": [(5, 7)],
                    "broker_steps": [(5, 7)],
                },
            )
            _artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            check = gate5["checks"]["publish_subscriber_sum"]
            self.assertTrue(check["detail"]["redelivery_observed"])
            self.assertEqual(check["detail"]["publish_retries"], 1)
            self.assertEqual(check["observed"], 7)
            self.assertEqual(check["status"], "pass")
            self.assertEqual(gate5["checks"]["broker_frames_received"]["status"], "pass")

    def test_writes_outbox_hole_is_a_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, cfg_extra={"canonical_override": 1})
            _artifact, out = analyze_run(run)
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            self.assertEqual(gate5["checks"]["writes_to_outbox"]["status"], "fail")
            self.assertEqual(gate5["checks"]["writes_to_outbox"]["detail"]["canonical"], 1)
            self.assertEqual(gate5["status"], "fail")

    def test_zero_warmup_run_is_accepted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, architecture="A2")
            manifest_path = run / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["workload"]["warmup_seconds"] = 0
            manifest["workload"]["measure_seconds"] = 10
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            done_path = run / "run" / "send.done"
            done = json.loads(done_path.read_text(encoding="utf-8"))
            done["warmup_end_ns"] = done["start_ns"]
            done_path.write_text(json.dumps(done), encoding="utf-8")
            _artifact, out = analyze_run(run)
            gate5 = json.loads((out / "gate5_reconciliation.json").read_text(encoding="utf-8"))
            self.assertEqual(gate5["status"], "pass")
            self.assertEqual(gate5["provenance"]["warmup_seconds"], 0)


class RejectionTest(unittest.TestCase):
    def test_missing_role_file_is_reported_incomplete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, missing_roles=("edge",))
            artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["files_present"]["status"], "fail")
            self.assertIn("edge", checks["checks"]["files_present"]["detail"]["missing_or_empty"])
            self.assertEqual(checks["status"], "incomplete")
            self.assertFalse(artifact["engine"]["edge"]["available"])
            gate5 = json.loads(
                (out / "gate5_reconciliation.json").read_text(encoding="utf-8")
            )
            self.assertEqual(gate5["checks"]["broker_frames_received"]["status"], "unavailable")
            self.assertEqual(gate5["status"], "incomplete")

    def test_wrong_run_id_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp, cfg_extra={"wrong_run_id": True})
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            self.assertEqual(checks["checks"]["run_id_integrity"]["status"], "fail")
            self.assertIn("api", checks["checks"]["run_id_integrity"]["detail"]["issues"])
            self.assertEqual(checks["status"], "fail")

    def test_collector_stop_errors_and_overruns_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(
                tmp, cfg_extra={"stop_errors": 1, "overrun": True}
            )
            _artifact, out = analyze_run(run)
            checks = json.loads((out / "telemetry_checks.json").read_text(encoding="utf-8"))
            health = checks["checks"]["collector_health"]
            self.assertEqual(health["status"], "fail")
            self.assertGreaterEqual(health["detail"]["roles"]["api"]["overruns"], 1)
            self.assertEqual(health["detail"]["roles"]["api"]["sample_stop_errors"], 1)

    def test_summary_run_id_mismatch_is_an_input_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            summary = run / "outside-summary.json"
            summary.write_text(json.dumps({"run_id": "other"}), encoding="utf-8")
            with self.assertRaises(telemetry.TelemetryError):
                telemetry.analyze(run, run / "analysis", summary_path=summary)


class MetricsTest(unittest.TestCase):
    def test_api_histogram_quantiles_and_exact_mean(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            artifact, _out = analyze_run(run)
            histogram = artifact["engine"]["api"]["request_duration_seconds"]["send"]
            # Count increases by one per sample, sum by 0.02 s, so the exact
            # mean is 20 ms regardless of bucket layout.
            self.assertAlmostEqual(histogram["mean_ms"], 20.0, places=3)
            self.assertEqual(histogram["count"], 20)
            self.assertEqual(histogram["p50"]["upper_bound_ms"], 10.0)
            self.assertEqual(histogram["p95"]["upper_bound_ms"], 100.0)
            self.assertEqual(histogram["p99"]["upper_bound_ms"], 100.0)
            self.assertGreaterEqual(histogram["p50"]["interpolated_ms"], 5.0)
            self.assertLessEqual(histogram["p50"]["interpolated_ms"], 10.0)
            # Closed status classes ("4xx") count as HTTP errors too.
            self.assertEqual(artifact["engine"]["api"]["http_error_delta"], 5)
            self.assertEqual(
                artifact["engine"]["api"]["status_totals"],
                {"2xx": 30, "4xx": 5},
            )
            self.assertIn("history", artifact["engine"]["api"]["request_duration_seconds"])
            self.assertIn(
                "in_use_connections", artifact["engine"]["api"]["db_pool"]
            )
            self.assertIn("wait_total", artifact["engine"]["worker"]["db_pool"])
            self.assertIn("wait_total", artifact["engine"]["edge"]["db_pool"])

    def test_container_allocation_normalized_cpu_and_cap_reference(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            artifact, _out = analyze_run(run)
            redis_container = artifact["roles"]["redis"]["containers"]["redis"]
            self.assertEqual(redis_container["quota_vcpus"], 1.0)
            self.assertEqual(redis_container["effective_vcpus"], 1.0)
            # 100 ms of CPU per 1 s wall on a 1-vCPU quota is 10 %.
            self.assertAlmostEqual(redis_container["cpu_pct"], 10.0, places=3)
            self.assertAlmostEqual(redis_container["cpu_pct_of_one_vcpu"], 10.0, places=3)
            api_container = artifact["roles"]["api"]["containers"]["api"]
            self.assertEqual(api_container["quota_vcpus"], -1.0)
            self.assertEqual(api_container["effective_vcpus"], 4.0)
            self.assertAlmostEqual(api_container["cpu_pct"], 2.5, places=3)

    def test_histogram_quantiles_use_the_inf_bucket_denominator(self) -> None:
        def key(name: str, labels: dict) -> tuple:
            return ("ops:api", name, tuple(sorted(labels.items())))

        role = {
            "role": "api",
            "samples": [{"t_mono_start_ns": 0}, {"t_mono_start_ns": 1_000_000_000}],
            "series": {
                key("demo_bucket", {"le": "0.01"}): [(0, 1), (1, 1)],
                key("demo_bucket", {"le": "0.5"}): [(0, 5), (1, 9)],
                key("demo_bucket", {"le": "+Inf"}): [(0, 5), (1, 10)],
                key("demo_count", {}): [(0, 0), (1, 3)],
            },
        }
        selected = {"interior_indices": [0, 1], "outer_indices": [0, 1]}
        block = telemetry.histogram_summary(role, selected, "demo")
        assert block is not None
        self.assertEqual(block["count"], 3)
        self.assertEqual(block["rank_count"], 5)
        self.assertEqual(block["rank_source"], "+Inf bucket")
        self.assertFalse(block["p50"]["overflow"])
        self.assertEqual(
            block["p50"]["method"], "linear_bucket_interpolation_approx"
        )
        # p99 is only knowable as "beyond the last finite bucket".
        self.assertTrue(block["p99"]["overflow"])
        self.assertIsNone(block["p99"]["upper_bound_ms"])
        self.assertAlmostEqual(block["p99"]["interpolated_ms"], 500.0)

    def test_postgres_and_redis_extraction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            artifact, _out = analyze_run(run)
            postgres = artifact["engine"]["postgres"]
            self.assertAlmostEqual(postgres["cache_hit_ratio"], 100 / 105, places=6)
            self.assertEqual(postgres["wait_backends"]["top"][0]["wait_event"], "ClientRead")
            self.assertEqual(postgres["statements_top"][0]["stmt_alias"], "stmt_a")
            redis = artifact["engine"]["redis"]
            self.assertEqual(redis["pubsub_rooms"]["room_0001"]["steady"], 3)
            self.assertEqual(redis["counters"]["redis_total_commands_processed"]["delta"], 500)
            worker = artifact["engine"]["worker"]
            self.assertEqual(worker["backlog_end"], 0)
            self.assertEqual(worker["counters"]["messaging_outbox_published_total"]["delta"], 2)


class SvgTest(unittest.TestCase):
    def test_svgs_are_valid_xml_deterministic_and_provenance_stamped(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run, _cfg = make_run(tmp)
            artifact, out_a = analyze_run(run, out_name="analysis-a")
            _artifact, out_b = analyze_run(run, out_name="analysis-b")
            for name in (
                "latency-waterfall.svg",
                "role-utilization.svg",
                "fanout-conservation.svg",
            ):
                path_a = out_a / "figures" / name
                path_b = out_b / "figures" / name
                self.assertTrue(path_a.is_file(), name)
                self.assertGreater(path_a.stat().st_size, 1000, name)
                self.assertEqual(path_a.read_bytes(), path_b.read_bytes(), name)
                root = ET.parse(path_a).getroot()
                self.assertTrue(root.tag.endswith("svg"))
                text = path_a.read_text(encoding="utf-8")
                self.assertIn(artifact["provenance"]["run_id"], text)
                self.assertIn("cell C", text)
                self.assertIn("rep 0", text)
                self.assertIn("seed 7", text)
                self.assertIn(artifact["provenance"]["git_sha"], text)
                self.assertIn("A2", text)
                self.assertEqual(root.attrib["viewBox"], f"0 0 {root.attrib['width']} {root.attrib['height']}")
            waterfall = (out_a / "figures" / "latency-waterfall.svg").read_text(encoding="utf-8")
            self.assertIn("Independent stage durations", waterfall)
            self.assertIn("not additive", waterfall)
            # JSON artifacts are deterministic too.
            for name in (
                "telemetry_summary.json",
                "telemetry_checks.json",
                "gate5_reconciliation.json",
            ):
                self.assertEqual(
                    (out_a / name).read_bytes(), (out_b / name).read_bytes(), name
                )


    def test_latency_waterfall_renders_overflow_and_method_cue(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "waterfall.svg"
            provenance = {
                "run_id": "trial",
                "cell": "C",
                "rep": 0,
                "seed": 7,
                "architecture": "A2",
                "git_sha": "0" * 40,
                "manifest_sha256": "0" * 64,
            }
            stage = {
                "label": "API send handler",
                "kind": "histogram_approx",
                "count": 20,
                "p50_ms": 10.0,
                "p95_ms": 100.0,
                "p99_ms": 5000.0,
                "overflow": {"p50": False, "p95": False, "p99": True},
                "note": "server histogram (route=send)",
            }
            telemetry.write_latency_waterfall(path, [stage], provenance)
            text = path.read_text(encoding="utf-8")
            self.assertIn("&gt;5000 ms", text)
            self.assertIn("13-bucket linear approximation", text)
            self.assertIn("exact nearest-rank", text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
