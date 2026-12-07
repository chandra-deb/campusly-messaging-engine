#!/usr/bin/env python3
"""Prepare, run, and preserve one isolated F3.2 A2 trial."""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import ipaddress
import json
import math
import os
import re
import stat
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk/python"))
from messaging import Client, MessagingError  # noqa: E402

RUN_ID = re.compile(r"f3\.2-[A-Za-z0-9_-]{1,59}")
KINDS = ("functional", "pilot", "accepted_candidate")
# Minimum measure-cohort completions before a p99 is worth quoting. The
# analyzer treats it as a validity criterion, never as acceptance.
DEFAULT_P99_MIN_COMPLETIONS = 20


def read(path):
    return json.loads(path.read_bytes())


def write_once(path, value):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as out:
        json.dump(value, out, indent=2, sort_keys=True)
        out.write("\n")


def digest(path):
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def private_path(config, run_dir):
    path = config.resolve()
    if path.is_relative_to(run_dir.resolve()):
        raise ValueError("credentials must be outside the evidence directory")
    if path.is_relative_to(ROOT) and not path.is_relative_to(ROOT / ".local"):
        raise ValueError("in-repository credentials must be under .local")
    return path


def client_urls(api, edge, kind):
    for raw, tls_scheme, clear_scheme, path in (
        (api, "https", "http", ""), (edge, "wss", "ws", "/v1/ws")
    ):
        url = urlsplit(raw)
        if not url.hostname or url.username or url.password or url.query or url.fragment:
            raise ValueError("invalid lab endpoint")
        if url.path.rstrip("/") != path:
            raise ValueError("expected API origin and WebSocket /v1/ws URL")
        if url.scheme == tls_scheme:
            continue
        try:
            loopback = ipaddress.ip_address(url.hostname).is_loopback
        except ValueError:
            loopback = url.hostname == "localhost"
        if kind != "functional" or url.scheme != clear_scheme or not loopback:
            raise ValueError("verified TLS is required outside loopback functional checks")


def validate_plan(plan):
    if plan.get("schema_version") != 1 or plan.get("architecture") != "A2":
        raise ValueError("expected a schema-version 1 A2 plan")
    kind = plan["run_kind"]
    if kind not in KINDS:
        raise ValueError("invalid run kind")
    readers = plan["readers"]
    if type(readers) is not int or readers < 1:
        raise ValueError("expected at least one measured reader")
    workload = plan["workload"]
    if workload["arrival"] not in ("poisson", "fixed"):
        raise ValueError("invalid arrival policy")
    if workload["payload_sizes"] != [128] or workload["payload_mix"] != [1]:
        raise ValueError("F3.2 uses 128-byte bodies")
    rate = workload["offered_rate_per_second"]
    if isinstance(rate, bool) or not math.isfinite(rate) or rate <= 0:
        raise ValueError("expected a positive, finite offered rate")
    for field, low, high in (
        ("warmup_seconds", 0, 540), ("measure_seconds", 1, 540), ("drain_seconds", 1, 540),
        ("max_in_flight", 1, 1024), ("history_page_limit", 1, 100),
        ("fetch_retry_millis", 1, 1000), ("fetch_timeout_millis", 1, 10000),
    ):
        val = workload[field]
        if type(val) is not int or not low <= val <= high:
            raise ValueError(f"invalid workload {field}")
    duration = sum(workload[key] for key in ("warmup_seconds", "measure_seconds", "drain_seconds"))
    # Credentials are minted with a 10m lifetime and must still cover the
    # trial plus its 120s recovery margin when the load starts. Capping the
    # trial at 450s leaves a further 30s for minting and clock skew, so this
    # check can never contradict check_load_lifetime.
    if duration > 450:
        raise ValueError("trial must fit within 450 seconds of a 10m credential")
    if workload["fetch_timeout_millis"] < workload["fetch_retry_millis"]:
        raise ValueError("fetch timeout precedes retry")
    if plan.get("analysis") is not None:
        analysis = plan["analysis"]
        if not isinstance(analysis, dict):
            raise ValueError("analysis must be an object")
        if analysis.get("percentile_method") != "nearest-rank":
            raise ValueError("analysis percentile method must be nearest-rank")
        count = analysis.get("p99_min_completions")
        if type(count) is not int or count < 1:
            raise ValueError("analysis.p99_min_completions must be a positive integer")
    if kind == "accepted_candidate":
        orders = plan.get("trials", [])
        keys = [(item["cell"], item["rep"]) for item in orders]
        repetitions = {rep for _, rep in keys}
        if not repetitions or sorted(keys) != sorted((cell, rep) for cell in ("C", "D") for rep in repetitions):
            raise ValueError("approved plan must specify paired repetitions for both cells")
        for rep in repetitions:
            seeds = {item["seed"] for item in orders if item["rep"] == rep}
            if len(seeds) != 1:
                raise ValueError("paired cell repetitions must share a seed")
        if len({item["seed"] for item in orders}) != len(repetitions):
            raise ValueError("paired repetitions require distinct seeds")
        for key in ("qualification_sha256", "resources", "validity", "git_sha", "f3load_sha256", "api_base", "edge_ws_url"):
            if not plan.get(key):
                raise ValueError(f"missing approved plan {key}")
    return plan


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True, timeout=10).strip()


def check_load_lifetime(rooms, workload):
    # These are controller-issued credentials. Decode only to check remaining
    # lifetime. Signature and claims validation still occur at the service.
    needed = sum(workload[k] for k in ("warmup_seconds", "measure_seconds", "drain_seconds")) + 120
    now = int(time.time())
    for room in rooms:
        for member in [room["sender"], *room["readers"]]:
            payload = member["token"].split(".")[1]
            expiry = json.loads(base64.urlsafe_b64decode(payload + "==="))["exp"]
            if expiry - now < needed:
                raise ValueError("load credentials lack the required trial and recovery margin")


def ordered_batch(operation, entries):
    """Cancel queued work on failure and keep results in manifest reader order."""
    pool = ThreadPoolExecutor(max_workers=8)
    try:
        indices = {pool.submit(operation, entry): i for i, entry in enumerate(entries)}
        results = [None] * len(indices)
        for future in as_completed(indices):
            results[indices[future]] = future.result()
        return results
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def prepare(args):
    plan = validate_plan(read(args.plan))
    kind = plan["run_kind"]
    client_urls(args.api, args.websocket, kind)
    if args.cell == "D" and plan["readers"] < 8:
        raise ValueError("Cell D requires at least one reader in each of eight rooms")
    if not RUN_ID.fullmatch(args.run_id) or args.rep < 0:
        raise ValueError("invalid run ID or repetition")
    if kind != "functional" and git("status", "--porcelain"):
        raise ValueError("pilot and accepted-candidate preparation require a clean source tree")
    sha = git("rev-parse", "HEAD")
    plan_sha = digest(args.plan)
    if kind == "accepted_candidate":
        if plan_sha != args.approved_plan_sha256 or plan["git_sha"] != sha:
            raise ValueError("approved plan hash and source SHA must match")
        if plan["api_base"] != args.api.rstrip("/") or plan["edge_ws_url"] != args.websocket:
            raise ValueError("trial endpoints must match the approved plan")
        if {"cell": args.cell, "rep": args.rep, "seed": args.seed} not in plan["trials"]:
            raise ValueError("repetition was not scheduled in the approved plan")
    elif args.approved_plan_sha256:
        raise ValueError("approval hash is only for accepted-candidate trials")
    config = private_path(args.private_config, args.run_dir)
    if config.exists() or not config.parent.is_dir():
        raise ValueError("expected a new config file in an existing private directory")
    args.run_dir.mkdir(mode=0o700)
    (args.run_dir / "raw").mkdir()
    (args.run_dir / "run").mkdir()
    (args.run_dir / "logs").mkdir()
    (args.run_dir / "plan.json").write_bytes(args.plan.read_bytes())
    started = datetime.now(timezone.utc).isoformat()
    manifest = {
        "schema_version": 2,
        "architecture": "A2",
        "run_id": args.run_id,
        "run_kind": kind,
        "cell": args.cell,
        "rep": args.rep,
        "seed": args.seed,
        "git_sha": sha,
        "created_utc": started,
        "workload": plan["workload"],
        "plan_sha256": plan_sha,
        "resources": plan.get("resources", {}),
        "validity": plan.get("validity", {}),
        "analysis": plan.get("analysis") or {
            "p99_min_completions": DEFAULT_P99_MIN_COMPLETIONS,
            "percentile_method": "nearest-rank",
        },
        "rooms": [],
    }
    if kind == "accepted_candidate":
        manifest["approved_plan_sha256"] = args.approved_plan_sha256
    rooms = []
    try:
        suffix = hashlib.sha256(args.run_id.encode()).hexdigest()[:12]
        sender_subject = f"f32-sender-{suffix}"

        def issue(principal, subject, scopes):
            return subprocess.check_output(
                [str(args.devissuer), "token", "-app", args.app, "-issuer", args.issuer, "-ttl", "10m",
                 str(args.issuer_dir), principal, subject, scopes],
                stderr=subprocess.DEVNULL, text=True, timeout=15,
            ).strip()

        manifest["sender_id"] = f"human:{sender_subject}"
        operator_token = issue("service", f"f32-prep-{suffix}", "provision invites:write")
        operator = Client(args.api, lambda: operator_token)
        count = 1 if args.cell == "C" else 8
        for index in range(count):
            room_id = operator.provision(
                "group", [{"kind": "human", "sub": sender_subject, "role": "manager"}],
                client_key=f"{args.run_id}-room-{index}",
            )
            rooms.append({"room_id": room_id, "readers": []})
            manifest["rooms"].append({"room_id": room_id, "readers": []})

        def admit(index):
            subject = f"f32-reader-{suffix}-{index + 1:03d}"
            room_index = index % count
            room_id = rooms[room_index]["room_id"]
            inviter = Client(args.api, lambda: operator_token)
            invite = inviter.create_invitation(room_id, kind="human", sub=subject)
            join_token = issue("human", subject, "join")
            accepted = Client(args.api, lambda: join_token).accept_invitation(invite["id"])
            if accepted["conversation_id"] != room_id or accepted["status"] != "accepted":
                raise ValueError("invitation did not admit to the expected lab room")
            return room_index, subject

        pending_readers = ordered_batch(admit, range(plan["readers"]))
        for room_index, subject in pending_readers:
            manifest["rooms"][room_index]["readers"].append(f"human:{subject}")

        history_token = issue("human", sender_subject, "history")
        sender_client = Client(args.api, lambda: history_token)
        outsider_token = issue("human", f"f32-outsider-{suffix}", "history")
        outsider = Client(args.api, lambda: outsider_token)
        for room in rooms:
            if sender_client.history(room["room_id"]):
                raise ValueError("expected empty initial room history")
            try:
                outsider.history(room["room_id"])
            except MessagingError as exc:
                if exc.status != 404:
                    raise
            else:
                raise ValueError("outsider could read room history")
        manifest["initial_history_per_room"] = 0
        sender = {"id": manifest["sender_id"], "token": issue("human", sender_subject, "send history")}
        for room in rooms:
            room["sender"] = sender

        def load_reader(entry):
            room_index, subject = entry
            return room_index, {"id": f"human:{subject}", "token": issue("human", subject, "history")}

        for room_index, reader in ordered_batch(load_reader, pending_readers):
            rooms[room_index]["readers"].append(reader)
        check_load_lifetime(rooms, plan["workload"])
        write_once(config, {
            "schema_version": 1, "run_id": args.run_id, "rep": args.rep, "seed": args.seed,
            "api_base": args.api.rstrip("/"), "edge_ws_url": args.websocket, "rooms": rooms,
            "workload": plan["workload"],
        })
        write_once(args.run_dir / "run" / "prepare.json", {"status": "prepared"})
    except (KeyError, OSError, http.client.HTTPException, ValueError, MessagingError, subprocess.SubprocessError) as exc:
        write_once(args.run_dir / "run" / "prepare.json",
                   {"status": "failed", "category": type(exc).__name__})
        raise
    finally:
        write_once(args.run_dir / "manifest.json", manifest)


def audit_history(config, output):
    with output.open("x", encoding="utf-8") as raw:
        for room in config["rooms"]:
            room_id = room["room_id"]
            sender = Client(config["api_base"], lambda: room["sender"]["token"])
            after = 0
            while True:
                page = sender.history(room_id, after=after, limit=100)
                if not page:
                    break
                for message in page:
                    if message["seq"] != after + 1:
                        raise ValueError("canonical history contains a sequence gap")
                    after = message["seq"]
                    body = message["text"].encode("utf-8")
                    row = {
                        "room_id": room_id, "seq": after, "message_id": message["id"],
                        "sender": message["sender"], "body_bytes": len(body),
                        "body_sha256": hashlib.sha256(body).hexdigest(),
                    }
                    raw.write(json.dumps(row, separators=(",", ":")) + "\n")


def run(args):
    evidence = args.run_dir
    manifest = read(evidence / "manifest.json")
    plan = validate_plan(read(evidence / "plan.json"))
    if read(evidence / "run" / "prepare.json").get("status") != "prepared":
        raise ValueError("trial preparation did not complete")
    if manifest["plan_sha256"] != digest(evidence / "plan.json"):
        raise ValueError("trial plan hash mismatch")
    config_path = private_path(args.private_config, evidence)
    info = config_path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.getuid():
        raise ValueError("config must be an owner-readable private regular file")
    config = read(config_path)
    if any(config[field] != manifest[field] for field in ("run_id", "rep", "seed", "workload")):
        raise ValueError("trial config and manifest do not match")
    roster = [{"room_id": room["room_id"], "readers": [r["id"] for r in room["readers"]]}
              for room in config["rooms"]]
    if roster != manifest["rooms"] or sum(len(r["readers"]) for r in roster) != plan["readers"]:
        raise ValueError("trial roster does not match the manifest")
    client_urls(config["api_base"], config["edge_ws_url"], plan["run_kind"])
    binary = args.f3load.resolve()
    binary_sha = digest(binary)
    if plan["run_kind"] == "accepted_candidate" and (
        manifest["approved_plan_sha256"] != manifest["plan_sha256"]
        or plan["f3load_sha256"] != binary_sha
        or plan["api_base"] != config["api_base"]
        or plan["edge_ws_url"] != config["edge_ws_url"]
    ):
        raise ValueError("approved plan or load generator SHA mismatch")
    if (evidence / "checksums.sha256").exists() or (evidence / "raw" / "canonical.jsonl").exists():
        raise ValueError("trial output already exists")
    write_once(evidence / "run" / "launch.json", {
        "f3load_sha256": binary_sha,
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "command": "f3load trial --config <private> --out <run-dir>",
    })
    status = {"trial_exit": None, "audit": "pending"}
    try:
        with (evidence / "logs" / "f3load.log").open("xb") as log:
            process = subprocess.run(
                [str(binary), "trial", "--config", str(config_path), "--out", str(evidence)],
                stdout=log, stderr=subprocess.STDOUT,
                timeout=manifest["workload"]["warmup_seconds"] +
                        manifest["workload"]["measure_seconds"] +
                        manifest["workload"]["drain_seconds"] + 90,
            )
            status["trial_exit"] = process.returncode
    except (OSError, subprocess.SubprocessError) as exc:
        status["trial_error"] = type(exc).__name__
    try:
        audit_history(config, evidence / "raw" / "canonical.jsonl")
        status["audit"] = "complete"
    except (KeyError, ValueError, OSError, http.client.HTTPException, MessagingError) as exc:
        status["audit"] = type(exc).__name__
    finally:
        write_once(evidence / "run" / "exit_status.json", status)
    return 0 if status["trial_exit"] == 0 and status["audit"] == "complete" else 1


def seal(directory):
    if not RUN_ID.fullmatch(directory.name) or not (directory / "manifest.json").is_file():
        raise ValueError("expected a single named F3.2 evidence directory")
    checksum = directory / "checksums.sha256"
    if checksum.exists():
        raise ValueError("evidence already sealed")
    lines = []
    for path in sorted(directory.rglob("*")):
        if path.is_symlink() or path.name in {"run.json", "signing.key"} or path.suffix in {".env", ".pem", ".key"}:
            raise ValueError("unsafe entry inside evidence directory")
        if path.is_file():
            relative = path.relative_to(directory).as_posix()
            if "\n" in relative or "\r" in relative or "\\" in relative:
                raise ValueError("unsafe evidence filename")
            lines.append(f"{digest(path)}  {relative}\n")
    with checksum.open("x", encoding="utf-8") as out:
        out.writelines(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prep = commands.add_parser("prepare")
    prep.add_argument("--plan", type=Path, required=True)
    prep.add_argument("--run-id", required=True)
    prep.add_argument("--cell", choices=("C", "D"), required=True)
    prep.add_argument("--rep", type=int, required=True)
    prep.add_argument("--seed", type=int, required=True)
    prep.add_argument("--api", required=True)
    prep.add_argument("--websocket", required=True)
    prep.add_argument("--issuer-dir", type=Path, required=True)
    prep.add_argument("--devissuer", type=Path, required=True)
    prep.add_argument("--issuer", default="local-dev")
    prep.add_argument("--app", default="demo")
    prep.add_argument("--approved-plan-sha256")
    execute = commands.add_parser("run")
    execute.add_argument("--f3load", type=Path, required=True)
    for command in (prep, execute):
        command.add_argument("--private-config", type=Path, required=True)
    for command in (prep, execute, commands.add_parser("seal")):
        command.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    args.run_dir = args.run_dir.resolve()
    try:
        if args.command == "prepare":
            prepare(args)
        elif args.command == "run":
            return run(args)
        else:
            seal(args.run_dir)
    except MessagingError as exc:
        parser.exit(1, f"Lab HTTP {exc.status}\n")
    except (OSError, http.client.HTTPException, subprocess.SubprocessError) as exc:
        parser.exit(1, f"Lab action failed ({type(exc).__name__})\n")
    except ValueError as exc:
        message = str(exc) if type(exc) is ValueError else type(exc).__name__
        parser.exit(1, f"Invalid lab inputs or response: {message}\n")
    except (KeyError, TypeError) as exc:
        parser.exit(1, f"Invalid lab input or response structure ({type(exc).__name__})\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
