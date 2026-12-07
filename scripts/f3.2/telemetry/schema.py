"""Versioned records, clock brackets, label policy and safe file handling.

Every F3.2 telemetry record carries an explicit role/host clock-domain id and a
paired wall/monotonic bracket.  Durations are always derived from the monotonic
half of that bracket; wall time is an anchor for cross-host matching only and is
never subtracted from another clock domain.

The label policy is an allowlist.  Unknown keys are dropped at the edge (for
Prometheus text) and rejected for trusted local sources, so a service cannot
silently add high-cardinality or identifying labels to public evidence.
"""

from __future__ import annotations

import json
import os
import re
import stat
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

SCHEMA = "f3.2-telemetry/1"
RECORD_TYPES = frozenset(
    {
        "sample_start",
        "sample",
        "sample_stop",
        "sample_error",
        "probe_start",
        "probe",
        "probe_stop",
    }
)

CLOCK_DOMAIN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,119}$")
SAFE_ALIAS = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
SAFE_SOURCE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
METRIC_NAME = re.compile(r"^[A-Za-z_:][A-Za-z0-9_:]{0,127}$")
LABEL_KEY = re.compile(r"^[a-z_][a-z0-9_]{0,31}$")
SAFE_DETAIL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/+-]{0,63}$")
SAFE_CATEGORY = re.compile(r"^[a-z][a-z0-9_]{0,47}$")
PRINTABLE_VALUE = re.compile(r"^[ -~]{0,96}$")

LABEL_ALLOWLIST = frozenset(
    {
        "backend_type",
        "code",
        "container",
        "context",
        "database",
        "device",
        "iface",
        "kind",
        "le",
        "method",
        "mountpoint",
        "object",
        "quantile",
        "role",
        "room_alias",
        "route",
        "scope",
        "service",
        "state",
        "status",
        "stmt_alias",
        "unit",
        "wait_event",
        "wait_event_type",
    }
)

# A local role host should never need a label value longer than this.  Long
# values are more likely to be a leaked identifier than a useful dimension.
LABEL_VALUE_MAX = 96


def validate_clock_domain(value: str) -> str:
    if not isinstance(value, str) or not CLOCK_DOMAIN.fullmatch(value):
        raise ValueError("clock domain must match ^[A-Za-z0-9][A-Za-z0-9._:/-]{0,119}$")
    return value


def validate_alias(value: str, what: str = "alias") -> str:
    if not isinstance(value, str) or not SAFE_ALIAS.fullmatch(value):
        raise ValueError(f"{what} must match ^[A-Za-z0-9][A-Za-z0-9._-]{{0,63}}$")
    return value


def validate_source(value: str) -> str:
    if not isinstance(value, str) or not SAFE_SOURCE.fullmatch(value):
        raise ValueError("source must be a short safe token")
    return value


@dataclass
class Bracket:
    """A paired wall/monotonic interval in one explicit clock domain."""

    clock_domain: str
    t_mono_start_ns: int
    t_wall_start_ns: int
    t_mono_end_ns: int | None = None
    t_wall_end_ns: int | None = None

    @classmethod
    def open(cls, clock_domain: str) -> "Bracket":
        validate_clock_domain(clock_domain)
        return cls(
            clock_domain=clock_domain,
            t_mono_start_ns=time.monotonic_ns(),
            t_wall_start_ns=time.time_ns(),
        )

    def close(self) -> "Bracket":
        if self.t_mono_end_ns is None:
            self.t_mono_end_ns = time.monotonic_ns()
            self.t_wall_end_ns = time.time_ns()
        return self

    @property
    def cost_ns(self) -> int:
        if self.t_mono_end_ns is None:
            return 0
        return max(0, self.t_mono_end_ns - self.t_mono_start_ns)

    def fields(self) -> dict[str, Any]:
        if self.t_mono_end_ns is None or self.t_wall_end_ns is None:
            raise ValueError("clock bracket is not closed")
        return {
            "clock_domain": self.clock_domain,
            "t_mono_start_ns": self.t_mono_start_ns,
            "t_mono_end_ns": self.t_mono_end_ns,
            "t_wall_start_ns": self.t_wall_start_ns,
            "t_wall_end_ns": self.t_wall_end_ns,
            "wall_mono_offset_start_ns": self.t_wall_start_ns - self.t_mono_start_ns,
            "wall_mono_offset_end_ns": self.t_wall_end_ns - self.t_mono_end_ns,
            "wall_span_ns": self.t_wall_end_ns - self.t_wall_start_ns,
            "sampling_cost_ns": self.cost_ns,
        }


def sanitize_labels(
    labels: Mapping[str, Any] | None,
    *,
    allowlist: Iterable[str] = LABEL_ALLOWLIST,
    reject_unknown: bool = False,
) -> tuple[dict[str, str], int]:
    """Return allowlisted printable labels and the number dropped."""

    if not labels:
        return {}, 0
    allowed = frozenset(allowlist)
    clean: dict[str, str] = {}
    dropped = 0
    for raw_key, raw_value in labels.items():
        key = str(raw_key)
        if key not in allowed or not LABEL_KEY.fullmatch(key):
            dropped += 1
            continue
        value = str(raw_value)
        if not PRINTABLE_VALUE.fullmatch(value):
            dropped += 1
            continue
        clean[key] = value
    if reject_unknown and dropped:
        raise ValueError("label outside the allowlist")
    return clean, dropped


def metric(
    source: str,
    name: str,
    value: int | float,
    *,
    kind: str = "gauge",
    labels: Mapping[str, Any] | None = None,
    unit: str | None = None,
) -> dict[str, Any]:
    """Build one validated metric entry for a sample record."""

    validate_source(source)
    if not isinstance(name, str) or not METRIC_NAME.fullmatch(name):
        raise ValueError("invalid metric name")
    if kind not in ("counter", "gauge"):
        raise ValueError("metric kind must be counter or gauge")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("metric value must be numeric")
    if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
        raise ValueError("metric value must be finite")
    clean_labels, dropped = sanitize_labels(labels)
    if dropped:
        raise ValueError("metric labels must be allowlisted")
    entry: dict[str, Any] = {
        "source": source,
        "name": name,
        "value": value,
        "kind": kind,
    }
    if clean_labels:
        entry["labels"] = clean_labels
    if unit:
        if not SAFE_DETAIL.fullmatch(unit):
            raise ValueError("invalid metric unit")
        entry["unit"] = unit
    return entry


def error(
    source: str,
    category: str,
    *,
    detail: str | None = None,
    errno_name: str | None = None,
) -> dict[str, Any]:
    """Build a sanitized collection error.  Never pass exception text here."""

    validate_source(source)
    if not isinstance(category, str) or not SAFE_CATEGORY.fullmatch(category):
        raise ValueError("invalid error category")
    entry: dict[str, Any] = {"source": source, "category": category}
    if detail is not None:
        if not isinstance(detail, str) or not SAFE_DETAIL.fullmatch(detail):
            raise ValueError("invalid error detail")
        entry["detail"] = detail
    if errno_name is not None:
        if not isinstance(errno_name, str) or not SAFE_DETAIL.fullmatch(errno_name):
            raise ValueError("invalid errno name")
        entry["errno"] = errno_name
    return entry


def errno_name(exc: BaseException) -> str | None:
    number = getattr(exc, "errno", None)
    if not isinstance(number, int):
        return None
    import errno as errno_module

    name = errno_module.errorcode.get(number)
    return name if name else None


class JsonlWriter:
    """Append-only JSONL writer with a stable envelope and mode 0600."""

    def __init__(self, path: Path, *, append: bool = False) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if not append:
            flags |= os.O_EXCL
        try:
            fd = os.open(self.path, flags | os.O_NOFOLLOW, 0o600)
        except FileExistsError as exc:
            raise ValueError("output already exists; pass --append to extend it") from exc
        os.fchmod(fd, 0o600)
        self._file = os.fdopen(fd, "a", encoding="utf-8")
        self.records = 0
        self.bytes_written = 0

    def write(self, record: Mapping[str, Any]) -> None:
        if record.get("schema") != SCHEMA:
            raise ValueError("record has the wrong schema")
        if record.get("type") not in RECORD_TYPES:
            raise ValueError("record has an unknown type")
        role = record.get("role")
        if not isinstance(role, str) or not SAFE_SOURCE.fullmatch(role):
            raise ValueError("record role is invalid")
        validate_clock_domain(str(record.get("clock_domain", "")))
        if "t_mono_start_ns" in record:
            required = (
                "t_mono_end_ns",
                "t_wall_start_ns",
                "t_wall_end_ns",
            )
            if any(key not in record for key in required):
                raise ValueError("record has an incomplete clock bracket")
        line = json.dumps(record, separators=(",", ":"), sort_keys=True, allow_nan=False)
        self._file.write(line + "\n")
        self._file.flush()
        self.records += 1
        self.bytes_written += len(line) + 1

    def close(self) -> None:
        if not self._file.closed:
            self._file.flush()
            self._file.close()

    def __enter__(self) -> "JsonlWriter":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


def write_json_atomic(path: Path, value: Any) -> None:
    """Write one JSON document atomically, mode 0600, without following links."""

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = target.parent / f".{target.name}.{os.getpid()}.tmp"
    data = json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n"
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, target)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def load_private_env(path: Path) -> tuple[dict[str, str], str | None]:
    """Read a dotenv-style credential file without logging its path or values.

    The file must be a regular, owner-owned file with no group/world access.
    The returned error is a category only so it is safe to place in evidence.
    """

    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return {}, "credential_file_missing"
    except OSError:
        return {}, "credential_file_unreadable"
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return {}, "credential_file_not_regular"
        if info.st_uid != os.geteuid():
            return {}, "credential_file_not_owned"
        if info.st_mode & 0o077:
            return {}, "credential_file_permissions"
        if info.st_size > 64 * 1024:
            return {}, "credential_file_too_large"
        source = os.fdopen(fd, "r", encoding="utf-8", errors="replace")
        fd = -1
        with source:
            text = source.read()
    except OSError:
        return {}, "credential_file_unreadable"
    finally:
        if fd >= 0:
            os.close(fd)
    values: dict[str, str] = {}
    for line in text.splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            key = key.strip()
            if key:
                values[key] = value.strip()
    return values, None
