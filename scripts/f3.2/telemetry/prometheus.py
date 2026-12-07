"""Bounded parser and loopback-only scraper for local operational metrics.

The F3.1 collector parsed only metric names and values.  F3.2 also needs a small
allowlist of labels, so this module keeps the same line-oriented format but
handles quoted label values and the ``# TYPE`` metadata.  Label keys outside
the shared allowlist are dropped, never emitted.
"""

from __future__ import annotations

import http.client
import ipaddress
import math
import ssl
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit

from schema import LABEL_ALLOWLIST, metric, sanitize_labels


class OpsError(Exception):
    def __init__(self, category: str, detail: str | None = None) -> None:
        super().__init__(category)
        self.category = category
        self.detail = detail


@dataclass(frozen=True)
class OpsTarget:
    alias: str
    scheme: str
    host: str
    port: int
    path: str

    def public(self) -> dict[str, Any]:
        # Host/IP and path are deliberately absent from the public description.
        return {"alias": self.alias, "scheme": self.scheme}


def validate_ops_url(alias: str, raw: str) -> OpsTarget:
    from schema import validate_alias

    validate_alias(alias, "ops alias")
    try:
        parsed = urlsplit(raw)
    except ValueError as exc:
        raise OpsError("ops_url_invalid") from exc
    if parsed.scheme not in ("http", "https"):
        raise OpsError("ops_url_scheme")
    if parsed.username is not None or parsed.password is not None:
        raise OpsError("ops_url_userinfo")
    if parsed.query or parsed.fragment:
        raise OpsError("ops_url_query")
    host = parsed.hostname
    if not host:
        raise OpsError("ops_url_host")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        if host.lower() != "localhost":
            raise OpsError("ops_url_not_loopback") from None
    else:
        if not address.is_loopback:
            raise OpsError("ops_url_not_loopback")
    try:
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
    except ValueError as exc:
        raise OpsError("ops_url_port") from exc
    path = parsed.path or "/metrics"
    if not path.startswith("/"):
        raise OpsError("ops_url_path")
    return OpsTarget(alias=alias, scheme=parsed.scheme, host=host, port=port, path=path)


def _find_closing_brace(text: str, start: int) -> int:
    quoted = False
    escaped = False
    for index in range(start + 1, len(text)):
        char = text[index]
        if escaped:
            escaped = False
            continue
        if char == "\\" and quoted:
            escaped = True
            continue
        if char == '"':
            quoted = not quoted
            continue
        if char == "}" and not quoted:
            return index
    return -1


def parse_labels(text: str) -> dict[str, str]:
    labels: dict[str, str] = {}
    part = ""
    quoted = False
    escaped = False
    parts: list[str] = []
    for char in text:
        if escaped:
            part += char
            escaped = False
            continue
        if char == "\\" and quoted:
            part += char
            escaped = True
            continue
        if char == '"':
            quoted = not quoted
            part += char
            continue
        if char == "," and not quoted:
            if part.strip():
                parts.append(part.strip())
            part = ""
            continue
        part += char
    if part.strip():
        parts.append(part.strip())
    if quoted or escaped:
        raise ValueError("unterminated label value")
    for item in parts:
        if "=" not in item:
            raise ValueError("label without equals")
        key, raw = item.split("=", 1)
        key = key.strip()
        raw = raw.strip()
        if not key or not raw.startswith('"') or not raw.endswith('"') or len(raw) < 2:
            raise ValueError("invalid label")
        value = raw[1:-1]
        value = (
            value.replace("\\\\", "\\")
            .replace('\\"', '"')
            .replace("\\n", "\n")
        )
        if key in labels:
            raise ValueError("duplicate label")
        labels[key] = value
    return labels


def parse_line(line: str) -> tuple[str, dict[str, str], float] | None:
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        return None
    brace = stripped.find("{")
    space = stripped.find(" ")
    if brace != -1 and (space == -1 or brace < space):
        name = stripped[:brace].strip()
        end = _find_closing_brace(stripped, brace)
        if end == -1:
            raise ValueError("unterminated labels")
        labels = parse_labels(stripped[brace + 1 : end])
        rest = stripped[end + 1 :].strip()
    else:
        if space == -1:
            raise ValueError("missing value")
        name = stripped[:space]
        labels = {}
        rest = stripped[space + 1 :].strip()
    if not name:
        raise ValueError("missing name")
    parts = rest.split()
    if not parts:
        raise ValueError("missing value")
    value = float(parts[0])
    return name, labels, value


def parse_prometheus(
    text: str, max_samples: int = 10000
) -> tuple[list[tuple[str, dict[str, str], float]], dict[str, Any]]:
    samples: list[tuple[str, dict[str, str], float]] = []
    stats = {"unparsed": 0, "nonfinite": 0, "truncated": False, "lines": 0}
    types: dict[str, str] = {}
    for line in text.splitlines():
        stats["lines"] += 1
        stripped = line.strip()
        if stripped.startswith("# TYPE "):
            parts = stripped.split()
            if len(parts) >= 4:
                types[parts[2]] = parts[3]
            continue
        if not stripped or stripped.startswith("#"):
            continue
        if len(samples) >= max_samples:
            stats["truncated"] = True
            break
        try:
            parsed = parse_line(stripped)
        except ValueError:
            stats["unparsed"] += 1
            continue
        if parsed is None:
            continue
        name, labels, value = parsed
        if not math.isfinite(value):
            stats["nonfinite"] += 1
            continue
        samples.append((name, labels, value))
    stats["types"] = types
    return samples, stats


def _metric_kind(name: str, type_map: dict[str, str]) -> str:
    """Resolve Prometheus sample kind, including histogram/summary derivatives.

    A histogram or summary family declares ``# TYPE <base> histogram`` while
    its samples are ``<base>_bucket``, ``<base>_sum`` and ``<base>_count``.
    Looking the sample name up directly in ``type_map`` would therefore
    misclassify the last two as gauges, so strip the suffix and consult the
    declared family type.
    """

    declared = type_map.get(name)
    if declared == "counter":
        return "counter"
    if declared is not None:
        return "gauge"
    if name.endswith("_total") or name.endswith("_bucket"):
        return "counter"
    for suffix in ("_count", "_sum"):
        if name.endswith(suffix):
            family = type_map.get(name[: -len(suffix)])
            if family in ("histogram", "summary", "counter"):
                return "counter"
    return "gauge"


def convert_samples(
    source: str,
    samples: Iterable[tuple[str, dict[str, str], float]],
    *,
    prefixes: Iterable[str],
    label_allowlist: Iterable[str] = LABEL_ALLOWLIST,
    types: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    allowed_prefixes = tuple(prefixes)
    type_map = types or {}
    metrics: list[dict[str, Any]] = []
    stats = {"dropped_labels": 0, "dropped_metrics": 0, "label_values": 0}
    for name, labels, value in samples:
        if allowed_prefixes and not any(name.startswith(prefix) for prefix in allowed_prefixes):
            stats["dropped_metrics"] += 1
            continue
        clean, dropped = sanitize_labels(labels, allowlist=label_allowlist)
        stats["dropped_labels"] += dropped
        stats["label_values"] += len(clean)
        metrics.append(
            metric(source, name, value, kind=_metric_kind(name, type_map), labels=clean)
        )
    return metrics, stats


def fetch_ops(
    target: OpsTarget,
    *,
    timeout: float = 1.0,
    max_bytes: int = 1_048_576,
    ca_file: Path | None = None,
) -> tuple[str, dict[str, Any]]:
    if timeout <= 0 or timeout > 10:
        raise ValueError("ops timeout must be in (0, 10]")
    if max_bytes < 1024 or max_bytes > 8 * 1024 * 1024:
        raise ValueError("ops max bytes is out of bounds")
    if target.scheme == "https":
        context = ssl.create_default_context(cafile=str(ca_file) if ca_file else None)
        connection: http.client.HTTPConnection = http.client.HTTPSConnection(
            target.host, target.port, timeout=timeout, context=context
        )
    else:
        connection = http.client.HTTPConnection(target.host, target.port, timeout=timeout)
    try:
        connection.request(
            "GET",
            target.path,
            headers={
                "Accept": "text/plain",
                "User-Agent": "f3.2-telemetry/1",
                "Connection": "close",
            },
        )
        response = connection.getresponse()
        if response.status != 200:
            raise OpsError("ops_http_status", f"http_{response.status}")
        body = response.read(max_bytes + 1)
        truncated = len(body) > max_bytes
        body = body[:max_bytes]
        text = body.decode("utf-8", "replace")
        return text, {"status": response.status, "truncated": truncated}
    except OpsError:
        raise
    except (OSError, http.client.HTTPException, ssl.SSLError) as exc:
        category = "ops_tls" if isinstance(exc, ssl.SSLError) else "ops_transport"
        raise OpsError(category) from None
    finally:
        connection.close()
