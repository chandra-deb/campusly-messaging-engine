#!/usr/bin/env python3
"""Audit the F6 final-report submission.

The audit is deliberately independent of the builder: it reads the Markdown,
the DOCX package, the exported PDF, the figure files and verified_facts.json,
then reports every required check.  Exit status is 0 only when every check
passes.  The script uses only the Python standard library plus the external
``pdftotext``/``pdfinfo`` programs shipped with poppler-utils.
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import math
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import zipfile
import zlib
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree as ET

try:
    import numpy as _np  # optional acceleration; pure-stdlib fallback below
except ImportError:
    _np = None

_CAIRO = None
try:
    _c = ctypes.CDLL("libcairo.so.2")
    _c.cairo_image_surface_create_from_png.argtypes = [ctypes.c_char_p]
    _c.cairo_image_surface_create_from_png.restype = ctypes.c_void_p
    _c.cairo_image_surface_get_width.argtypes = [ctypes.c_void_p]
    _c.cairo_image_surface_get_height.argtypes = [ctypes.c_void_p]
    _c.cairo_image_surface_get_stride.argtypes = [ctypes.c_void_p]
    _c.cairo_image_surface_get_data.argtypes = [ctypes.c_void_p]
    _c.cairo_image_surface_get_data.restype = ctypes.c_void_p
    _c.cairo_surface_status.argtypes = [ctypes.c_void_p]
    _c.cairo_surface_destroy.argtypes = [ctypes.c_void_p]
    _CAIRO = _c
except OSError:
    _CAIRO = None

W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
R_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"
CT_NS = "http://schemas.openxmlformats.org/package/2006/content-types"
A_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
WP_NS = "http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"

REPO_ROOT = Path(__file__).resolve().parents[2]
SUBMISSION = REPO_ROOT / "docs" / "reports" / "submission"

DEFAULT_REPORT = SUBMISSION / "report.md"
DEFAULT_FIGURES = SUBMISSION / "figures"
DEFAULT_DOCX = SUBMISSION / "BARMON_CHANDRA_DEB+202353080101.docx"
DEFAULT_PDF = SUBMISSION / "BARMON_CHANDRA_DEB+202353080101.pdf"
DEFAULT_FACTS = SUBMISSION / "verified_facts.json"

EXPECTED_FIGURES = 11
EXPECTED_LISTINGS = 2
EMU_PER_CM = 360000
MAX_FIGURE_WIDTH_EMU = int(15.5 * EMU_PER_CM)
MAX_FIGURE_HEIGHT_EMU = int(19.0 * EMU_PER_CM)
EXPECTED_TITLE_FALLBACK = (
    "Decoupling Durable Authority from Live Delivery: Design and Evaluation "
    "of a Distributed Messaging Engine"
)

FORBIDDEN_PATTERNS = [
    ("milestone identifier", re.compile(r"\bF\s*[0-8](?:\.[12])?\b")),
    ("lower-case milestone", re.compile(r"\bf\s*3\.[12]\b", re.IGNORECASE)),
    ("gate label", re.compile(r"\bGate\s*[0-9]\b", re.IGNORECASE)),
]

ARCH_SVG_PATTERNS = [
    "fig01_*.svg",
    "fig02_*.svg",
    "fig07_*.svg",
    "fig08_*.svg",
    "fig09_*.svg",
    "fig10_*.svg",
    "fig11_*.svg",
]
CONSOLE_INDICES = (3, 4, 5, 6)
ALLOWED_CONSOLE_SVG_TAGS = {"svg", "rect", "line", "text", "tspan", "g", "title", "desc"}
ALLOWED_CONSOLE_PATH_TOKENS = re.compile(
    r"docs/experiments/f3\.[12]|scripts/f3\.2|cmd/f3load|internal/f3|"
    r"campusly\.dev/messaging/f32proxy|msg-f0-[0-9a-f]+|f3\.2-cluster-[A-Za-z0-9-]+|f32-pgdata"
)
TRAFFIC_LIGHT_COLORS = (
    "#ff5f56",
    "#ffbd2e",
    "#27c93f",
    "#ef4444",
    "#eab308",
    "#22c55e",
    "#ff0000",
    "#00ff00",
    "#ffff00",
    "#f00",
    "#0f0",
    "#ff0",
)
TRAFFIC_LIGHT_NAMED = {"red", "green", "yellow", "lime"}
FORBIDDEN_SVG_MARKS = ("Gradient", "drop-shadow", "filter=", 'rx="', "macOS")


# --------------------------------------------------------------------------
# Output helpers
# --------------------------------------------------------------------------


class Audit:
    def __init__(self) -> None:
        self.section = "General"
        self.results: list[tuple[str, str, bool, str]] = []
        self.failures = 0
        self.passes = 0

    def heading(self, name: str) -> None:
        self.section = name
        print(f"\n== {name} ==")

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        status = "PASS" if ok else "FAIL"
        suffix = f" — {detail}" if detail else ""
        print(f"[{status}] {name}{suffix}")
        self.results.append((self.section, name, bool(ok), detail))
        if ok:
            self.passes += 1
        else:
            self.failures += 1
        return bool(ok)

    def note(self, text: str) -> None:
        print(f"       {text}")

    def summary(self) -> int:
        total = self.passes + self.failures
        print(f"\nSummary: {self.passes}/{total} checks passed, {self.failures} failed")
        print("RESULT: PASS" if self.failures == 0 else "RESULT: FAIL")
        return 0 if self.failures == 0 else 1


# --------------------------------------------------------------------------
# Basic file/text extraction
# --------------------------------------------------------------------------


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def normalise_space(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def parse_front_matter(text: str) -> tuple[dict[str, str], str]:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if text.startswith("\ufeff"):
        text = text[1:]
    m = re.match(r"^---[ \t]*\n(.*?)\n---[ \t]*(?:\n|$)", text, re.S)
    if not m:
        return {}, text
    data: dict[str, str] = {}
    for raw in m.group(1).split("\n"):
        km = re.match(r"^([A-Za-z0-9_][A-Za-z0-9_ .-]*):[ \t]*(.*)$", raw)
        if not km:
            continue
        key = re.sub(r"[\s-]+", "_", km.group(1).strip().lower())
        value = km.group(2).strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        data[key] = value
    return data, text[m.end() :]


def strip_fenced_code_and_listings(text: str) -> str:
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    out: list[str] = []
    in_fence = False
    in_listing = False
    for line in lines:
        stripped = line.strip()
        if in_listing:
            if stripped == ":::":
                in_listing = False
            continue
        if stripped.startswith(":::listing"):
            in_listing = True
            continue
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        out.append(line)
    return "\n".join(out)


def strip_comments(text: str) -> str:
    return re.sub(r"<!--.*?-->", "", text, flags=re.S)


def local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def xml_part_text(data: bytes) -> str:
    """Extract visible text from a WordprocessingML part."""
    try:
        root = ET.fromstring(data)
    except ET.ParseError:
        return ""
    chunks: list[str] = []
    for el in root.iter():
        tag = local_name(el.tag)
        if tag == "t":
            chunks.append(el.text or "")
        elif tag == "tab":
            # Ignore tab-stop definitions (w:tabs/w:tab with val/pos).
            if not el.attrib:
                chunks.append("\t")
        elif tag in ("br", "cr"):
            chunks.append("\n")
        elif tag == "noBreakHyphen":
            chunks.append("-")
        elif tag == "p":
            chunks.append("\n")
        elif tag == "tc":
            chunks.append("\t")
    return "".join(chunks)


def docx_text(path: Path) -> str:
    with zipfile.ZipFile(path, "r") as zf:
        parts = [
            name
            for name in zf.namelist()
            if name == "word/document.xml"
            or re.fullmatch(r"word/header\d+\.xml", name)
            or re.fullmatch(r"word/footer\d+\.xml", name)
            or name in ("word/footnotes.xml", "word/endnotes.xml")
        ]
        return "\n".join(xml_part_text(zf.read(name)) for name in parts)


def docx_part_text(path: Path, part: str) -> str:
    with zipfile.ZipFile(path, "r") as zf:
        if part not in zf.namelist():
            return ""
        return xml_part_text(zf.read(part))


def pdf_text(path: Path) -> str:
    tool = shutil.which("pdftotext")
    if not tool:
        raise RuntimeError("pdftotext not found (install poppler-utils)")
    proc = subprocess.run(
        [tool, "-layout", "-enc", "UTF-8", str(path), "-"],
        capture_output=True,
        text=True,
        timeout=180,
    )
    if proc.returncode != 0:
        proc = subprocess.run(
            [tool, "-raw", "-enc", "UTF-8", str(path), "-"],
            capture_output=True,
            text=True,
            timeout=180,
        )
    if proc.returncode != 0:
        raise RuntimeError(
            "pdftotext failed: " + (proc.stderr.strip() or f"exit {proc.returncode}")
        )
    return proc.stdout


def pdf_pages(path: Path) -> int | None:
    tool = shutil.which("pdfinfo")
    if not tool:
        return None
    proc = subprocess.run([tool, str(path)], capture_output=True, text=True, timeout=60)
    if proc.returncode != 0:
        return None
    m = re.search(r"^Pages:\s+(\d+)", proc.stdout, re.M)
    return int(m.group(1)) if m else None


def pdf_page_text(path: Path, first: int, last: int) -> str:
    tool = shutil.which("pdftotext")
    if not tool:
        return ""
    proc = subprocess.run(
        [tool, "-layout", "-enc", "UTF-8", "-f", str(first), "-l", str(last), str(path), "-"],
        capture_output=True,
        text=True,
        timeout=120,
    )
    return proc.stdout if proc.returncode == 0 else ""


def svg_visible_text(path: Path) -> str:
    raw = read_text(path)
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        return re.sub(r"<[^>]+>", " ", raw)
    chunks: list[str] = []
    for el in root.iter():
        tag = local_name(el.tag)
        if tag in ("text", "tspan", "title", "desc"):
            value = "".join(el.itertext()).strip()
            if value:
                chunks.append(value)
        label = el.get("aria-label")
        if label:
            chunks.append(label)
    return "\n".join(chunks)


# --------------------------------------------------------------------------
# Numeric fact construction
# --------------------------------------------------------------------------


def numeric_aliases(value: float | int) -> set[str]:
    aliases: set[str] = set()

    def add(candidate: str) -> None:
        candidate = candidate.strip()
        if candidate:
            aliases.add(candidate)

    if isinstance(value, bool):
        return {str(value).lower()}
    if isinstance(value, int):
        add(str(value))
        if abs(value) >= 1000:
            add(f"{value:,}")
        add(f"{value:.1f}")
        add(f"{value:.2f}")
        return aliases

    number = float(value)
    add(f"{number:g}")
    if number.is_integer():
        integer = int(number)
        add(str(integer))
        if abs(integer) >= 1000:
            add(f"{integer:,}")
    max_decimals = 4 if abs(number) < 1 else 3
    for digits in range(1, max_decimals + 1):
        # Report prose may round half-up or half-down; include both plus the
        # binary-float rendering and a truncation of the same value.
        for delta in (-1e-9, 0.0, 1e-9):
            add(f"{number + delta:.{digits}f}")
        factor = 10**digits
        add(f"{math.trunc(number * factor) / factor:.{digits}f}")
    if abs(number) >= 1000 and number.is_integer():
        add(f"{int(number):,}")
    return aliases


def contains_alias(text: str, alias: str) -> bool:
    if not alias:
        return False
    escaped = re.escape(alias)
    if re.fullmatch(r"[\d.,]+", alias):
        # Avoid matching "20" inside "20.6" and "62" inside "62,000".
        if "." in alias or "," in alias:
            pattern = rf"(?<![\d.]){escaped}(?![\d])"
        else:
            pattern = rf"(?<![\d.]){escaped}(?![\d.])"
        return re.search(pattern, text) is not None
    return alias in text


def build_facts(facts: dict) -> list[dict[str, object]]:
    """Return fact groups. Each group must be satisfied in both md and docx."""
    specs: list[dict[str, object]] = []

    def fact(label: str, *values: object) -> None:
        groups: list[set[str]] = []
        for value in values:
            if isinstance(value, (int, float)):
                groups.append(numeric_aliases(value))
            else:
                groups.append({str(value)})
        specs.append({"label": label, "groups": groups})

    def literal(label: str, *strings: str) -> None:
        specs.append({"label": label, "groups": [{s} for s in strings]})

    sh = facts["single_host"]
    cell_a = sh["cell_A"]
    cell_b = sh["cell_B"]
    pilot = sh["saturated_pilot"]
    dist = facts["distributed_baseline"]
    cells = dist["cell_summaries"]
    cell_c = cells["C"]
    cell_d = cells["D"]
    deltas = dist["paired_deltas_all_5"]
    sensitivity = dist["sensitivity"]
    trials = dist["trials"]
    ladder = facts.get("pilot_ladder", {})

    # Single-host operating points.
    fact("Cell A p50", cell_a["p50_ms"])
    fact("Cell A p95", cell_a["p95_ms"])
    fact("Cell A p99", cell_a["p99_ms"])
    fact("Cell A database CPU per core", cell_a["db_per_core_mean_pct"])
    fact("Cell A verified bodies", cell_a["measured_bodies"])
    fact("Cell A parity records", cell_a["parity_records"])
    fact("Cell B p50", cell_b["p50_ms"])
    fact("Cell B p95", cell_b["p95_ms"])
    fact("Cell B p99", cell_b["p99_ms"])
    fact("Cell B database CPU per core", cell_b["db_per_core_mean_pct"])
    fact("Cell B verified bodies", cell_b["measured_bodies"])
    fact("Cell B parity records", cell_b["parity_records"])
    fact("Saturated pilot p50", pilot["p50_ms"])
    fact("Saturated pilot p95", pilot["p95_ms"])
    fact("Saturated pilot p99", pilot["p99_ms"])
    fact("Saturated pilot mean CPU", pilot["db_per_core_mean_pct"])
    fact("Saturated pilot max CPU", pilot["db_per_core_max_pct"])
    fact("Saturated pilot total skips", pilot["skipped_total"])

    # Distributed cell statistics and sensitivity.
    fact("Cell C p50 median", cell_c["p50_ms"]["median"])
    fact("Cell C p95 median", cell_c["p95_ms"]["median"])
    fact("Cell C p99 median", cell_c["p99_ms"]["median"])
    fact("Cell C p50 IQR", cell_c["p50_ms"]["iqr"])
    fact("Cell C p95 IQR", cell_c["p95_ms"]["iqr"])
    fact("Cell C p99 IQR", cell_c["p99_ms"]["iqr"])
    fact("Cell C p50 range low", cell_c["p50_ms"]["min"])
    fact("Cell C p50 range high", cell_c["p50_ms"]["max"])
    fact("Cell D p50 median", cell_d["p50_ms"]["median"])
    fact("Cell D p95 median", cell_d["p95_ms"]["median"])
    fact("Cell D p99 median", cell_d["p99_ms"]["median"])
    fact("Cell D p50 IQR", cell_d["p50_ms"]["iqr"])
    fact("Cell D p95 IQR", cell_d["p95_ms"]["iqr"])
    fact("Cell D p99 IQR", cell_d["p99_ms"]["iqr"])
    fact("Cell D p50 range low", cell_d["p50_ms"]["min"])
    fact("Cell D p50 range high", cell_d["p50_ms"]["max"])
    fact("Paired delta p50 median", deltas["delta_p50_ms"]["median"])
    fact("Paired delta p95 median", deltas["delta_p95_ms"]["median"])
    fact("Paired delta p99 median", deltas["delta_p99_ms"]["median"])
    fact("Paired delta p50 minimum", deltas["delta_p50_ms"]["min"])
    fact("Paired delta p50 maximum", deltas["delta_p50_ms"]["max"])
    fact("Cell C total measured bodies", cell_c["total_measure_bodies"])
    fact("Cell D total measured bodies", cell_d["total_measure_bodies"])
    literal("Combined verified bodies", "675,000")
    fact("Aggregate Cell C trial bodies", 150000)
    fact("Aggregate Cell D trial bodies", 18750)
    fact("Per-trial Cell C bodies", 120000)
    fact("Per-trial Cell D bodies", 15000)
    fact(
        "Sensitivity Window 1 C-r2 p50",
        dist["preserved_prior_attempts"]["win1-C-r2-s3003-telemetry-stop-fail"]["latency_ms"]["p50"],
    )
    fact(
        "Sensitivity Window 1 C-r2 p95",
        dist["preserved_prior_attempts"]["win1-C-r2-s3003-telemetry-stop-fail"]["latency_ms"]["p95"],
    )
    fact(
        "Sensitivity Window 1 C-r2 p99",
        dist["preserved_prior_attempts"]["win1-C-r2-s3003-telemetry-stop-fail"]["latency_ms"]["p99"],
    )

    # Qualification ladder (200-reader rung) and external ingress burst.
    if "200x5-C" in ladder:
        fact("Ladder 200-reader hot p50", ladder["200x5-C"]["client"]["p50_ms"])
        fact("Ladder 200-reader hot p95", ladder["200x5-C"]["client"]["p95_ms"])
        fact("Ladder 200-reader hot p99", ladder["200x5-C"]["client"]["p99_ms"])
    if "200x5-D" in ladder:
        fact("Ladder 200-reader balanced p50", ladder["200x5-D"]["client"]["p50_ms"])
        fact("Ladder 200-reader balanced p95", ladder["200x5-D"]["client"]["p95_ms"])
        fact("Ladder 200-reader balanced p99", ladder["200x5-D"]["client"]["p99_ms"])
    if "overhead-on" in ladder:
        probe = ladder["overhead-on"]["ingress_probe"]
        fact("External ingress HTTP maximum", probe["http_max_ms"])
        fact("External ingress HTTP p95", probe["http_p95_ms"])
        fact("External ingress TLS maximum", probe["tls_max_ms"])

    # Redis, PostgreSQL and connection-pool evidence from accepted trials.
    def values(cell: str, getter) -> list[float]:
        return [getter(t) for t in trials if t.get("cell") == cell]

    def min_max(label: str, cell: str, getter) -> None:
        vals = values(cell, getter)
        if vals:
            fact(label, min(vals), max(vals))

    min_max("Cell C Redis CPU range", "C", lambda t: t["cpu_pct"]["redis_cgroup"])
    min_max("Cell D Redis CPU range", "D", lambda t: t["cpu_pct"]["redis_cgroup"])
    min_max("Redis heap range", "C", lambda t: t["redis"]["used_memory_peak_mib"])
    min_max("Redis RSS range", "C", lambda t: t["redis"]["used_memory_rss_peak_mib"])
    min_max(
        "Cell C top SQL execution range",
        "C",
        lambda t: t["postgres"]["top_statements_exec_s"],
    )
    min_max(
        "Cell D top SQL execution range",
        "D",
        lambda t: t["postgres"]["top_statements_exec_s"],
    )
    min_max(
        "Cell C revalidation SQL range",
        "C",
        lambda t: t["service_histograms"]["edge_reval_hint"]["mean_ms"],
    )
    min_max(
        "Cell C history SQL range",
        "C",
        lambda t: t["service_histograms"]["api_history"]["mean_ms"],
    )
    min_max(
        "Cell D history SQL range",
        "D",
        lambda t: t["service_histograms"]["api_history"]["mean_ms"],
    )
    literal("SQL share of four vCPUs", "3.8", "4.7")
    min_max(
        "Cell C API idle closes range",
        "C",
        lambda t: t["db_pools"]["api"]["max_idle_closed_per_s"],
    )
    min_max(
        "Cell C edge idle closes range",
        "C",
        lambda t: t["db_pools"]["edge"]["max_idle_closed_per_s"],
    )
    min_max(
        "Cell D API idle closes range",
        "D",
        lambda t: t["db_pools"]["api"]["max_idle_closed_per_s"],
    )
    min_max(
        "Cell D edge idle closes range",
        "D",
        lambda t: t["db_pools"]["edge"]["max_idle_closed_per_s"],
    )
    literal("Combined idle-close range", "62–76")
    min_max(
        "Cell C API pool-wait range",
        "C",
        lambda t: t["db_pools"]["api"]["wait_seconds_rate_per_s"],
    )
    min_max(
        "Cell C edge pool-wait range",
        "C",
        lambda t: t["db_pools"]["edge"]["wait_seconds_rate_per_s"],
    )
    min_max(
        "Cell D API pool-wait range",
        "D",
        lambda t: t["db_pools"]["api"]["wait_seconds_rate_per_s"],
    )
    min_max(
        "Cell D edge pool-wait range",
        "D",
        lambda t: t["db_pools"]["edge"]["wait_seconds_rate_per_s"],
    )
    min_max(
        "Cell C API handler mean range",
        "C",
        lambda t: t["service_histograms"]["api_history"]["mean_ms"],
    )
    min_max(
        "Cell C edge handler mean range",
        "C",
        lambda t: t["service_histograms"]["edge_reval_hint"]["mean_ms"],
    )
    min_max(
        "Cell D API handler mean range",
        "D",
        lambda t: t["service_histograms"]["api_history"]["mean_ms"],
    )
    min_max(
        "Cell D edge handler mean range",
        "D",
        lambda t: t["service_histograms"]["edge_reval_hint"]["mean_ms"],
    )
    min_max(
        "Cell C PostgreSQL system CPU range",
        "C",
        lambda t: t["cpu_pct"]["postgres_host_system"],
    )
    min_max(
        "Cell C PostgreSQL user CPU range",
        "C",
        lambda t: t["cpu_pct"]["postgres_host_user"],
    )

    # Verification counts and runtime named by the task.
    literal("Static checks 64/64", "64/64")
    literal("Integration checks 67/67", "67/67")
    literal("Baseline manifest 352/352", "352/352")
    literal("Integration duration", "215.222")
    literal("SDK checks 63/63", "63/63")
    literal("Analysis checks 178/178", "178/178")
    literal("Smoke checks 3/3", "3/3")
    literal("Telemetry checks 7/7", "7/7")
    literal("Owner acceptance 5/5", "5/5")
    return specs


# --------------------------------------------------------------------------
# Fact and prose audits
# --------------------------------------------------------------------------


def audit_forbidden(audit: Audit, sources: list[tuple[str, str]]) -> int:
    matches: list[tuple[str, int, str, str]] = []
    for source, text in sources:
        for line_no, line in enumerate(text.splitlines(), start=1):
            for label, pattern in FORBIDDEN_PATTERNS:
                for m in pattern.finditer(line):
                    context = line[max(0, m.start() - 70) : m.end() + 70].strip()
                    matches.append((source, line_no, label, context))
    if matches:
        for source, line_no, label, context in matches:
            audit.note(f"MATCH {source}:{line_no} [{label}] ...{context}...")
    audit.check(
        "Zero internal milestone jargon in reader-facing text",
        not matches,
        f"{len(matches)} match(es)" if matches else "no forbidden tokens",
    )
    return len(matches)


def audit_drift(
    audit: Audit, text: str, phrase: str, regex: str | None = None
) -> bool:
    pattern = re.compile(regex or re.escape(phrase), re.IGNORECASE)
    occurrences = list(pattern.finditer(text))
    if not occurrences:
        audit.check(f"No implemented-capability claim: {phrase}", True, "not mentioned")
        return True
    ok = True
    punct_break = re.compile(r"[.;!?\n—–:,()]")
    before_neg_re = re.compile(
        r"(?:^|\s)(?:not|no|never|without|neither|nor|rather\s+than|instead\s+of|unlike|"
        r"avoid(?:s|ed|ing)?|reject(?:s|ed|ing)?|exclud(?:e|es|ed|ing)|omit(?:s|ted|ting)?|forbid(?:s|ding)?)"
        r"(?:\s+(?:a|an|the|any|ephemeral|use|using|used|implement|implements|implementing|"
        r"provide|provides|providing|include|includes|including|ship|ships|shipping|"
        r"publish|publishes|publishing|require|requires|requiring|rely|relying|on|of|to|via|through|for|as))*\s*$",
        re.IGNORECASE,
    )
    after_neg_re = re.compile(
        r"^\s*(?:support\s+)?(?:is|are|was|were|remains?|stay(?:s)?)\s+"
        r"(?:(?:not|never)\s+(?:used|implemented|present|required|relied\s+on|"
        r"deployed|adopted|shipped|supported|included|built|enabled|part\s+of)|"
        r"unimplemented|absent|excluded|deferred|omitted|out\s+of\s+scope)\b",
        re.IGNORECASE,
    )
    for m in occurrences:
        start = max(0, m.start() - 180)
        end = min(len(text), m.end() + 180)
        window = text[start:end]
        rel_start = m.start() - start
        rel_end = m.end() - start
        left_breaks = [b.end() for b in punct_break.finditer(window, 0, rel_start)]
        right_match = punct_break.search(window, rel_end)
        left_frag = window[left_breaks[-1] if left_breaks else 0 : rel_start]
        right_frag = window[rel_end : right_match.start() if right_match else len(window)]
        negated = bool(before_neg_re.search(left_frag) or after_neg_re.search(right_frag))
        snippet = normalise_space(left_frag + window[rel_start:rel_end] + right_frag)
        if negated:
            audit.note(f"NEGATED {phrase}: {snippet}")
        else:
            ok = False
            audit.note(f"DRIFT {phrase}: {snippet}")
    audit.check(
        f"No implemented-capability claim: {phrase}",
        ok,
        f"{len(occurrences)} occurrence(s), all directly negated" if ok else "un-negated claim",
    )
    return ok


NUM_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_])[+-]?\d+(?:,\d{3})*(?:\.\d+)?(?![A-Za-z0-9_])")


def _md_to_rendered_numeric_text(section_md: str) -> str:
    """Normalise a Markdown section so its numeric tokens match build_docx rendering."""
    text = strip_comments(section_md)
    out_lines: list[str] = []
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        stripped = lines[i].strip()
        if stripped.startswith(":::figure"):
            i += 1
            while i < len(lines) and lines[i].strip() != ":::":
                out_lines.append(lines[i])
                i += 1
            i += 1
            continue
        if stripped.startswith(":::listing"):
            # Extract title and file/source attributes (rendered in listing header bar),
            # then emit 1-based line numbers alongside code lines matching build_docx.
            title_m = re.search(r'title="([^"]*)"', stripped)
            source_m = re.search(r'(?:file|source)="([^"]*)"', stripped)
            if title_m:
                out_lines.append(title_m.group(1))
            if source_m:
                out_lines.append(source_m.group(1))
            i += 1
            body_lines: list[str] = []
            while i < len(lines) and lines[i].strip() != ":::":
                body_lines.append(lines[i])
                i += 1
            i += 1
            in_fence = False
            code_lines: list[str] = []
            for bl in body_lines:
                if bl.strip().startswith("```"):
                    in_fence = not in_fence
                    continue
                if in_fence:
                    code_lines.append(bl)
            if not code_lines:
                code_lines = body_lines
            for ln_no, cl in enumerate(code_lines, start=1):
                out_lines.append(f"{ln_no} {cl}")
            continue
        out_lines.append(lines[i])
        i += 1
    return "\n".join(out_lines)


def _split_top_sections_md(report_raw: str) -> dict[str, str]:
    body = re.sub(r"^---\n.*?\n---\n", "", report_raw, flags=re.S)
    parts = re.split(r"^#\s+(Abstract|[1-6]\.\s+[^\n]+|References?)\s*$", body, flags=re.M)
    out: dict[str, str] = {}
    for idx in range(1, len(parts), 2):
        key = parts[idx].strip().split()[0].rstrip(".")
        out[key] = parts[idx + 1]
    return out


def _split_top_sections_rendered(text: str) -> dict[str, str]:
    pat = re.compile(r"^\s*(Abstract|[1-6]\.\s+[^\n]+|References?)\s*$", re.M)
    matches = list(pat.finditer(text))
    out: dict[str, str] = {}
    for idx, m in enumerate(matches):
        key = m.group(1).strip().split()[0].rstrip(".")
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        out[key] = text[m.end() : end]
    return out


def _strip_pdf_headers_and_footers(pdf_value: str) -> str:
    cleaned: list[str] = []
    for ln in pdf_value.splitlines():
        st = ln.strip()
        if "NANJING UNIVERSITY OF INFORMATION SCIENCE" in st:
            continue
        if "Student ID: 202353080101" in st or re.search(r"\b\d+\s*\|\s*Page\b", st):
            ln = re.sub(r"Student ID:\s*202353080101", "", ln)
            ln = re.sub(r"\b\d+\s*\|\s*Page\b", "", ln)
        cleaned.append(ln)
    return "\n".join(cleaned)


def _extract_subsection(report_raw: str, heading_prefix: str) -> str:
    pat = re.compile(
        rf"^##\s+{re.escape(heading_prefix)}\b[^\n]*$(.*?)(?=^##?\s+)",
        re.M | re.S,
    )
    m = pat.search(report_raw)
    return m.group(1) if m else ""


def _extract_markdown_table(report_raw: str, table_no: int) -> list[list[str]]:
    pat = re.compile(rf"^\*\*Table\s+{table_no}\*\*\s*$", re.M)
    m = pat.search(report_raw)
    if not m:
        return []
    lines = report_raw[m.end() :].splitlines()
    rows: list[list[str]] = []
    in_table = False
    for ln in lines:
        st = ln.strip()
        if st.startswith("|") and st.endswith("|"):
            in_table = True
            cells = [c.strip() for c in st.strip("|").split("|")]
            if all(re.fullmatch(r":?-{3,}:?", c) for c in cells):
                continue
            rows.append(cells)
        elif in_table:
            break
    return rows


def audit_section_consistency(
    audit: Audit,
    report_raw: str,
    docx_path: Path,
    pdf_text_value: str,
    facts: dict,
) -> None:
    """Bind quantitative tuples to sections/tables AND verify exact MD=DOCX=PDF numeric parity."""
    sh = facts["single_host"]
    ca, cb, pilot = sh["cell_A"], sh["cell_B"], sh["saturated_pilot"]
    dist = facts["distributed_baseline"]
    cc, cd = dist["cell_summaries"]["C"], dist["cell_summaries"]["D"]
    deltas = dist["paired_deltas_all_5"]
    trials = {t["slug"]: t for t in dist["trials"]}

    md_sections = _split_top_sections_md(report_raw)
    abstract_text = md_sections.get("Abstract", "")
    conclusion_text = md_sections.get("6", "")
    sec41 = _extract_subsection(report_raw, "4.1")
    sec41_prose = sec41.split("**Table 5**")[0]
    sec43 = _extract_subsection(report_raw, "4.3")
    sec43_prose = sec43.split("**Table 6**")[0]
    sec44 = _extract_subsection(report_raw, "4.4")
    sec44_prose = sec44.split("**Table 8**")[0]

    cell_a_tuple = f"{ca['p50_ms']:.1f} / {ca['p95_ms']:.1f} / {ca['p99_ms']:.1f} ms"
    cell_a_prose = f"{ca['p50_ms']:.1f}, {ca['p95_ms']:.1f} and {ca['p99_ms']:.1f} ms"
    cell_b_tuple = f"{cb['p50_ms']:.1f} / {cb['p95_ms']:.1f} / {cb['p99_ms']:.1f} ms"
    pilot_tuple = f"{int(round(pilot['p50_ms']))} / {int(round(pilot['p95_ms']))} / {int(round(pilot['p99_ms'])):,} ms"
    delta_1d = (
        f"+{deltas['delta_p50_ms']['median']:.1f} / "
        f"+{deltas['delta_p95_ms']['median']:.1f} / "
        f"+{deltas['delta_p99_ms']['median']:.1f} ms"
    )
    delta_3d = (
        f"+{deltas['delta_p50_ms']['median']:.3f} / "
        f"+{deltas['delta_p95_ms']['median']:.3f} / "
        f"+{deltas['delta_p99_ms']['median']:.3f} ms"
    )
    cell_c_3d = f"{cc['p50_ms']['median']:.3f} / {cc['p95_ms']['median']:.3f} / {cc['p99_ms']['median']:.3f} ms"
    cell_d_3d = f"{cd['p50_ms']['median']:.3f} / {cd['p95_ms']['median']:.3f} / {cd['p99_ms']['median']:.3f} ms"

    section_checks = [
        ("Abstract Cell A latency tuple", abstract_text, cell_a_tuple),
        ("Abstract Cell A bodies", abstract_text, f"{ca['measured_bodies']:,}"),
        ("Abstract Cell B latency tuple", abstract_text, cell_b_tuple),
        ("Abstract Cell B bodies", abstract_text, f"{cb['measured_bodies']:,}"),
        ("Abstract paired delta tuple", abstract_text, delta_1d),
        ("Abstract verified bodies total", abstract_text, "675,000 / 675,000"),
        ("Section 4.1 prose Cell A latency", sec41_prose, cell_a_prose),
        ("Section 4.1 prose Cell A CPU & bodies", sec41_prose, f"{ca['db_per_core_mean_pct']:.1f}%"),
        ("Section 4.1 prose Cell B latency", sec41_prose, cell_b_tuple),
        ("Section 4.1 prose Pilot latency", sec41_prose, pilot_tuple),
        ("Section 4.3 prose Cell C 3-dec median", sec43_prose, cell_c_3d),
        ("Section 4.3 prose Cell D 3-dec median", sec43_prose, cell_d_3d),
        ("Section 4.3 prose paired 3-dec delta", sec43_prose, delta_3d),
        ("Section 4.4 prose Redis CPU & SQL share", sec44_prose, "5.0%–6.1%"),
        ("Section 4.4 prose handler-to-SQL ratio", sec44_prose, "300× to 1,150×"),
        ("Conclusion Cell A latency tuple", conclusion_text, cell_a_tuple),
        ("Conclusion Cell B latency tuple", conclusion_text, cell_b_tuple),
        ("Conclusion paired delta tuple", conclusion_text, delta_1d),
        ("Conclusion handler-to-SQL ratio", conclusion_text, "300×–1,150×"),
    ]
    for label, haystack, needle in section_checks:
        ok = needle in normalise_space(haystack)
        audit.check(f"Context check: {label}", ok, "" if ok else f"missing {needle!r}")

    # Verify Table 5, Table 6, and Table 7 cells directly against verified_facts.json.
    t5_rows = _extract_markdown_table(report_raw, 5)
    t5_text = "\n".join(" | ".join(r) for r in t5_rows)
    t5_expected = [
        f"{ca['p50_ms']:.1f} / {ca['p95_ms']:.1f} / {ca['p99_ms']:.1f}",
        f"{cb['p50_ms']:.1f} / {cb['p95_ms']:.1f} / {cb['p99_ms']:.1f}",
        f"{int(round(pilot['p50_ms']))} / {int(round(pilot['p95_ms']))} / {int(round(pilot['p99_ms'])):,}",
    ]
    t5_missing = [e for e in t5_expected if e not in t5_text]
    audit.check(
        "Table 5 single-host rows match verified_facts.json",
        not t5_missing,
        "3/3 rows exact" if not t5_missing else f"missing {t5_missing}",
    )

    t6_rows = _extract_markdown_table(report_raw, 6)
    t6_text = "\n".join(" | ".join(r) for r in t6_rows)
    t6_expected = [
        f"{cc['p50_ms']['median']:.3f} | {cc['p95_ms']['median']:.3f} | {cc['p99_ms']['median']:.3f}",
        f"{cd['p50_ms']['median']:.3f} | {cd['p95_ms']['median']:.3f} | {cd['p99_ms']['median']:.3f}",
        f"+{deltas['delta_p50_ms']['median']:.3f} | +{deltas['delta_p95_ms']['median']:.3f} | +{deltas['delta_p99_ms']['median']:.3f}",
    ]
    t6_missing = [e for e in t6_expected if e not in t6_text]
    audit.check(
        "Table 6 distributed summary rows match verified_facts.json",
        not t6_missing,
        "Cell C/D/Delta medians exact" if not t6_missing else f"missing {t6_missing}",
    )

    t7_rows = _extract_markdown_table(report_raw, 7)
    t7_failures: list[str] = []
    by_label = {r[0].split()[0]: r for r in t7_rows[1:] if r}
    for t in dist["trials"]:
        label = f"{t['cell']}-r{t['rep']}"
        row = by_label.get(label)
        if not row or len(row) < 6:
            t7_failures.append(f"{label}: row missing")
            continue
        lat = t["latency_ms"]
        exp_lat = f"{lat['p50']:.1f}/{lat['p95']:.1f}/{lat['p99']:.1f}"
        exp_cpu = (
            f"{t['cpu_pct']['postgres_cgroup']:.1f}/{t['cpu_pct']['api_cgroup']:.1f}/"
            f"{t['cpu_pct']['edge_cgroup']:.1f}/{t['cpu_pct']['redis_cgroup']:.1f}"
        )
        exp_wait = (
            f"{t['db_pools']['api']['wait_seconds_rate_per_s']:.2f}/"
            f"{t['db_pools']['edge']['wait_seconds_rate_per_s']:.2f}"
        )
        exp_hdl = (
            f"{t['service_histograms']['api_history']['mean_ms']:.1f}/"
            f"{t['service_histograms']['edge_reval_hint']['mean_ms']:.1f}"
        )
        if row[2] != exp_lat or row[3] != exp_cpu or row[4] != exp_wait or row[5] != exp_hdl:
            t7_failures.append(f"{label}: table mismatch ({row[2:6]} != {[exp_lat, exp_cpu, exp_wait, exp_hdl]})")
    audit.check(
        "Table 7 all 10 trial rows match verified_facts.json exactly",
        not t7_failures and len(by_label) == 10,
        "10/10 trials exact" if not t7_failures else "; ".join(t7_failures[:4]),
    )

    t8_rows = _extract_markdown_table(report_raw, 8)
    t8_text = "\n".join(" | ".join(r) for r in t8_rows)
    c_trials = [t for t in dist["trials"] if t["cell"] == "C"]
    d_trials = [t for t in dist["trials"] if t["cell"] == "D"]

    def _rng(vals: list[float], dec: int) -> str:
        return f"{min(vals):.{dec}f}–{max(vals):.{dec}f}"

    t8_expected = [
        _rng([t["cpu_pct"]["redis_cgroup"] for t in c_trials], 1) + "%",
        _rng([t["cpu_pct"]["redis_cgroup"] for t in d_trials], 1) + "%",
        _rng([t["postgres"]["top_statements_exec_s"] for t in c_trials], 1) + " s",
        _rng([t["postgres"]["top_statements_exec_s"] for t in d_trials], 2) + " s",
        _rng([t["db_pools"]["api"]["max_idle_closed_per_s"] + t["db_pools"]["edge"]["max_idle_closed_per_s"] for t in c_trials], 1) + " /s",
        _rng([t["db_pools"]["api"]["max_idle_closed_per_s"] + t["db_pools"]["edge"]["max_idle_closed_per_s"] for t in d_trials], 1) + " /s",
        _rng([t["cpu_pct"]["postgres_host_system"] for t in c_trials], 1) + "%",
        _rng([t["cpu_pct"]["postgres_host_user"] for t in c_trials], 1) + "%",
        _rng([t["service_histograms"]["api_history"]["mean_ms"] for t in c_trials], 1),
        _rng([t["service_histograms"]["edge_reval_hint"]["mean_ms"] for t in c_trials], 1),
    ]
    t8_missing = [e for e in t8_expected if e not in t8_text]
    audit.check(
        "Table 8 mechanism evidence ranges match verified_facts.json",
        not t8_missing,
        "10/10 Cell C/D ranges exact" if not t8_missing else f"missing {t8_missing[:4]}",
    )

    # Cross-artifact section-by-section numeric parity: report.md == DOCX == PDF.
    docx_doc_text = docx_part_text(docx_path, "word/document.xml") if docx_path.is_file() else ""
    dx_sections = _split_top_sections_rendered(docx_doc_text)
    pf_sections = (
        _split_top_sections_rendered(_strip_pdf_headers_and_footers(pdf_text_value))
        if pdf_text_value
        else {}
    )
    expected_keys = ["Abstract", "1", "2", "3", "4", "5", "6", "Reference"]
    md_dx_diffs: list[str] = []
    dx_pf_diffs: list[str] = []
    for key in expected_keys:
        if key not in md_sections or key not in dx_sections:
            md_dx_diffs.append(f"{key}: section missing")
            continue
        m_list = NUM_TOKEN_RE.findall(_md_to_rendered_numeric_text(md_sections[key]))
        d_list = NUM_TOKEN_RE.findall(dx_sections[key])
        if m_list != d_list:
            m_nums, d_nums = Counter(m_list), Counter(d_list)
            if m_nums != d_nums:
                md_dx_diffs.append(
                    f"{key}: MD-DOCX={dict(m_nums - d_nums)} DOCX-MD={dict(d_nums - m_nums)}"
                )
            else:
                md_dx_diffs.append(f"{key}: token order mismatch")
        if pf_sections:
            if key not in pf_sections:
                dx_pf_diffs.append(f"{key}: section missing in PDF")
            else:
                d_nums = Counter(d_list)
                p_nums = Counter(NUM_TOKEN_RE.findall(pf_sections[key]))
                if d_nums != p_nums:
                    dx_pf_diffs.append(
                        f"{key}: DOCX-PDF={dict(d_nums - p_nums)} PDF-DOCX={dict(p_nums - d_nums)}"
                    )
    audit.check(
        "Exact ordered section-by-section numeric parity: report.md == DOCX",
        not md_dx_diffs,
        "8/8 sections exact order" if not md_dx_diffs else "; ".join(md_dx_diffs[:3]),
    )
    if pdf_text_value:
        audit.check(
            "Exact section-by-section numeric parity: DOCX == PDF",
            not dx_pf_diffs,
            "8/8 sections exact" if not dx_pf_diffs else "; ".join(dx_pf_diffs[:3]),
        )


def audit_facts(
    audit: Audit, specs: list[dict[str, object]], md_text: str, docx_text_value: str
) -> None:
    missing_md: list[str] = []
    missing_docx: list[str] = []
    for spec in specs:
        label = str(spec["label"])
        groups = spec["groups"]  # type: ignore[assignment]
        md_hits = [
            sorted(g for g in group if contains_alias(md_text, g))
            for group in groups  # type: ignore[union-attr]
        ]
        docx_hits = [
            sorted(g for g in group if contains_alias(docx_text_value, g))
            for group in groups  # type: ignore[union-attr]
        ]
        ok_md = all(md_hits)
        ok_docx = all(docx_hits)
        if not ok_md:
            missing_md.append(label)
        if not ok_docx:
            missing_docx.append(label)
        detail = ""
        if not ok_md or not ok_docx:
            missing_parts = []
            if not ok_md:
                missing_parts.append("report.md")
            if not ok_docx:
                missing_parts.append("docx")
            detail = "missing in " + " and ".join(missing_parts)
        audit.check(f"Fact: {label}", ok_md and ok_docx, detail)
    if missing_md:
        audit.note("Missing report.md facts: " + ", ".join(missing_md))
    if missing_docx:
        audit.note("Missing DOCX facts: " + ", ".join(missing_docx))


# --------------------------------------------------------------------------
# Structural checks
# --------------------------------------------------------------------------


def collect_table_captions(text: str) -> list[int]:
    return [
        int(m.group(1))
        for m in re.finditer(r"^\*\*Table\s+(\d+)\b", text, re.MULTILINE)
    ]


def collect_figure_directives(text: str) -> list[dict[str, str]]:
    figures: list[dict[str, str]] = []
    for line in text.splitlines():
        m = re.match(r"^\s*:::figure\s*(?:\{(.*)\})?\s*$", line)
        if not m:
            continue
        attrs: dict[str, str] = {}
        for am in re.finditer(r'([A-Za-z_][\w-]*)\s*=\s*"([^"]*)"', m.group(1) or ""):
            attrs[am.group(1).lower()] = am.group(2)
        figures.append(attrs)
    return figures


def collect_listing_directives(text: str) -> list[dict[str, str]]:
    listings: list[dict[str, str]] = []
    for line in text.splitlines():
        m = re.match(r"^\s*:::listing\s*(?:\{(.*)\})?\s*$", line)
        if not m:
            continue
        attrs: dict[str, str] = {}
        for am in re.finditer(r'([A-Za-z_][\w-]*)\s*=\s*"([^"]*)"', m.group(1) or ""):
            attrs[am.group(1).lower()] = am.group(2)
        listings.append(attrs)
    return listings


def extract_citations(text: str) -> set[int]:
    citations: set[int] = set()
    for m in re.finditer(r"\[([0-9][0-9,;\s–-]*)\]", text):
        body = m.group(1)
        for token in re.split(r"[,;]", body):
            token = token.strip()
            if not token:
                continue
            fm = re.fullmatch(r"(\d+)", token)
            if fm:
                citations.add(int(fm.group(1)))
                continue
            rm = re.fullmatch(r"(\d+)\s*[–-]\s*(\d+)", token)
            if rm:
                low, high = int(rm.group(1)), int(rm.group(2))
                if 0 < high - low <= 50:
                    citations.update(range(low, high + 1))
    return citations


def png_info(path: Path) -> tuple[bool, int, int, tuple[int, int, int] | None, str]:
    data = path.read_bytes()
    if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n" or data[12:16] != b"IHDR":
        return False, 0, 0, None, "not a PNG/IHDR"
    width, height = struct.unpack(">II", data[16:24])
    if width <= 0 or height <= 0:
        return False, 0, 0, None, "zero dimensions"
    pos = 8
    phys_list: list[tuple[int, int, int]] = []
    while pos + 12 <= len(data):
        length = struct.unpack(">I", data[pos : pos + 4])[0]
        ctype = data[pos + 4 : pos + 8]
        if ctype == b"pHYs" and length == 9 and pos + 17 <= len(data):
            px, py, unit = struct.unpack(">IIB", data[pos + 8 : pos + 17])
            phys_list.append((px, py, unit))
        pos += 12 + length
    phys = phys_list[0] if len(phys_list) == 1 else None
    return True, width, height, phys, f"{width}x{height}"


def _grid_means_np(gray, w: int, h: int, grid: int) -> list[float]:
    ys = _np.linspace(0, h, grid + 1, dtype=int)
    xs = _np.linspace(0, w, grid + 1, dtype=int)
    return [
        float(gray[ys[r] : ys[r + 1], xs[c] : xs[c + 1]].mean())
        for r in range(grid)
        for c in range(grid)
    ]


def _png_gray_thumb(path: Path, grid: int = 16) -> list[float] | None:
    """Decode an 8-bit PNG into a grid x grid full-pixel mean-luma fingerprint."""
    if _CAIRO is not None and _np is not None:
        surf = _CAIRO.cairo_image_surface_create_from_png(str(path).encode("utf-8"))
        if surf:
            try:
                if _CAIRO.cairo_surface_status(surf) == 0:
                    w = int(_CAIRO.cairo_image_surface_get_width(surf))
                    h = int(_CAIRO.cairo_image_surface_get_height(surf))
                    stride = int(_CAIRO.cairo_image_surface_get_stride(surf))
                    ptr = _CAIRO.cairo_image_surface_get_data(surf)
                    if w > 0 and h > 0 and ptr:
                        buf = ctypes.string_at(ptr, h * stride)
                        arr = _np.frombuffer(buf, dtype=_np.uint8).reshape(h, stride // 4, 4)[
                            :, :w, :
                        ]
                        gray = (
                            0.114 * arr[:, :, 0]
                            + 0.587 * arr[:, :, 1]
                            + 0.299 * arr[:, :, 2]
                        )
                        return _grid_means_np(gray, w, h, grid)
            finally:
                _CAIRO.cairo_surface_destroy(surf)
    raw = path.read_bytes()
    if len(raw) < 33 or raw[:8] != b"\x89PNG\r\n\x1a\n":
        return None
    pos = 8
    idat = bytearray()
    w = h = bd = ct = 0
    while pos + 12 <= len(raw):
        ln = struct.unpack(">I", raw[pos : pos + 4])[0]
        typ = raw[pos + 4 : pos + 8]
        chunk = raw[pos + 8 : pos + 8 + ln]
        if typ == b"IHDR" and ln >= 10:
            w, h, bd, ct = struct.unpack(">IIBB", chunk[:10])
        elif typ == b"IDAT":
            idat.extend(chunk)
        elif typ == b"IEND":
            break
        pos += 12 + ln
    if bd != 8 or ct not in (0, 2, 4, 6) or w <= 0 or h <= 0:
        return None
    bpp = {0: 1, 2: 3, 4: 2, 6: 4}[ct]
    stride = w * bpp
    try:
        decomp = zlib.decompress(bytes(idat))
    except zlib.error:
        return None
    if len(decomp) < h * (stride + 1):
        return None
    prev = bytearray(stride)
    sums = [0.0] * (grid * grid)
    cnts = [0] * (grid * grid)
    step = 4
    off = 0
    for y in range(h):
        flt = decomp[off]
        off += 1
        row = bytearray(decomp[off : off + stride])
        off += stride
        if flt == 1:
            for i in range(bpp, stride):
                row[i] = (row[i] + row[i - bpp]) & 0xFF
        elif flt == 2:
            for i in range(stride):
                row[i] = (row[i] + prev[i]) & 0xFF
        elif flt == 3:
            for i in range(stride):
                a = row[i - bpp] if i >= bpp else 0
                row[i] = (row[i] + ((a + prev[i]) >> 1)) & 0xFF
        elif flt == 4:
            for i in range(stride):
                a = row[i - bpp] if i >= bpp else 0
                b = prev[i]
                c = prev[i - bpp] if i >= bpp else 0
                p = a + b - c
                pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
                pr = a if pa <= pb and pa <= pc else (b if pb <= pc else c)
                row[i] = (row[i] + pr) & 0xFF
        prev = row
        if y % step != 0:
            continue
        gy = (y * grid) // h
        row_base = gy * grid
        for x in range(0, w, step):
            gx = (x * grid) // w
            i = x * bpp
            lum = row[i] if bpp <= 2 else (0.299 * row[i] + 0.587 * row[i + 1] + 0.114 * row[i + 2])
            sums[row_base + gx] += lum
            cnts[row_base + gx] += 1
    return [s / c if c else 0.0 for s, c in zip(sums, cnts)]


def _ppm_gray_thumb(path: Path, grid: int = 16) -> tuple[int, int, list[float]] | None:
    """Decode a binary P5/P6 PPM/PGM image into a grid x grid mean-luma fingerprint."""
    data = path.read_bytes()
    idx = 0
    tokens: list[bytes] = []
    while len(tokens) < 4 and idx < len(data):
        while idx < len(data) and data[idx] in b" \t\r\n":
            idx += 1
        if idx < len(data) and data[idx : idx + 1] == b"#":
            nl = data.find(b"\n", idx)
            if nl == -1:
                return None
            idx = nl + 1
            continue
        start = idx
        while idx < len(data) and data[idx] not in b" \t\r\n":
            idx += 1
        tokens.append(data[start:idx])
    if len(tokens) < 4 or tokens[0] not in (b"P5", b"P6"):
        return None
    magic, w, h = tokens[0], int(tokens[1]), int(tokens[2])
    idx += 1
    bpp = 3 if magic == b"P6" else 1
    stride = w * bpp
    if idx + h * stride > len(data):
        return None
    if _np is not None:
        if bpp == 3:
            arr = _np.frombuffer(data, dtype=_np.uint8, offset=idx, count=w * h * 3).reshape(
                h, w, 3
            )
            gray = 0.299 * arr[:, :, 0] + 0.587 * arr[:, :, 1] + 0.114 * arr[:, :, 2]
        else:
            gray = _np.frombuffer(data, dtype=_np.uint8, offset=idx, count=w * h).reshape(
                h, w
            ).astype(float)
        return w, h, _grid_means_np(gray, w, h, grid)
    sums = [0.0] * (grid * grid)
    cnts = [0] * (grid * grid)
    step = 4
    for y in range(0, h, step):
        gy = (y * grid) // h
        row_base = gy * grid
        r_off = idx + y * stride
        for x in range(0, w, step):
            gx = (x * grid) // w
            i = r_off + x * bpp
            lum = data[i] if bpp == 1 else (0.299 * data[i] + 0.587 * data[i + 1] + 0.114 * data[i + 2])
            sums[row_base + gx] += lum
            cnts[row_base + gx] += 1
    return w, h, [s / c if c else 0.0 for s, c in zip(sums, cnts)]


def _thumb_similarity(a: list[float], b: list[float]) -> tuple[float, float]:
    n = len(a)
    mae = sum(abs(x - y) for x, y in zip(a, b)) / n
    ma = sum(a) / n
    mb = sum(b) / n
    da = [x - ma for x in a]
    db = [y - mb for y in b]
    denom = math.sqrt(sum(x * x for x in da) * sum(y * y for y in db))
    corr = sum(x * y for x, y in zip(da, db)) / denom if denom > 1e-9 else 0.0
    return mae, corr


def find_figure_file(figures_dir: Path, index: int, suffix: str) -> Path | None:
    matches = sorted(figures_dir.glob(f"fig{index:02d}_*{suffix}"))
    return matches[0] if len(matches) == 1 else None


def audit_figure_visuals(audit: Audit, figures_dir: Path) -> None:
    """Enforce A4 700-740 px SVG width, 3x 300 DPI PNG raster, and GNOME console chrome."""
    expected_ppm = round(300 / 0.0254)
    geometry_failures: list[str] = []
    dpi_failures: list[str] = []
    chrome_failures: list[str] = []
    console_jargon_failures: list[str] = []

    all_svgs = sorted(figures_dir.glob("fig*.svg")) if figures_dir.is_dir() else []
    all_pngs = sorted(figures_dir.glob("fig*.png")) if figures_dir.is_dir() else []
    if len(all_svgs) != EXPECTED_FIGURES or len(all_pngs) != EXPECTED_FIGURES:
        geometry_failures.append(
            f"unexpected figure file count: {len(all_svgs)} SVGs, {len(all_pngs)} PNGs (expected 11/11)"
        )

    for index in range(1, EXPECTED_FIGURES + 1):
        svg_matches = sorted(figures_dir.glob(f"fig{index:02d}_*.svg"))
        png_matches = sorted(figures_dir.glob(f"fig{index:02d}_*.png"))
        if len(svg_matches) != 1 or len(png_matches) != 1:
            geometry_failures.append(
                f"fig{index:02d}: expected unique SVG/PNG (got {len(svg_matches)} SVG, {len(png_matches)} PNG)"
            )
            continue
        svg, png = svg_matches[0], png_matches[0]
        raw_svg = read_text(svg)
        try:
            root = ET.fromstring(raw_svg)
        except ET.ParseError as exc:
            geometry_failures.append(f"{svg.name}: invalid XML ({exc})")
            continue
        try:
            svg_w = int(float(root.attrib.get("width", "0")))
            svg_h = int(float(root.attrib.get("height", "0")))
        except ValueError:
            geometry_failures.append(f"{svg.name}: non-numeric width/height")
            continue
        if not (700 <= svg_w <= 740):
            geometry_failures.append(f"{svg.name}: width {svg_w}px outside 700-740px")
        ok, png_w, png_h, phys, detail = png_info(png)
        if not ok or png_w != svg_w * 3 or png_h != svg_h * 3:
            geometry_failures.append(f"{png.name}: {detail} != 3x {svg_w}x{svg_h}")
        if phys != (expected_ppm, expected_ppm, 1):
            dpi_failures.append(f"{png.name}: pHYs={phys!r} (expected 300 DPI)")

        for mark in FORBIDDEN_SVG_MARKS:
            if mark in raw_svg:
                chrome_failures.append(f"{svg.name}: forbidden mark {mark!r}")

        if index in CONSOLE_INDICES:
            visible = svg_visible_text(svg)
            if "cat docs/reports/submission/captures/" in visible:
                chrome_failures.append(f"{svg.name}: forbidden cat captures/... command")
            if any(c in raw_svg.lower() for c in TRAFFIC_LIGHT_COLORS):
                chrome_failures.append(f"{svg.name}: traffic-light color in console chrome")
            disallowed_tags = sorted(
                {local_name(el.tag) for el in root.iter()} - ALLOWED_CONSOLE_SVG_TAGS
            )
            if disallowed_tags:
                chrome_failures.append(
                    f"{svg.name}: disallowed SVG shape tag(s) in console chrome: {disallowed_tags}"
                )
            for el in root.iter():
                tag = local_name(el.tag)
                if tag not in ("text", "tspan"):
                    for attr in ("fill", "stroke"):
                        val = (el.get(attr) or "").strip().lower()
                        if val in TRAFFIC_LIGHT_NAMED:
                            chrome_failures.append(
                                f"{svg.name}: disallowed {attr}={val!r} on <{tag}>"
                            )
            for required_color in ("#fcfcfd", "#eef1f5", "#cbd5e1"):
                if required_color not in raw_svg.lower():
                    chrome_failures.append(f"{svg.name}: missing GNOME color {required_color}")
            topbar_texts: list[str] = []
            for el in root.iter():
                if local_name(el.tag) == "text":
                    try:
                        y_val = float(el.get("y", "999"))
                    except ValueError:
                        y_val = 999.0
                    if y_val < 30.0:
                        topbar_texts.append("".join(el.itertext()).strip())
            extra_topbar = [
                t for t in topbar_texts if t not in ("File", "Edit", "View") and not t.startswith("chandra@deb:")
            ]
            has_menu = all(lbl in topbar_texts for lbl in ("File", "Edit", "View"))
            has_title = any(t.startswith("chandra@deb:") for t in topbar_texts)
            if not has_menu or not has_title or extra_topbar:
                chrome_failures.append(
                    f"{svg.name}: topbar mismatch (menu={has_menu}, title={has_title}, extra={extra_topbar})"
                )
            # Strip ONLY allowlisted authentic repo/container path tokens before jargon scan.
            cleaned = ALLOWED_CONSOLE_PATH_TOKENS.sub("", visible)
            for label, pat in FORBIDDEN_PATTERNS:
                m = pat.search(cleaned)
                if m:
                    console_jargon_failures.append(f"{svg.name}: {label} {m.group(0)!r}")

    audit.check(
        "All 11 SVGs are 700-740 px wide and PNGs are exact 3x rasters",
        not geometry_failures,
        "; ".join(geometry_failures[:4]) if geometry_failures else "11/11 A4 3x OK",
    )
    audit.check(
        "All 11 PNGs carry single 300 DPI pHYs metadata",
        not dpi_failures,
        "; ".join(dpi_failures[:4]) if dpi_failures else "11/11 300 DPI OK",
    )
    audit.check(
        "Console figures use authentic light GNOME Terminal chrome and real commands",
        not chrome_failures,
        "; ".join(chrome_failures[:4]) if chrome_failures else "fig03-fig06 chrome OK",
    )
    audit.check(
        "Zero non-path milestone jargon in console figures (fig03-fig06)",
        not console_jargon_failures,
        "; ".join(console_jargon_failures[:4]) if console_jargon_failures else "no forbidden tokens",
    )


def audit_structure(
    audit: Audit,
    report_text: str,
    body_text: str,
    figures_dir: Path,
    docx_path: Path,
    pdf_path: Path,
    title: str,
) -> None:
    # --- report source -------------------------------------------------
    audit.check("Abstract section is present", bool(re.search(r"^#\s+Abstract\s*$", report_text, re.M)))
    audit.check("Reference section is present", bool(re.search(r"^#\s+References?\s*$", report_text, re.M)))
    audit.check("Key Words line is present", "Key Words:" in report_text)

    table_numbers = collect_table_captions(report_text)
    expected_tables = list(range(1, max(table_numbers, default=0) + 1))
    audit.check(
        "Table captions are sequential",
        bool(table_numbers) and table_numbers == expected_tables,
        f"found {table_numbers}",
    )
    figures = collect_figure_directives(report_text)
    audit.check(
        "Eleven figure directives are present",
        len(figures) == EXPECTED_FIGURES,
        f"found {len(figures)}",
    )
    listings = collect_listing_directives(report_text)
    audit.check(
        "Both academic listings are present",
        len(listings) == EXPECTED_LISTINGS,
        f"found {len(listings)}",
    )

    # --- figures -------------------------------------------------------
    svg_ok = 0
    png_ok_count = 0
    for index in range(1, EXPECTED_FIGURES + 1):
        svg = find_figure_file(figures_dir, index, ".svg")
        png = find_figure_file(figures_dir, index, ".png")
        if svg and svg.is_file():
            svg_ok += 1
        else:
            audit.note(f"missing SVG for figure {index}")
        if png and png.is_file():
            ok, _w, _h, _phys, detail = png_info(png)
            if ok:
                png_ok_count += 1
            else:
                audit.note(f"invalid PNG for figure {index}: {detail}")
        else:
            audit.note(f"missing PNG for figure {index}")
    audit.check("All 11 figure SVGs exist", svg_ok == EXPECTED_FIGURES, f"{svg_ok}/11")
    audit.check("All 11 figure PNGs exist and have IHDR", png_ok_count == EXPECTED_FIGURES, f"{png_ok_count}/11")
    audit_figure_visuals(audit, figures_dir)

    # --- DOCX package --------------------------------------------------
    docx_ok = docx_path.is_file()
    audit.check("DOCX exists", docx_ok, str(docx_path))
    if docx_ok:
        with zipfile.ZipFile(docx_path, "r") as zf:
            names = set(zf.namelist())
            bad = zf.testzip()
            audit.check("DOCX zip integrity", bad is None, "one or more CRC failures" if bad else "all CRCs valid")

            media = [n for n in names if n.startswith("word/media/fig_")]
            audit.check(
                "All 11 figures are embedded in DOCX media",
                len(media) == EXPECTED_FIGURES,
                f"{len(media)} embedded figure(s)",
            )
            media_hash_failures: list[str] = []
            for index in range(1, EXPECTED_FIGURES + 1):
                name = f"word/media/fig_{index:02d}.png"
                present = name in names
                audit.check(f"Figure {index} embedded as {name}", present)
                if present:
                    disk_png = find_figure_file(figures_dir, index, ".png")
                    if disk_png and disk_png.is_file():
                        emb_sha = hashlib.sha256(zf.read(name)).hexdigest()
                        dsk_sha = hashlib.sha256(disk_png.read_bytes()).hexdigest()
                        if emb_sha != dsk_sha:
                            media_hash_failures.append(
                                f"{name} != {disk_png.name} (sha256 mismatch)"
                            )
            audit.check(
                "All 11 embedded DOCX figures match on-disk PNGs byte-for-byte",
                not media_hash_failures and len(media) == EXPECTED_FIGURES,
                "11/11 SHA-256 identical"
                if not media_hash_failures
                else "; ".join(media_hash_failures[:4]),
            )
            for required in (
                "word/header1.xml",
                "word/header2.xml",
                "word/header3.xml",
                "word/media/image1.jpeg",
                "word/media/image2.jpeg",
                "word/media/image3.jpeg",
                "word/media/image4.jpeg",
            ):
                audit.check(f"Preserved template part: {required}", required in names)
            audit.check(
                "Unused sample images image5.wmf/image6.wmf removed",
                "word/media/image5.wmf" not in names and "word/media/image6.wmf" not in names,
            )

            try:
                ctypes = ET.fromstring(zf.read("[Content_Types].xml"))
                doc_root = ET.fromstring(zf.read("word/document.xml"))
                rels = ET.fromstring(zf.read("word/_rels/document.xml.rels"))
                footer = zf.read("word/footer4.xml").decode("utf-8")
            except (KeyError, ET.ParseError, UnicodeDecodeError) as exc:
                audit.check("DOCX core XML parts readable and well-formed", False, str(exc))
                ctypes = None
                doc_root = None
                rels = None
                footer = ""
            if ctypes is not None and doc_root is not None and rels is not None:
                png_default = any(
                    (el.get("Extension") or "").lower() == "png"
                    and (el.get("ContentType") or "") == "image/png"
                    for el in ctypes
                )
                audit.check("[Content_Types].xml registers image/png", png_default)

                tables = list(doc_root.iter(f"{{{W_NS}}}tbl"))
                expected_docx_tables = len(expected_tables) + EXPECTED_LISTINGS + 1  # + cover metadata
                audit.check(
                    "DOCX table count matches tables plus listings",
                    len(tables) == expected_docx_tables,
                    f"{len(tables)} tables (expected {expected_docx_tables})",
                )

                sects = list(doc_root.iter(f"{{{W_NS}}}sectPr"))
                starts: list[str | None] = []
                for sect in sects:
                    num = sect.find(f"{{{W_NS}}}pgNumType")
                    starts.append(None if num is None else num.get(f"{{{W_NS}}}start"))
                audit.check(
                    "Two sections with unnumbered front matter and body starting at 1",
                    len(sects) == 2 and starts == ["0", "1"],
                    f"sectPr={len(sects)}, starts={starts}",
                )

                rel_targets = {rel.get("Target") for rel in rels}
                rel_ids = {rel.get("Id"): rel.get("Target") for rel in rels}
                figure_targets = {
                    target for target in rel_targets if target and target.startswith("media/fig_")
                }
                audit.check(
                    "All 11 figure relationships are registered",
                    len(figure_targets) == EXPECTED_FIGURES,
                    f"{len(figure_targets)} figure relationship(s)",
                )

                drawing_failures: list[str] = []
                drawings_seen = 0
                for inline in doc_root.iter(f"{{{WP_NS}}}inline"):
                    blip = inline.find(f".//{{{A_NS}}}blip")
                    extent = inline.find(f"{{{WP_NS}}}extent")
                    if blip is None or extent is None:
                        continue
                    rid = blip.get(f"{{{R_NS}}}embed")
                    target = rel_ids.get(rid)
                    if not target or not target.startswith("media/fig_"):
                        continue
                    drawings_seen += 1
                    png_name = "word/" + target
                    try:
                        data = zf.read(png_name)
                        pixel_w, pixel_h = struct.unpack(">II", data[16:24])
                    except (KeyError, struct.error) as exc:
                        drawing_failures.append(f"{target}: {exc}")
                        continue
                    try:
                        cx = int(extent.get("cx", "0"))
                        cy = int(extent.get("cy", "0"))
                    except ValueError:
                        drawing_failures.append(f"{target}: non-integer extent")
                        continue
                    expected_cy = cx * pixel_h / pixel_w
                    if (
                        cx <= 0
                        or cy <= 0
                        or cx > MAX_FIGURE_WIDTH_EMU + 1
                        or cy > MAX_FIGURE_HEIGHT_EMU + 1
                        or abs(cy - expected_cy) > max(2, int(cy * 0.01))
                    ):
                        drawing_failures.append(
                            f"{target}: {cx}x{cy} EMU, PNG {pixel_w}x{pixel_h}, "
                            f"expected cy≈{expected_cy:.0f}"
                        )
                audit.check(
                    "Every figure drawing is paginated within 15.5 x 19.0 cm and preserves aspect ratio",
                    drawings_seen == EXPECTED_FIGURES and not drawing_failures,
                    f"{drawings_seen} figure drawing(s)"
                    + (f"; {'; '.join(drawing_failures[:3])}" if drawing_failures else ""),
                )
                audit.check(
                    "Cover calligraphy/emblem images rId9/rId10 are preserved",
                    rel_ids.get("rId9") == "media/image1.jpeg"
                    and rel_ids.get("rId10") == "media/image2.jpeg",
                    f"rId9={rel_ids.get('rId9')}, rId10={rel_ids.get('rId10')}",
                )
                audit.check(
                    "NUIST body header header2.xml remains referenced",
                    any(rel.get("Target") == "header2.xml" for rel in rels),
                )

                audit.check(
                    "DOCX footer contains Student ID: 202353080101",
                    "Student ID: 202353080101" in footer,
                )
                audit.check(
                    "DOCX footer contains a PAGE field and ' | Page'",
                    "PAGE" in footer and "| Page" in footer,
                )
                audit.check(
                    "DOCX footer is 9.5 pt Times New Roman",
                    'w:val="19"' in footer and "Times New Roman" in footer,
                )
                audit.check(
                    "DOCX body footer is borderless (no table borders in footer)",
                    "<w:tbl>" not in footer and "<w:pBdr>" not in footer,
                )

            doc_text = docx_text(docx_path)
            for index, attrs in enumerate(figures, start=1):
                caption = f"Fig. {index}."
                audit.check(
                    f"Figure {index} caption appears in DOCX",
                    re.search(rf"Fig\.\s*{index}\.(?!\d)", doc_text) is not None,
                )
            for number in expected_tables:
                audit.check(
                    f"Table {number} caption appears in DOCX",
                    re.search(rf"\bTable\s+{number}\b", doc_text) is not None,
                )
            for index in range(1, EXPECTED_LISTINGS + 1):
                audit.check(
                    f"Listing {index} title appears in DOCX",
                    f"Listing {index}" in doc_text,
                )
            audit.check(
                "No sample template placeholders remain in DOCX",
                not any(
                    marker in doc_text
                    for marker in (
                        "Write your abstract here",
                        "Write your introduction here",
                        "Your subsection name",
                        "Write your paragraphs",
                        "Year  Month  Date",
                    )
                ),
            )

    # --- citations -----------------------------------------------------
    ref_match = re.search(r"^#\s+References?\s*$", body_text, re.MULTILINE)
    if ref_match:
        pre_refs = body_text[: ref_match.start()]
        refs_text = body_text[ref_match.end() :]
        ref_numbers = {
            int(m.group(1)) for m in re.finditer(r"^\s*\[(\d+)\]", refs_text, re.MULTILINE)
        }
        citations = extract_citations(pre_refs)
        unresolved = sorted(citations - ref_numbers)
        uncited = sorted(ref_numbers - citations)
        audit.check(
            "Every in-text citation resolves to a reference entry",
            not unresolved,
            f"unresolved={unresolved}" if unresolved else f"{len(citations)} citations",
        )
        audit.check(
            "Every reference entry is cited at least once",
            not uncited,
            f"uncited={uncited}" if uncited else f"{len(ref_numbers)} references",
        )
    else:
        audit.check("Reference section parseable", False)

    # --- cover metadata and PDF ---------------------------------------
    pdf_ok = pdf_path.is_file()
    audit.check("PDF exists", pdf_ok, str(pdf_path))
    if not pdf_ok:
        return
    pages = pdf_pages(pdf_path)
    audit.check(
        "PDF has at least cover + abstract + body pages",
        pages is not None and pages >= 3,
        f"{pages} pages" if pages is not None else "pdfinfo unavailable",
    )
    try:
        pdf_value = pdf_text(pdf_path)
    except RuntimeError as exc:
        audit.check("PDF text extraction", False, str(exc))
        return
    pdf_norm = normalise_space(pdf_value)
    docx_norm = normalise_space(docx_text(docx_path)) if docx_ok else ""

    audit.check("PDF contains 'Final Course Report'", "Final Course Report" in pdf_norm)
    audit.check("PDF contains the paper title", normalise_space(title) in pdf_norm)
    audit.check("PDF contains the author name", "Barmon Chandra Deb" in pdf_norm)
    audit.check("PDF contains the student ID", "202353080101" in pdf_norm)
    audit.check("PDF contains the submission date", "7th December 2026" in pdf_norm)
    audit.check("PDF contains 'Abstract'", "Abstract" in pdf_norm)
    audit.check("PDF contains 'Key Words:'", "Key Words:" in pdf_norm)

    if docx_ok:
        audit.check("DOCX contains 'Final Course Report'", "Final Course Report" in docx_norm)
        audit.check("DOCX contains the paper title", normalise_space(title) in docx_norm)
        audit.check("DOCX contains the author name", "Barmon Chandra Deb" in docx_norm)
        audit.check("DOCX contains the student ID", "202353080101" in docx_norm)
        audit.check("DOCX contains the submission date", "7th December 2026" in docx_norm)
        audit.check("DOCX contains 'Key Words:'", "Key Words:" in docx_norm)

    # Cover + abstract must be unnumbered; body starts at "1 | Page".
    if pages:
        first_body_page = None
        for page in range(1, pages + 1):
            page_value = pdf_page_text(pdf_path, page, page)
            if re.search(r"\b1\s*\|\s*Page\b", page_value):
                first_body_page = page
                break
        audit.check(
            "Body footer shows '1 | Page'",
            first_body_page is not None,
            f"first body page = {first_body_page}" if first_body_page else "not found",
        )
        if first_body_page:
            audit.check(
                "Body starts on page 3 or later",
                first_body_page >= 3,
                f"page {first_body_page}",
            )
            unnumbered = True
            for page in range(1, first_body_page):
                p_txt = pdf_page_text(pdf_path, page, page)
                if "| Page" in p_txt or "Student ID: 202353080101" in p_txt:
                    unnumbered = False
            audit.check(
                "Cover and abstract pages are unnumbered",
                unnumbered,
                f"pages 1-{first_body_page - 1}",
            )
            missing_footer_pages: list[int] = []
            for idx, page in enumerate(range(first_body_page, pages + 1), start=1):
                p_txt = pdf_page_text(pdf_path, page, page)
                if (
                    "Student ID: 202353080101" not in p_txt
                    or re.search(rf"\b{idx}\s*\|\s*Page\b", p_txt) is None
                ):
                    missing_footer_pages.append(page)
            audit.check(
                "Every PDF body page carries Student ID left and sequential N | Page right",
                not missing_footer_pages,
                f"body pages {first_body_page}-{pages} (1..{pages - first_body_page + 1})"
                if not missing_footer_pages
                else f"missing on pages {missing_footer_pages[:5]}",
            )
        else:
            audit.check(
                "Every PDF body page carries Student ID left and sequential N | Page right",
                False,
                "first body page not found",
            )

    pdfimages_tool = shutil.which("pdfimages")
    if pdfimages_tool:
        proc = subprocess.run(
            [pdfimages_tool, "-list", str(pdf_path)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        pdf_fig_rows: list[tuple[int, int, int, int]] = []
        if proc.returncode == 0:
            for ln in proc.stdout.splitlines()[2:]:
                cols = ln.split()
                if len(cols) >= 14 and cols[2] == "image":
                    try:
                        w_px, h_px = int(cols[3]), int(cols[4])
                        x_ppi, y_ppi = int(cols[12]), int(cols[13])
                    except ValueError:
                        continue
                    if w_px >= 1500:
                        pdf_fig_rows.append((w_px, h_px, x_ppi, y_ppi))
        pdf_img_failures: list[str] = []
        if len(pdf_fig_rows) != EXPECTED_FIGURES:
            pdf_img_failures.append(f"found {len(pdf_fig_rows)} body figures (expected 11)")
        else:
            for index, (w_px, h_px, x_ppi, y_ppi) in enumerate(pdf_fig_rows, start=1):
                if x_ppi < 295 or y_ppi < 295:
                    pdf_img_failures.append(f"fig{index:02d}: {x_ppi}x{y_ppi} PPI < 295")
                disk_png = find_figure_file(figures_dir, index, ".png")
                if disk_png and disk_png.is_file():
                    ok_p, pw, ph, _phys, _det = png_info(disk_png)
                    if ok_p and ph > 0 and h_px > 0:
                        if abs((w_px / h_px) - (pw / ph)) / (pw / ph) > 0.02:
                            pdf_img_failures.append(
                                f"fig{index:02d}: PDF aspect {w_px}x{h_px} != PNG {pw}x{ph}"
                            )
        audit.check(
            "PDF embeds 11 body figures at >=295 PPI matching audited aspect ratios",
            not pdf_img_failures,
            "11/11 PDF figures bound at 300 PPI"
            if not pdf_img_failures
            else "; ".join(pdf_img_failures[:4]),
        )

        # Bind actual raster content of the 11 PDF body figures to the audited on-disk PNGs
        # so swapped same-aspect figures (e.g. fig03 vs fig05) or stale PDFs fail cleanly.
        raster_failures: list[str] = []
        with tempfile.TemporaryDirectory(prefix="f6-pdfimg-") as td:
            ext = subprocess.run(
                [pdfimages_tool, "-p", str(pdf_path), f"{td}/img"],
                capture_output=True,
                text=True,
                timeout=90,
            )
            if ext.returncode != 0:
                raster_failures.append(f"pdfimages extract failed (exit {ext.returncode})")
            else:
                pdf_rasters: list[tuple[str, int, int, list[float]]] = []
                for p in sorted(Path(td).glob("img-*.p*m")):
                    parsed = _ppm_gray_thumb(p)
                    if parsed and parsed[0] >= 1500:
                        pdf_rasters.append((p.name, parsed[0], parsed[1], parsed[2]))
                if len(pdf_rasters) != EXPECTED_FIGURES:
                    raster_failures.append(
                        f"extracted {len(pdf_rasters)} body rasters (expected 11)"
                    )
                else:
                    for index, (pname, _pw, _ph, pthumb) in enumerate(pdf_rasters, start=1):
                        disk_png = find_figure_file(figures_dir, index, ".png")
                        if not disk_png or not disk_png.is_file():
                            raster_failures.append(f"fig{index:02d}: missing on-disk PNG")
                            continue
                        dthumb = _png_gray_thumb(disk_png)
                        if dthumb is None:
                            raster_failures.append(f"fig{index:02d}: unreadable PNG")
                            continue
                        mae, corr = _thumb_similarity(pthumb, dthumb)
                        if mae > 2.5 or corr < 0.98:
                            raster_failures.append(
                                f"fig{index:02d} ({pname}): raster mismatch (MAE={mae:.2f}, r={corr:.3f})"
                            )
        audit.check(
            "PDF embedded figure rasters match audited on-disk PNG content",
            not raster_failures,
            "11/11 PDF rasters match (MAE<=2.5, r>=0.98)"
            if not raster_failures
            else "; ".join(raster_failures[:4]),
        )


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Audit the F6 final-report submission.")
    parser.add_argument("--report", default=str(DEFAULT_REPORT))
    parser.add_argument("--figures", default=str(DEFAULT_FIGURES))
    parser.add_argument("--docx", default=str(DEFAULT_DOCX))
    parser.add_argument("--pdf", default=str(DEFAULT_PDF))
    parser.add_argument("--facts", default=str(DEFAULT_FACTS))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    report_path = Path(args.report).expanduser()
    figures_dir = Path(args.figures).expanduser()
    docx_path = Path(args.docx).expanduser()
    pdf_path = Path(args.pdf).expanduser()
    facts_path = Path(args.facts).expanduser()

    audit = Audit()
    print("F6 final-report audit")
    print(f"  report : {report_path}")
    print(f"  figures: {figures_dir}")
    print(f"  docx   : {docx_path}")
    print(f"  pdf    : {pdf_path}")
    print(f"  facts  : {facts_path}")

    audit.heading("1. Source and factual inventory")
    if not report_path.is_file():
        audit.check("report.md exists", False, str(report_path))
        return audit.summary()
    report_raw = read_text(report_path)
    front, report_body = parse_front_matter(report_raw)
    title = front.get("title", EXPECTED_TITLE_FALLBACK)
    audit.check("report.md exists", True, f"{report_path.stat().st_size:,} bytes")
    audit.check("YAML front matter has an exact title", bool(front.get("title")), title)

    facts_ok = facts_path.is_file()
    audit.check("verified_facts.json exists", facts_ok, str(facts_path))
    facts: dict = {}
    if facts_ok:
        import json

        try:
            facts = json.loads(read_text(facts_path))
            audit.check("verified_facts.json parses as JSON", isinstance(facts, dict))
        except json.JSONDecodeError as exc:
            audit.check("verified_facts.json parses as JSON", False, str(exc))

    docx_value = docx_text(docx_path) if docx_path.is_file() else ""
    try:
        pdf_value = pdf_text(pdf_path) if pdf_path.is_file() else ""
    except RuntimeError:
        pdf_value = ""

    # Reader-facing Markdown excludes listings/code fences; DOCX/PDF are read
    # as rendered visible text.
    reader_md = strip_comments(strip_fenced_code_and_listings(report_raw))
    jargon_sources: list[tuple[str, str]] = [
        ("report.md", reader_md),
        ("docx", docx_value),
        ("pdf", pdf_value),
    ]
    for pattern in ARCH_SVG_PATTERNS:
        if figures_dir.is_dir():
            for svg in sorted(figures_dir.glob(pattern)):
                jargon_sources.append((svg.name, svg_visible_text(svg)))

    audit.heading("2. Zero internal milestone jargon")
    audit_forbidden(audit, jargon_sources)

    audit.heading("3. No factual drift")
    svg_texts: list[str] = []
    if figures_dir.is_dir():
        for svg in sorted(figures_dir.glob("fig*.svg")):
            svg_texts.append(svg_visible_text(svg))
    combined = "\n".join([reader_md, docx_value, pdf_value, *svg_texts])
    audit_drift(
        audit, combined, "Redis Streams", r"\bRedis(?:\s+\d+(?:\.\d+)*)?\s+Streams\b"
    )
    audit_drift(
        audit, combined, "TypeScript SDK", r"\bTypeScript(?:\s+client)?\s+SDK\b"
    )

    audit.heading("4. Key numerical consistency")
    if facts:
        try:
            specs = build_facts(facts)
            audit_facts(audit, specs, report_raw, docx_value)
            audit_section_consistency(audit, report_raw, docx_path, pdf_value, facts)
        except (KeyError, TypeError, ValueError) as exc:
            audit.check("Fact inventory can be built", False, f"{type(exc).__name__}: {exc}")
    else:
        audit.check("Fact inventory can be built", False, "verified_facts.json missing")

    audit.heading("5. Structural and citation integrity")
    if facts:
        audit_structure(
            audit,
            report_raw,
            report_body,
            figures_dir,
            docx_path,
            pdf_path,
            title,
        )
    else:
        audit.check("Structural audit", False, "verified_facts.json missing")

    return audit.summary()


if __name__ == "__main__":
    raise SystemExit(main())
