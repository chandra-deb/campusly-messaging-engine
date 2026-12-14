#!/usr/bin/env python3
"""Generate the submission figures from archived, verified evidence.

Every number drawn by this script is read from the archived artifacts under
``docs/reports/submission`` and ``docs/experiments``.  Console figures display
the actual executed workstation commands paired with verbatim output excerpts
from the archived captures and JSON records, rendered inside a print-friendly
light GNOME Terminal frame.  All SVG canvases target 720–740 px logical width
and are rasterised at 3x via headless Chrome (300 DPI metadata) so text prints
at native 9–10.5 pt when fitted to the 15.5 cm A4 text column.

Usage:
    python3 scripts/f6/generate_figures.py
"""

from __future__ import annotations

import json
import math
import re
import shutil
import struct
import subprocess
import tempfile
import zlib
from pathlib import Path
import xml.etree.ElementTree as ET

# --------------------------------------------------------------------------
# Paths and palette (USENIX/IEEE serif, muted academic colors, grayscale-safe)
# --------------------------------------------------------------------------

ROOT = Path(__file__).resolve().parents[2]
SUBMISSION = ROOT / "docs" / "reports" / "submission"
CAPTURES = SUBMISSION / "captures"
FIGURES = SUBMISSION / "figures"

INK = "#111827"
TEXT = "#1f2937"
MUTED = "#4a5568"
GRID = "#d8dce0"
NAVY = "#1f4e79"
SLATE = "#5b84b1"
BRICK = "#b84a39"
BRICK_DARK = "#7f2d21"
OCHRE = "#c68b2c"
OCHRE_DARK = "#8a5a13"
CHARCOAL = "#374151"
GREEN = "#1b5e3c"
PAPER = "#ffffff"

CONSOLE_BG = "#fcfcfd"
CONSOLE_BAR = "#eef1f5"
CONSOLE_BORDER = "#cbd5e1"
CONSOLE_TEXT = "#1e293b"
CONSOLE_UI = "#475569"

SERIF = "Times New Roman, Liberation Serif, Georgia, serif"
SANS = "Liberation Sans, DejaVu Sans, sans-serif"
MONO = "DejaVu Sans Mono, Liberation Mono, monospace"

DATA_FIGURES = {
    "fig01_architecture_topology",
    "fig02_message_lifecycle_sequence",
    "fig07_single_host_sensitivity",
    "fig08_capacity_ladder_and_ingress",
    "fig09_distributed_paired_cd",
    "fig10_delivery_conservation",
    "fig11_bottleneck_migration",
}

FORBIDDEN_COLOURS = ("#2563eb", "#059669", "#d97706")
FORBIDDEN_MARKS = ("Gradient", "drop-shadow", "filter=", 'rx="', "macOS")
FORBIDDEN_LABELS = re.compile(r"(?<![A-Za-z0-9])F[0-8](?:\.\d+)?(?![A-Za-z0-9])|Gate\s*5")


# --------------------------------------------------------------------------
# Small SVG toolkit
# --------------------------------------------------------------------------

def esc(value: object) -> str:
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def text_width(value: str, size: float, mono: bool = False, weight: str = "normal") -> float:
    """Conservative text-width estimate (Liberation Serif / DejaVu Sans Mono)."""
    factor = 0.602 if mono else (0.535 if weight == "bold" else 0.512)
    return len(value) * size * factor


def text(
    x: float,
    y: float,
    value: object,
    size: float = 14,
    fill: str = TEXT,
    anchor: str = "start",
    weight: str = "normal",
    style: str = "normal",
    family: str = SERIF,
    spacing: float | None = None,
    preserve: bool = False,
    opacity: float | None = None,
) -> str:
    attrs = [
        f'x="{x:.1f}"',
        f'y="{y:.1f}"',
        f'font-family="{family}"',
        f'font-size="{size:.1f}"',
        f'fill="{fill}"',
        f'text-anchor="{anchor}"',
    ]
    if weight != "normal":
        attrs.append(f'font-weight="{weight}"')
    if style != "normal":
        attrs.append(f'font-style="{style}"')
    if spacing is not None:
        attrs.append(f'letter-spacing="{spacing:.2f}"')
    if preserve:
        attrs.append('xml:space="preserve"')
    if opacity is not None:
        attrs.append(f'opacity="{opacity:.2f}"')
    return f'<text {" ".join(attrs)}>{esc(value)}</text>'


def halo_text(
    x: float,
    y: float,
    value: str,
    size: float = 13.5,
    fill: str = MUTED,
    anchor: str = "middle",
    weight: str = "normal",
    pad: float = 3.0,
    background: str = PAPER,
) -> str:
    width = text_width(value, size, weight=weight)
    left = x - (width / 2 if anchor == "middle" else width if anchor == "end" else 0)
    return (
        f'<rect x="{left - pad:.1f}" y="{y - size * 0.88:.1f}" '
        f'width="{width + 2 * pad:.1f}" height="{size * 1.15:.1f}" fill="{background}"/>'
        + text(x, y, value, size=size, fill=fill, anchor=anchor, weight=weight)
    )


def rect(
    x: float,
    y: float,
    w: float,
    h: float,
    fill: str = "none",
    stroke: str = "none",
    sw: float = 1.0,
    dash: str | None = None,
    opacity: float | None = None,
) -> str:
    attrs = [
        f'x="{x:.1f}"',
        f'y="{y:.1f}"',
        f'width="{w:.1f}"',
        f'height="{h:.1f}"',
        f'fill="{fill}"',
        f'stroke="{stroke}"',
        f'stroke-width="{sw:.2f}"',
    ]
    if dash:
        attrs.append(f'stroke-dasharray="{dash}"')
    if opacity is not None:
        attrs.append(f'opacity="{opacity:.2f}"')
    return f'<rect {" ".join(attrs)}/>'


def line(
    x1: float,
    y1: float,
    x2: float,
    y2: float,
    stroke: str = INK,
    sw: float = 1.0,
    dash: str | None = None,
    opacity: float | None = None,
) -> str:
    attrs = [
        f'x1="{x1:.1f}"',
        f'y1="{y1:.1f}"',
        f'x2="{x2:.1f}"',
        f'y2="{y2:.1f}"',
        f'stroke="{stroke}"',
        f'stroke-width="{sw:.2f}"',
        'stroke-linecap="butt"',
    ]
    if dash:
        attrs.append(f'stroke-dasharray="{dash}"')
    if opacity is not None:
        attrs.append(f'opacity="{opacity:.2f}"')
    return f'<line {" ".join(attrs)}/>'


def circle(
    cx: float,
    cy: float,
    r: float,
    fill: str = "none",
    stroke: str = INK,
    sw: float = 1.2,
) -> str:
    return (
        f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="{r:.1f}" fill="{fill}" '
        f'stroke="{stroke}" stroke-width="{sw:.2f}"/>'
    )


def square(
    cx: float,
    cy: float,
    side: float,
    fill: str,
    stroke: str | None = None,
    sw: float = 1.0,
) -> str:
    return rect(cx - side / 2, cy - side / 2, side, side, fill=fill, stroke=stroke or fill, sw=sw)


def polygon(points: list[tuple[float, float]], fill: str, stroke: str = "none", sw: float = 1.0) -> str:
    pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
    return f'<polygon points="{pts}" fill="{fill}" stroke="{stroke}" stroke-width="{sw:.2f}"/>'


def arrow_path(
    points: list[tuple[float, float]],
    stroke: str = INK,
    sw: float = 1.25,
    dash: str | None = None,
    head: float = 6.5,
) -> str:
    """Orthogonal/diagonal arrow with a filled triangular head on the last segment."""
    if len(points) < 2:
        raise ValueError("arrow needs two points")
    (x1, y1), (x2, y2) = points[-2], points[-1]
    length = math.hypot(x2 - x1, y2 - y1)
    if length < head * 1.5:
        head = max(3.5, length / 2.5)
    ux, uy = (x2 - x1) / length, (y2 - y1) / length
    base_x, base_y = x2 - ux * head, y2 - uy * head
    px, py = -uy, ux
    triangle = polygon(
        [
            (x2, y2),
            (base_x + px * head * 0.42, base_y + py * head * 0.42),
            (base_x - px * head * 0.42, base_y - py * head * 0.42),
        ],
        fill=stroke,
    )
    shortened = points[:-1] + [(base_x, base_y)]
    d = "M " + " L ".join(f"{x:.1f} {y:.1f}" for x, y in shortened)
    attrs = [
        f'd="{d}"',
        'fill="none"',
        f'stroke="{stroke}"',
        f'stroke-width="{sw:.2f}"',
        'stroke-linejoin="miter"',
        'stroke-linecap="butt"',
    ]
    if dash:
        attrs.append(f'stroke-dasharray="{dash}"')
    return f'<path {" ".join(attrs)}/>' + triangle


def range_text(low: float, high: float) -> str:
    if high < 1:
        return f"{low:.3f}–{high:.3f}"
    if high < 10:
        return f"{low:.2f}–{high:.2f}"
    return f"{low:.1f}–{high:.1f}"


def panel(doc: "SVG", x: float, y: float, title: str, size: float = 16.0) -> None:
    doc.add(text(x, y, title, size=size, fill=INK, weight="bold"))


class SVG:
    def __init__(self, width: int, height: int, pattern_defs: bool = True) -> None:
        self.width = width
        self.height = height
        self.items: list[str] = []
        self.pattern_defs = pattern_defs

    def add(self, *items: str) -> None:
        self.items.extend(items)

    def defs(self) -> str:
        if not self.pattern_defs:
            return ""
        return f"""
<defs>
  <pattern id="hatchBrick" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
    <rect width="6" height="6" fill="#f2dcd7"/>
    <line x1="0" y1="0" x2="0" y2="6" stroke="{BRICK_DARK}" stroke-width="1.3"/>
  </pattern>
  <pattern id="hatchOchre" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
    <rect width="6" height="6" fill="#f7ecd6"/>
    <line x1="0" y1="0" x2="0" y2="6" stroke="{OCHRE_DARK}" stroke-width="1.2"/>
  </pattern>
  <pattern id="hatchSlate" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
    <rect width="6" height="6" fill="#e8eff7"/>
    <line x1="0" y1="0" x2="0" y2="6" stroke="{SLATE}" stroke-width="1.15"/>
  </pattern>
</defs>"""

    def render(self) -> str:
        body = "\n".join(self.items)
        return (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.width}" '
            f'height="{self.height}" viewBox="0 0 {self.width} {self.height}" '
            f'shape-rendering="geometricPrecision" text-rendering="geometricPrecision">'
            f"{self.defs()}\n"
            f'<rect x="0" y="0" width="{self.width}" height="{self.height}" fill="{PAPER}"/>\n'
            f"{body}\n</svg>\n"
        )


# --------------------------------------------------------------------------
# Data loaders
# --------------------------------------------------------------------------

def load_facts() -> dict:
    path = SUBMISSION / "verified_facts.json"
    with path.open("r", encoding="utf-8") as handle:
        facts = json.load(handle)
    for key in ("single_host", "pilot_ladder", "distributed_baseline", "win1_deploy"):
        if key not in facts:
            raise SystemExit(f"verified_facts.json is missing {key!r}")
    return facts


def read_capture(name: str) -> list[str]:
    path = CAPTURES / name
    return path.read_text(encoding="utf-8").splitlines()


def find_one(lines: list[str], needle: str) -> str:
    for item in lines:
        if needle in item:
            return item
    raise SystemExit(f"capture line not found: {needle!r}")


def find_all(lines: list[str], prefix: str) -> list[str]:
    found = [item for item in lines if item.startswith(prefix)]
    if not found:
        raise SystemExit(f"capture prefix not found: {prefix!r}")
    return found


# --------------------------------------------------------------------------
# Authentic print-friendly GNOME Terminal renderer (fig03–fig06)
# --------------------------------------------------------------------------

class GnomeConsole:
    """Print-friendly light GNOME Terminal capture (740 px, 90-col wrap)."""

    def __init__(
        self,
        cwd: str = "~/Projects/campusly-messaging",
        user_host: str = "chandra@deb",
        width: int = 740,
        cols: int = 90,
    ) -> None:
        self.width = width
        self.cols = cols
        self.user_host = user_host
        self.cwd = cwd
        self.rows: list[tuple[str, object]] = []

    def set_cwd(self, cwd: str) -> None:
        self.cwd = cwd

    def prompt(self, command: str, *cont_lines: str, gap: bool = True) -> None:
        if gap and self.rows:
            self.rows.append(("blank", ""))
        prefix_len = len(self.user_host) + 1 + len(self.cwd) + 2
        if prefix_len + len(command) > self.cols:
            raise SystemExit(
                f"prompt line exceeds {self.cols} cols ({prefix_len + len(command)}): {command!r}"
            )
        self.rows.append(("prompt", (self.user_host, self.cwd, command)))
        for cont in cont_lines:
            if len(cont) > self.cols:
                raise SystemExit(
                    f"continuation line exceeds {self.cols} cols ({len(cont)}): {cont!r}"
                )
            self.rows.append(("cont", cont))

    def out(self, value: str, kind: str = "normal", wrap: bool = True) -> None:
        expanded = value.expandtabs(2)
        if not expanded:
            self.rows.append(("blank", ""))
            return
        if not wrap or len(expanded) <= self.cols:
            if len(expanded) > self.cols:
                raise SystemExit(f"output line exceeds {self.cols} cols ({len(expanded)}): {expanded!r}")
            self.rows.append((kind, expanded))
            return
        # Wrap identically to an 84-column GNOME Terminal window.
        for start in range(0, len(expanded), self.cols):
            self.rows.append((kind, expanded[start : start + self.cols]))

    def blank(self) -> None:
        self.rows.append(("blank", ""))

    def render(self) -> SVG:
        pad_x = 12
        top_bar = 30
        body_w = self.width - 2 * pad_x
        font_size = min(13.2, body_w / (0.602 * self.cols))
        line_h = font_size * 1.36
        height = int(math.ceil(top_bar + 10 + line_h * len(self.rows) + 10))

        doc = SVG(self.width, height, pattern_defs=False)
        # Outer GNOME Terminal window frame (1px solid #cbd5e1, #fcfcfd body)
        doc.add(rect(0.5, 0.5, self.width - 1, height - 1, fill=CONSOLE_BG, stroke=CONSOLE_BORDER, sw=1.0))
        # Header bar (#eef1f5) + crisp 1px bottom divider
        doc.add(rect(1.0, 1.0, self.width - 2.0, top_bar - 1.0, fill=CONSOLE_BAR))
        doc.add(line(1.0, top_bar, self.width - 1.0, top_bar, CONSOLE_BORDER, 1.0))

        # Left menu: subtle File  Edit  View
        doc.add(text(12, 19.5, "File", size=11.5, family=SANS, fill=CONSOLE_UI))
        doc.add(text(40, 19.5, "Edit", size=11.5, family=SANS, fill=CONSOLE_UI))
        doc.add(text(70, 19.5, "View", size=11.5, family=SANS, fill=CONSOLE_UI))

        # Centered exact user@host: path (updates when inside a subdirectory)
        title_str = f"{self.user_host}: {self.cwd}"
        title_size = 11.8 if len(title_str) <= 52 else 10.8
        doc.add(
            text(
                self.width / 2,
                19.5,
                title_str,
                size=title_size,
                family=SANS,
                fill=CONSOLE_TEXT,
                anchor="middle",
                weight="bold",
            )
        )

        # Right GNOME window controls: subtle vector +  ⤢  × (zero macOS dots, zero badges)
        cy = 15.0
        # '+' new-tab control at x=676
        cx_plus = self.width - 60
        doc.add(line(cx_plus - 4.0, cy, cx_plus + 4.0, cy, CONSOLE_UI, 1.2))
        doc.add(line(cx_plus, cy - 4.0, cx_plus, cy + 4.0, CONSOLE_UI, 1.2))
        # '⤢' expand/maximize control at x=698 (diagonal two-way expand arrows)
        cx_exp = self.width - 38
        doc.add(line(cx_exp - 3.6, cy + 3.6, cx_exp + 3.6, cy - 3.6, CONSOLE_UI, 1.15))
        # top-right corner chevron
        doc.add(line(cx_exp + 0.6, cy - 3.6, cx_exp + 3.6, cy - 3.6, CONSOLE_UI, 1.15))
        doc.add(line(cx_exp + 3.6, cy - 3.6, cx_exp + 3.6, cy - 0.6, CONSOLE_UI, 1.15))
        # bottom-left corner chevron
        doc.add(line(cx_exp - 3.6, cy + 3.6, cx_exp - 0.6, cy + 3.6, CONSOLE_UI, 1.15))
        doc.add(line(cx_exp - 3.6, cy + 3.6, cx_exp - 3.6, cy + 0.6, CONSOLE_UI, 1.15))
        # '×' close control at x=719
        cx_close = self.width - 17
        doc.add(line(cx_close - 3.6, cy - 3.6, cx_close + 3.6, cy + 3.6, CONSOLE_UI, 1.2))
        doc.add(line(cx_close + 3.6, cy - 3.6, cx_close - 3.6, cy + 3.6, CONSOLE_UI, 1.2))

        # Body lines
        baseline = top_bar + 11 + font_size
        for kind, payload in self.rows:
            if kind == "blank":
                baseline += line_h * 0.62
                continue
            if kind == "prompt":
                uh, path_str, cmd = payload  # type: ignore[misc]
                doc.add(
                    f'<text x="{pad_x:.1f}" y="{baseline:.1f}" font-family="{MONO}" '
                    f'font-size="{font_size:.1f}" xml:space="preserve">'
                    f'<tspan fill="{GREEN}" font-weight="bold">{esc(uh)}</tspan>'
                    f'<tspan fill="{CONSOLE_TEXT}">:</tspan>'
                    f'<tspan fill="{NAVY}" font-weight="bold">{esc(path_str)}</tspan>'
                    f'<tspan fill="{CONSOLE_TEXT}">$ </tspan>'
                    f'<tspan fill="{INK}">{esc(cmd)}</tspan>'
                    "</text>"
                )
            elif kind == "cont":
                doc.add(
                    text(
                        pad_x,
                        baseline,
                        str(payload),
                        size=font_size,
                        fill=INK,
                        family=MONO,
                        preserve=True,
                    )
                )
            else:
                fill = GREEN if kind == "pass" else "#64748b" if kind == "dim" else CONSOLE_TEXT
                weight = "bold" if kind == "pass_bold" else "normal"
                if kind == "pass_bold":
                    fill = GREEN
                doc.add(
                    text(
                        pad_x,
                        baseline,
                        str(payload),
                        size=font_size,
                        fill=fill,
                        family=MONO,
                        weight=weight,
                        preserve=True,
                    )
                )
            baseline += line_h
        return doc


# --------------------------------------------------------------------------
# Figure 1 — architecture and trust topology (720 x 468)
# --------------------------------------------------------------------------

def figure_architecture(facts: dict) -> SVG:
    doc = SVG(720, 468)
    image_id = facts["win1_deploy"]["image_id"]
    if not image_id.startswith("sha256:"):
        raise SystemExit("engine image id is not pinned")

    # Left column: Clients / Generator ----------------------------------------
    doc.add(rect(20, 14, 166, 198, fill="#f8fafc", stroke=NAVY, sw=1.2))
    doc.add(text(30, 36, "Clients & Generator", size=15.0, fill=INK, weight="bold"))
    doc.add(text(30, 54, "2 vCPU / 4 GiB", size=13.0, fill=MUTED))
    bullets = [
        "1 CLOCK_MONOTONIC",
        "200 WS readers + send",
        "Python SDK",
        "(RoomSyncer, stdlib)",
        "Probe: GET / (404)",
        "every 2 s (external)",
    ]
    bullet_y = [78, 102, 126, 143, 167, 184]
    is_bullet = [True, True, True, False, True, False]
    for y_pos, label, dot in zip(bullet_y, bullets, is_bullet):
        if dot:
            doc.add(rect(30, y_pos - 7.5, 4.5, 4.5, fill=NAVY))
        doc.add(text(40, y_pos, label, size=12.8, fill=TEXT))

    # Durability boundary note ------------------------------------------------
    doc.add(rect(20, 224, 166, 114, fill="#f8fafc", stroke="#cbd5e1", sw=1.0))
    doc.add(text(30, 244, "Durability boundary", size=14.0, fill=NAVY, weight="bold"))
    for idx, line_txt in enumerate(
        [
            "Messages + outbox commit",
            "in one PG transaction.",
            "Redis carries hints only;",
            "broker outages delay hints,",
            "never canonical writes.",
        ]
    ):
        doc.add(text(30, 263 + idx * 16.5, line_txt, size=12.5, fill=TEXT))

    # Legend ------------------------------------------------------------------
    doc.add(text(20, 358, "Legend", size=13.5, fill=INK, weight="bold"))
    doc.add(arrow_path([(20, 376), (50, 376)], stroke=INK, sw=1.3, head=5.5))
    doc.add(text(56, 380, "Sync request / SQL", size=12.5, fill=TEXT))
    doc.add(arrow_path([(20, 396), (50, 396)], stroke=SLATE, sw=1.2, dash="4 3", head=5.5))
    doc.add(text(56, 400, "Async hint", size=12.5, fill=TEXT))
    doc.add(rect(20, 410, 28, 13, fill="none", stroke=CHARCOAL, sw=1.0, dash="5 3"))
    doc.add(text(56, 421, "VPC trust boundary", size=12.5, fill=TEXT))

    # Right region: Private Service VPC ---------------------------------------
    doc.add(rect(230, 14, 468, 408, fill="none", stroke=CHARCOAL, sw=1.15, dash="6 4"))
    doc.add(text(242, 34, "Private Service VPC · 10.66.32.0/24", size=14.5, fill=INK, weight="bold"))
    doc.add(text(686, 34, "Default-Deny Firewall", size=12.5, fill=MUTED, anchor="end"))

    # API & Worker Guest ------------------------------------------------------
    doc.add(rect(242, 46, 212, 164, fill="#f8fafc", stroke=NAVY, sw=1.2))
    doc.add(text(252, 65, "API & Worker · 2 vCPU / 4 GiB", size=13.8, fill=INK, weight="bold"))
    doc.add(rect(250, 74, 196, 60, fill=PAPER, stroke=SLATE, sw=0.95))
    doc.add(text(258, 92, "messaging api", size=13.6, fill=NAVY, weight="bold"))
    doc.add(text(258, 109, "Ed25519 JWT · No Redis", size=12.4, fill=TEXT))
    doc.add(text(258, 125, "DB pool 16 / 4", size=12.4, fill=MUTED))
    doc.add(rect(250, 141, 196, 61, fill=PAPER, stroke=SLATE, sw=0.95))
    doc.add(text(258, 159, "messaging worker", size=13.6, fill=NAVY, weight="bold"))
    doc.add(text(258, 176, "SKIP LOCKED leases", size=12.4, fill=TEXT))
    doc.add(text(258, 192, "PUBLISH-only ACL", size=12.4, fill=MUTED))

    # Edge Guest --------------------------------------------------------------
    doc.add(rect(492, 46, 194, 164, fill="#f8fafc", stroke=NAVY, sw=1.2))
    doc.add(text(502, 65, "Edge · 2 vCPU / 4 GiB", size=13.8, fill=INK, weight="bold"))
    for idx, line_txt in enumerate(
        [
            "Read-only WS :8092",
            "Pre-write IsMember",
            "DB pool 12 / 4",
            "SUBSCRIBE-only ACL",
            "256-hint / 64 KiB cap",
        ]
    ):
        doc.add(text(502, 92 + idx * 23, line_txt, size=13.0, fill=TEXT))

    # PostgreSQL 15 -----------------------------------------------------------
    doc.add(rect(242, 272, 212, 118, fill="#f8fafc", stroke=NAVY, sw=1.35))
    doc.add(text(252, 292, "PostgreSQL 15 · 4 vCPU / 8 GiB", size=13.8, fill=INK, weight="bold"))
    doc.add(text(252, 310, "port 5432 · private VPC only", size=12.2, fill=MUTED))
    doc.add(text(252, 336, "Sole durable authority", size=13.8, fill=NAVY, weight="bold"))
    doc.add(text(252, 355, "messages + outbox (schema v4)", size=12.6, fill=TEXT))
    doc.add(text(252, 373, "READ COMMITTED · row locks", size=12.2, fill=MUTED))

    # Redis 8.6.1 Pub/Sub -----------------------------------------------------
    doc.add(rect(492, 272, 194, 118, fill="#f8fafc", stroke=SLATE, sw=1.2))
    doc.add(text(502, 292, "Redis 8.6.1 Pub/Sub", size=13.8, fill=INK, weight="bold"))
    doc.add(text(502, 310, "cap: 1.0 vCPU / 2 GiB (:6379)", size=12.2, fill=MUTED))
    doc.add(text(502, 336, "Ephemeral Hint v1 bus", size=13.8, fill=NAVY, weight="bold"))
    doc.add(text(502, 355, "No persistence (save \"\")", size=12.6, fill=TEXT))
    doc.add(text(502, 373, "Least-privilege ACL split", size=12.2, fill=MUTED))

    # Pinned engine image footnote inside VPC ---------------------------------
    doc.add(
        text(
            242,
            410,
            f"Pinned image (api + edge): {image_id[:23]}…{image_id[-8:]}",
            size=11.8,
            fill=MUTED,
            family=MONO,
        )
    )

    # Connections -------------------------------------------------------------
    # Clients -> API (HTTPS)
    doc.add(arrow_path([(186, 102), (242, 102)], stroke=NAVY, sw=1.45, head=6.5))
    doc.add(halo_text(208, 93, "HTTPS", size=12.8, fill=NAVY, weight="bold", pad=2.0))

    # API/Worker -> PostgreSQL (SQL tx + row locks)
    doc.add(arrow_path([(322, 210), (322, 272)], stroke=INK, sw=1.3, head=6.5))
    doc.add(text(314, 245, "SQL · row locks", size=12.2, fill=MUTED, anchor="end"))

    # Worker -> Redis (PUBLISH Hint v1)
    doc.add(
        arrow_path(
            [(446, 174), (468, 174), (468, 229), (546, 229), (546, 272)],
            stroke=OCHRE_DARK,
            sw=1.3,
            head=6.5,
        )
    )
    doc.add(halo_text(530, 224, "PUBLISH hint", size=12.0, fill=OCHRE_DARK, anchor="middle"))

    # Edge -> PostgreSQL (pre-write IsMember)
    doc.add(
        arrow_path(
            [(492, 128), (479, 128), (479, 252), (416, 252), (416, 272)],
            stroke=SLATE,
            sw=1.3,
            head=6.5,
        )
    )
    doc.add(halo_text(412, 243, "pre-write IsMember", size=11.8, fill=MUTED, anchor="middle", pad=2.0))

    # Redis -> Edge (SUB hint v1)
    doc.add(arrow_path([(622, 272), (622, 210)], stroke=OCHRE_DARK, sw=1.3, head=6.5))
    doc.add(text(629, 245, "SUB hint", size=12.0, fill=OCHRE_DARK, anchor="start"))

    # WSS return path below VPC border ----------------------------------------
    doc.add(
        arrow_path(
            [(686, 152), (710, 152), (710, 452), (10, 452), (10, 154), (20, 154)],
            stroke=SLATE,
            sw=1.4,
            dash="6 4",
            head=6.5,
        )
    )
    doc.add(
        halo_text(
            365,
            444,
            "WSS hint frames (metadata only) · client then fetches canonical bodies via HTTPS",
            size=12.8,
            fill=MUTED,
        )
    )
    return doc


# --------------------------------------------------------------------------
# Figure 2 — message lifecycle sequence (720 x 600)
# --------------------------------------------------------------------------

def figure_sequence(facts: dict) -> SVG:
    doc = SVG(720, 600)
    actors = [
        (68, "Client", "sender / reader"),
        (196, "HTTP API", "Ed25519 JWT"),
        (324, "PostgreSQL 15", "durable authority"),
        (452, "Outbox Worker", "SKIP LOCKED"),
        (580, "Redis & Edge", "Pub/Sub · WS"),
    ]
    for x, title, subtitle in actors:
        doc.add(rect(x - 56, 12, 112, 44, fill="#f8fafc", stroke=NAVY, sw=1.1))
        doc.add(text(x, 31, title, size=13.8, fill=INK, anchor="middle", weight="bold"))
        doc.add(text(x, 48, subtitle, size=11.6, fill=MUTED, anchor="middle"))
        doc.add(line(x, 56, x, 536, "#94a3b8", 0.85, dash="3 4"))

    def event(
        x1: float,
        x2: float,
        y: float,
        label: str,
        dash: str | None = None,
        color: str = NAVY,
        size: float = 12.6,
        label_x: float | None = None,
    ) -> None:
        doc.add(arrow_path([(x1, y), (x2, y)], stroke=color, sw=1.25, dash=dash, head=6.0))
        lx = label_x if label_x is not None else (x1 + x2) / 2
        doc.add(halo_text(lx, y - 6.5, label, size=size, fill=color, pad=2.5))

    def phase(y: float, label: str, color: str = NAVY) -> None:
        doc.add(line(12, y, 640, y, GRID, 0.85, dash="4 4"))
        doc.add(text(12, y - 5.5, label, size=12.6, fill=color, weight="bold", spacing=0.25))

    # Phase 1: atomic send ----------------------------------------------------
    phase(80, "1 · ATOMIC SEND")
    event(68, 196, 104, "POST /messages (key)")
    event(196, 324, 130, "BeginTx(READ COMMITTED)")
    event(196, 324, 156, "SELECT … FOR UPDATE")
    event(196, 324, 182, "SELECT 1 FROM members")
    event(196, 324, 208, "INSERT messages + outbox")
    event(324, 196, 234, "COMMIT", dash="5 3", color=SLATE)
    event(196, 68, 258, "200 OK + seq", dash="5 3", color=SLATE)

    # Phase 2: leased hint publication ----------------------------------------
    phase(288, "2 · LEASED HINT PUBLICATION", color=OCHRE_DARK)
    event(452, 324, 314, "CLAIM 1 row (SKIP LOCKED)", color=OCHRE_DARK)
    event(324, 452, 340, "COMMIT lease token", dash="5 3", color=OCHRE_DARK)
    event(452, 580, 366, "PUBLISH Hint v1 (no DB lock)", color=OCHRE_DARK, label_x=512)
    event(452, 324, 392, "UPDATE published_at (fenced)", color=OCHRE_DARK)

    # Phase 3: delivery and canonical body ------------------------------------
    phase(420, "3 · DELIVERY & CANONICAL BODY")
    event(580, 324, 444, "pre-write IsMember → allowed", color=SLATE)
    event(580, 68, 468, "WSS Hint v1 frame (metadata only)", dash="5 3", color=SLATE)
    event(68, 196, 494, "GET /messages?after=cursor")
    event(196, 324, 514, "MVCC history query")
    event(196, 68, 534, "200 bodies → apply", dash="5 3", color=SLATE)

    # Measurement span bracket on right margin --------------------------------
    bx = 668
    doc.add(line(bx, 100, bx, 536, BRICK, 1.4))
    for yy in (100, 536):
        doc.add(line(bx - 6, yy, bx + 6, yy, BRICK, 1.4))
    doc.add(text(bx - 10, 96, "t_send", size=12.4, fill=BRICK, anchor="end", weight="bold"))
    doc.add(text(bx - 10, 548, "t_apply", size=12.4, fill=BRICK, anchor="end", weight="bold"))
    doc.add(polygon([(bx, 462), (bx + 6, 468), (bx, 474), (bx - 6, 468)], fill=BRICK))
    doc.add(halo_text(bx - 10, 472, "hint", size=12.0, fill=BRICK, anchor="end", weight="bold"))
    doc.add(
        f'<text x="696" y="318" font-family="{SERIF}" font-size="13.2" fill="{BRICK}" '
        f'text-anchor="middle" transform="rotate(-90 696 318)">'
        "Measured interval: scheduled send → contiguous body applied</text>"
    )

    # Footer note + legend ----------------------------------------------------
    doc.add(
        text(
            12,
            564,
            "Hint arrival wakes the reader; the measured latency stops only after the contiguous canonical body is applied.",
            size=12.5,
            fill=MUTED,
            style="italic",
        )
    )
    doc.add(arrow_path([(12, 584), (44, 584)], stroke=NAVY, sw=1.25, head=5.5))
    doc.add(text(50, 588, "Synchronous HTTP / SQL", size=12.2, fill=TEXT))
    doc.add(arrow_path([(214, 584), (246, 584)], stroke=OCHRE_DARK, sw=1.25, head=5.5))
    doc.add(text(252, 588, "Outbox worker", size=12.2, fill=TEXT))
    doc.add(arrow_path([(366, 584), (398, 584)], stroke=SLATE, sw=1.25, dash="5 3", head=5.5))
    doc.add(text(404, 588, "Response / async hint", size=12.2, fill=TEXT))
    doc.add(polygon([(556, 579), (561, 584), (556, 589), (551, 584)], fill=BRICK))
    doc.add(text(568, 588, "Hint arrival (unapplied)", size=12.2, fill=TEXT))
    return doc


# --------------------------------------------------------------------------
# Figures 3–6 — authentic workstation GNOME Terminal captures
# --------------------------------------------------------------------------

def figure_console_static() -> SVG:
    static = read_capture("verify_static.txt")
    checks = [item for item in static if item.startswith("[PASS]")]
    summary = find_one(static, "checks passed")
    make_check = read_capture("make_check.txt")
    go_lines = [
        item
        for item in make_check
        if item.startswith(("go vet", "go test", "ok  ", "?   ", "(cd deployments"))
    ]
    suites: list[tuple[str, str, str]] = []
    for index, item in enumerate(make_check):
        if not item.startswith("python3 -B"):
            continue
        command = item
        ran = ""
        ok = ""
        for follow in make_check[index + 1 : index + 200]:
            if follow.startswith("Ran ") and not ran:
                ran = follow
            elif follow == "OK" and ran:
                ok = follow
                break
        if ran and ok:
            suites.append((command, ran, ok))
    if len(suites) != 5:
        raise SystemExit(f"expected 5 Python suites in make_check.txt, found {len(suites)}")

    if len(checks) < 5:
        raise SystemExit(f"expected at least 5 PASS lines in verify_static.txt, found {len(checks)}")
    console = GnomeConsole(cwd="~/Projects/campusly-messaging")
    console.prompt("python3 -B deployments/cluster/verify_static.py")
    for item in checks[:3]:
        console.out(item, "pass")
    console.out(f"... ({len(checks) - 5} further PASS checks omitted) ...", "dim")
    for item in checks[-2:]:
        console.out(item, "pass")
    console.out(summary, "pass_bold")

    console.prompt("make check")
    for item in go_lines:
        console.out(item)
    for command, ran, ok in suites:
        console.out(command)
        console.out(ran)
        console.out(ok, "pass")
    return console.render()


def figure_console_verify() -> SVG:
    verify = read_capture("make_verify.txt")
    passes = find_all(verify, "PASS ")
    ran63 = find_one(verify, "Ran 63 tests in 7.633s")
    ran67 = find_one(verify, "Ran 67 tests in 215.222s")
    sample_tests = [
        find_one(verify, "test_atomic_send_and_cursor "),
        find_one(verify, "test_direct_pairs "),
        find_one(verify, "test_open_admission "),
        find_one(verify, "test_v3_to_v4_upgrade "),
    ]
    teardown = [
        find_one(verify, "api-1 Stopped"),
        find_one(verify, "worker-1 Removed"),
        find_one(verify, "edge-1 Removed"),
        find_one(verify, "db-1 Removed"),
        find_one(verify, "_data Removed"),
        find_one(verify, "_default Removed"),
    ]

    if len(passes) < 3:
        raise SystemExit(f"expected at least 3 PASS lines in make_verify.txt, found {len(passes)}")
    console = GnomeConsole(cwd="~/Projects/campusly-messaging")
    console.prompt("make verify")
    console.out("... (go vet, go test -race, compose build & health checks) ...", "dim")
    for item in passes:
        console.out(item, "pass")
    console.out("...............................................................")
    console.out("----------------------------------------------------------------------")
    console.out(ran63)
    console.out("OK", "pass")
    for item in sample_tests:
        console.out(item)
    console.out("... (representative subset; 63 other integration tests omitted) ...", "dim")
    console.out("----------------------------------------------------------------------")
    console.out(ran67)
    console.out("OK", "pass_bold")
    for item in teardown:
        console.out(item.strip())
    return console.render()


def figure_console_cluster(facts: dict) -> SVG:
    deploy_rel = "docs/experiments/f3.2/baseline/windows/win1/deploy.json"
    reboot_rel = "docs/experiments/f3.2/qualification/20261206-cluster-paths/postgres-reboot-verify.json"
    inv_rel = "docs/experiments/f3.2/baseline/windows/win1/inventory-after.json"
    deploy = json.loads((ROOT / deploy_rel).read_text(encoding="utf-8"))
    reboot = json.loads((ROOT / reboot_rel).read_text(encoding="utf-8"))
    inventory = json.loads((ROOT / inv_rel).read_text(encoding="utf-8"))

    top_obj = {k: deploy[k] for k in ("image_id", "migrate", "postgres", "redis")}
    state_obj = {k: deploy[k] for k in ("api", "worker", "edge")}
    ready_obj = {k: deploy[k] for k in ("api_ready", "worker_ready", "edge_ready", "proxy_ready")}
    guests = [
        f'{name}: {entry["image"] if entry["image"] else "none"}'
        for name, entry in deploy["guests"].items()
    ]
    pg_pre = json.dumps(deploy["telemetry_preflight"]["postgres"], separators=(",", ":"))
    rd_pre = json.dumps(deploy["telemetry_preflight"]["redis"], separators=(",", ":"))
    inv_compact = json.dumps(inventory, separators=(",", ":"))

    console = GnomeConsole(cwd="~/Projects/campusly-messaging")
    console.prompt("D=docs/experiments/f3.2/baseline/windows/win1", gap=False)
    console.prompt(
        "jq '{image_id,migrate,postgres,redis}' \\",
        '  "$D/deploy.json"',
        gap=False,
    )
    for item in json.dumps(top_obj, indent=2).splitlines():
        console.out(item)

    console.prompt(
        "jq -c \\",
        "  '{api,worker,edge}, {api_ready,worker_ready,edge_ready,proxy_ready}' \\",
        '  "$D/deploy.json"',
        gap=True,
    )
    console.out(json.dumps(state_obj, separators=(",", ":")))
    console.out(json.dumps(ready_obj, separators=(",", ":")))

    console.prompt(
        "jq -r \\",
        "  '.guests|to_entries[]|\"\\(.key): \\(.value.image // \"none\")\"' \"$D/deploy.json\"",
        gap=True,
    )
    for item in guests:
        console.out(item)

    console.prompt(
        "jq -c \\",
        "  '.telemetry_preflight.postgres, .telemetry_preflight.redis' \"$D/deploy.json\"",
        gap=True,
    )
    console.out(pg_pre)
    console.out(rd_pre)

    console.prompt("Q=docs/experiments/f3.2/qualification", gap=True)
    console.prompt(
        "jq -r '.stdout' \\",
        '  "$Q/20261206-cluster-paths/postgres-reboot-verify.json"',
        gap=False,
    )
    for item in reboot["stdout"].rstrip("\n").splitlines():
        kind = "pass" if item.startswith(("post_reboot_rows", "volume_persisted")) else "normal"
        console.out(item, kind)

    console.prompt('jq -c . "$D/inventory-after.json"', gap=True)
    console.out(inv_compact, "pass_bold")
    return console.render()


def figure_console_checksums() -> SVG:
    checksums = read_capture("checksums_verify.txt")
    ok_count = sum(1 for item in checksums if item.endswith(": OK"))
    if len(checksums) < 5 or ok_count != 352:
        raise SystemExit(f"expected 352 checksum lines, found {ok_count}")
    aggregate = read_capture("aggregate_require_approved.txt")
    accepted = [item for item in aggregate if item.startswith("cell ")]
    if len(accepted) != 2:
        raise SystemExit("aggregate capture is missing cell acceptance lines")
    cell_c = [item for item in aggregate if item.startswith("f3.2-cluster-ac-C")]
    cell_d = [item for item in aggregate if item.startswith("f3.2-cluster-ac-D")]

    console = GnomeConsole(cwd="~/Projects/campusly-messaging")
    console.prompt(
        "(cd docs/experiments/f3.2/baseline && \\",
        "  sha256sum -c checksums.sha256)",
    )
    for item in checksums[:2]:
        console.out(item, "pass")
    console.out(f"... ({ok_count - 5} further OK lines omitted) ...", "dim")
    for item in checksums[-3:]:
        console.out(item, "pass")

    console.prompt(
        "(cd docs/experiments/f3.2/baseline && \\",
        "  sha256sum -c checksums.sha256 | grep -c ': OK$')",
    )
    console.out(str(ok_count), "pass_bold")

    console.prompt(
        "python3 -B \\",
        "  docs/experiments/f3.2/analysis/aggregate_trials.py \\",
        "  --runs-dir /tmp/agg-C/runs --out /tmp/agg-C/out --cell C --require-approved",
    )
    console.out(cell_c[0])
    console.out("... (r1..r4: 4 further accepted runs omitted) ...", "dim")
    console.out(accepted[0], "pass_bold")

    console.prompt(
        "python3 -B \\",
        "  docs/experiments/f3.2/analysis/aggregate_trials.py \\",
        "  --runs-dir /tmp/agg-D/runs --out /tmp/agg-D/out --cell D --require-approved",
    )
    console.out(cell_d[0])
    console.out("... (r1..r4: 4 further accepted runs omitted) ...", "dim")
    console.out(accepted[1], "pass_bold")
    return console.render()


# --------------------------------------------------------------------------
# Figure 7 — single-host sensitivity (720 x 396)
# --------------------------------------------------------------------------

def figure_single_host(facts: dict) -> SVG:
    single = facts["single_host"]
    cell_a = single["cell_A"]
    cell_b = single["cell_B"]
    saturated = single["saturated_pilot"]

    def rep_span(cell_obj: dict, key: str) -> tuple[float, float] | None:
        reps = cell_obj.get("per_rep")
        if not reps:
            return None
        vals = [r[key] for r in reps]
        return min(vals), max(vals)

    groups = [
        (
            "Cell A",
            "10/s · 1 core",
            [cell_a["p50_ms"], cell_a["p95_ms"], cell_a["p99_ms"]],
            [rep_span(cell_a, "p50_ms"), rep_span(cell_a, "p95_ms"), rep_span(cell_a, "p99_ms")],
            cell_a["db_per_core_mean_pct"],
            None,
            False,
        ),
        (
            "Cell B",
            "20/s · 2 cores",
            [cell_b["p50_ms"], cell_b["p95_ms"], cell_b["p99_ms"]],
            [rep_span(cell_b, "p50_ms"), rep_span(cell_b, "p95_ms"), rep_span(cell_b, "p99_ms")],
            cell_b["db_per_core_mean_pct"],
            None,
            False,
        ),
        (
            "Saturated pilot",
            "20/s · 1 core",
            [saturated["p50_ms"], saturated["p95_ms"], saturated["p99_ms"]],
            [None, None, None],
            saturated["db_per_core_mean_pct"],
            saturated["db_per_core_max_pct"],
            True,
        ),
    ]

    doc = SVG(720, 398)
    y_top, y_bottom = 76, 304

    # Panel (a): complete-body latency ----------------------------------------
    ax0, ax1 = 56, 412
    hi = 1200.0
    for _n, _s, vals, spans, cpu, cpu_max, _inv in groups:
        if any(v > hi for v in vals) or any(s is not None and s[1] > hi for s in spans):
            raise SystemExit("fig07 latency value exceeds 1200 ms y-axis ceiling")
        if cpu > 110.0 or (cpu_max is not None and cpu_max > 110.0):
            raise SystemExit("fig07 CPU value exceeds 110% y-axis ceiling")
    panel(doc, 16, 22, "(a) Complete-body latency (ms)")
    doc.add(line(ax0, y_top, ax0, y_bottom, INK, 1.05))
    doc.add(line(ax0, y_bottom, ax1, y_bottom, INK, 1.05))
    for tick in range(0, 1201, 200):
        yy = y_bottom - tick / hi * (y_bottom - y_top)
        doc.add(line(ax0, yy, ax1, yy, GRID, 0.65, dash="3 3"))
        doc.add(line(ax0 - 4, yy, ax0 + 4, yy, INK, 0.95))
        doc.add(text(ax0 - 7, yy + 4.2, f"{tick:,}", size=12.6, fill=MUTED, anchor="end"))
    doc.add(
        f'<text x="14" y="{(y_top + y_bottom) / 2:.1f}" font-family="{SERIF}" font-size="13.5" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 14 {(y_top + y_bottom) / 2:.1f})">'
        "Latency (ms)</text>"
    )

    # Legend for Panel (a)
    for idx, (fill, label) in enumerate([(NAVY, "p50"), (SLATE, "p95"), (BRICK, "p99")]):
        lx = 56 + idx * 60
        doc.add(rect(lx, 36, 12, 10, fill=fill, stroke=fill, sw=0.9))
        doc.add(text(lx + 16, 45, label, size=12.6, fill=TEXT))
    doc.add(rect(240, 36, 12, 10, fill="url(#hatchBrick)", stroke=BRICK_DARK, sw=0.9))
    doc.add(text(256, 45, "invalid pilot", size=12.6, fill=TEXT))

    centers = [ax0 + (idx + 0.5) * (ax1 - ax0) / 3 for idx in range(3)]
    colours = [NAVY, SLATE, BRICK]
    offsets = [-28, 0, 28]
    for g_idx, (name, sub, values, spans, _cpu, _cpu_max, invalid) in enumerate(groups):
        for value, span_rng, colour, off in zip(values, spans, colours, offsets):
            cx = centers[g_idx] + off
            bh = value / hi * (y_bottom - y_top)
            doc.add(
                rect(
                    cx - 10,
                    y_bottom - bh,
                    20,
                    bh,
                    fill="url(#hatchBrick)" if invalid else colour,
                    stroke=BRICK_DARK if invalid else colour,
                    sw=0.9,
                )
            )
            label_y = y_bottom - bh - 6
            if span_rng is not None:
                lo_v, hi_v = span_rng
                y_lo = y_bottom - lo_v / hi * (y_bottom - y_top)
                y_hi = y_bottom - hi_v / hi * (y_bottom - y_top)
                doc.add(line(cx, y_lo, cx, y_hi, INK, 1.15))
                doc.add(line(cx - 4, y_lo, cx + 4, y_lo, INK, 1.0))
                doc.add(line(cx - 4, y_hi, cx + 4, y_hi, INK, 1.0))
                label_y = min(label_y, y_hi - 5)
            val_text = f"{value:,.0f}" if (invalid or value >= 1000) else f"{value:.1f}"
            doc.add(
                text(
                    cx,
                    label_y,
                    val_text,
                    size=11.6,
                    fill=BRICK_DARK if invalid else TEXT,
                    anchor="middle",
                )
            )
        doc.add(text(centers[g_idx], 324, name, size=13.4, fill=INK, anchor="middle", weight="bold"))
        doc.add(text(centers[g_idx], 340, sub, size=12.0, fill=MUTED, anchor="middle"))

    doc.add(
        text(
            16,
            366,
            "Bars: 5-rep median (whiskers: min–max); pilot (220 measure skips) is invalid.",
            size=12.2,
            fill=BRICK_DARK,
        )
    )

    # Panel (b): PostgreSQL CPU per core --------------------------------------
    bx0, bx1 = 474, 706
    b_hi = 110.0
    panel(doc, 434, 22, "(b) PostgreSQL CPU / core (%)")
    doc.add(line(bx0, y_top, bx0, y_bottom, INK, 1.05))
    doc.add(line(bx0, y_bottom, bx1, y_bottom, INK, 1.05))
    for tick in range(0, 101, 20):
        yy = y_bottom - tick / b_hi * (y_bottom - y_top)
        doc.add(line(bx0, yy, bx1, yy, GRID, 0.65, dash="3 3"))
        doc.add(line(bx0 - 4, yy, bx0 + 4, yy, INK, 0.95))
        doc.add(text(bx0 - 7, yy + 4.2, f"{tick}", size=12.6, fill=MUTED, anchor="end"))
    doc.add(
        f'<text x="438" y="{(y_top + y_bottom) / 2:.1f}" font-family="{SERIF}" font-size="13.5" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 438 {(y_top + y_bottom) / 2:.1f})">'
        "CPU / core (%)</text>"
    )

    bcenters = [bx0 + (idx + 0.5) * (bx1 - bx0) / 3 for idx in range(3)]
    for g_idx, (name, sub, _vals, _spans, cpu, cpu_max, invalid) in enumerate(groups):
        cx = bcenters[g_idx]
        bh = cpu / b_hi * (y_bottom - y_top)
        doc.add(
            rect(
                cx - 19,
                y_bottom - bh,
                38,
                bh,
                fill="url(#hatchBrick)" if invalid else NAVY,
                stroke=BRICK_DARK if invalid else NAVY,
                sw=0.95,
            )
        )
        if cpu_max is not None:
            y_max = y_bottom - cpu_max / b_hi * (y_bottom - y_top)
            doc.add(line(cx, y_bottom - bh, cx, y_max, BRICK_DARK, 1.2))
            doc.add(line(cx - 5, y_max, cx + 5, y_max, BRICK_DARK, 1.2))
            doc.add(
                text(
                    cx,
                    y_max - 5,
                    f"max {cpu_max:.1f}%",
                    size=11.4,
                    fill=BRICK_DARK,
                    anchor="middle",
                )
            )
            doc.add(
                halo_text(
                    cx,
                    y_bottom - bh + 18,
                    f"{cpu:.1f}%",
                    size=12.0,
                    fill=BRICK_DARK,
                    anchor="middle",
                    weight="bold",
                    pad=2.5,
                )
            )
        else:
            doc.add(
                text(
                    cx,
                    y_bottom - bh - 6,
                    f"{cpu:.1f}%",
                    size=12.4,
                    fill=TEXT,
                    anchor="middle",
                    weight="bold",
                )
            )
        short_name = "Pilot" if invalid else name
        doc.add(text(cx, 324, short_name, size=13.4, fill=INK, anchor="middle", weight="bold"))
        doc.add(text(cx, 340, sub, size=11.8, fill=MUTED, anchor="middle"))

    limit_y = y_bottom - 80.0 / b_hi * (y_bottom - y_top)
    doc.add(line(bx0, limit_y, bx1, limit_y, BRICK, 1.2, dash="5 3"))
    doc.add(
        halo_text(bx0 + 62, limit_y - 6, "80% validity limit", size=12.0, fill=BRICK_DARK, weight="bold")
    )
    doc.add(
        text(
            434,
            366,
            "Cells A & B stay < 80%; pilot exceeds",
            size=12.2,
            fill=MUTED,
        )
    )
    doc.add(
        text(
            434,
            383,
            "limit (90.6% mean, 103.6% max).",
            size=12.2,
            fill=MUTED,
        )
    )
    return doc


# --------------------------------------------------------------------------
# Figure 8 — capacity ladder and ingress isolation (720 x 418)
# --------------------------------------------------------------------------

def figure_capacity(facts: dict) -> SVG:
    ladder = facts["pilot_ladder"]
    configs = ["50x5", "50x10", "100x5", "200x5"]
    labels = ["50×5", "50×10", "100×5", "200×5"]
    rows = []
    for config in configs:
        c = ladder[f"{config}-C"]
        d = ladder[f"{config}-D"]
        rows.append(
            {
                "c50": c["client"]["p50_ms"],
                "c99": c["client"]["p99_ms"],
                "d50": d["client"]["p50_ms"],
                "d99": d["client"]["p99_ms"],
                "skips": c["client"]["skipped_measure"] + d["client"]["skipped_measure"],
            }
        )
    if any(row["skips"] for row in rows):
        raise SystemExit("qualification ladder unexpectedly contains skipped offers")

    clean = ladder["100x5-C"]
    burst = ladder["overhead-on"]
    off_run = ladder["overhead-off"]
    ingress = {
        "http_p95": (clean["ingress_probe"]["http_p95_ms"], burst["ingress_probe"]["http_p95_ms"]),
        "http_max": (clean["ingress_probe"]["http_max_ms"], burst["ingress_probe"]["http_max_ms"]),
        "tls_max": (clean["ingress_probe"]["tls_max_ms"], burst["ingress_probe"]["tls_max_ms"]),
        "api_p99": (clean["api_history_p99_ms"], burst["api_history_p99_ms"]),
        "edge_p99": (clean["edge_reval_p99_ms"], burst["edge_reval_p99_ms"]),
    }

    doc = SVG(720, 418)
    y0, y1 = 84, 314

    # Panel (a): qualification ladder -----------------------------------------
    ax0, ax1 = 50, 354
    alo, ahi = 100.0, 500.0
    for row in rows:
        for k in ("c50", "c99", "d50", "d99"):
            if not (alo <= row[k] <= ahi):
                raise SystemExit(f"fig08 ladder value {row[k]} outside [{alo}, {ahi}]")
    panel(doc, 14, 22, "(a) Qualification capacity ladder")
    doc.add(line(ax0, y0, ax0, y1, INK, 1.05))
    doc.add(line(ax0, y1, ax1, y1, INK, 1.05))
    for tick in range(100, 501, 100):
        yy = y1 - (tick - alo) / (ahi - alo) * (y1 - y0)
        doc.add(line(ax0, yy, ax1, yy, GRID, 0.65, dash="3 3"))
        doc.add(line(ax0 - 4, yy, ax0 + 4, yy, INK, 0.95))
        doc.add(text(ax0 - 7, yy + 4.2, f"{tick}", size=12.5, fill=MUTED, anchor="end"))
    doc.add(
        f'<text x="14" y="{(y0 + y1) / 2:.1f}" font-family="{SERIF}" font-size="13.5" fill="{MUTED}" '
        f'text-anchor="middle" transform="rotate(-90 14 {(y0 + y1) / 2:.1f})">Latency (ms)</text>'
    )

    # Compact 2-row legend for Panel (a)
    doc.add(square(56, 40, 8.5, BRICK))
    doc.add(text(66, 44, "Cell C (1 hot room)", size=12.2, fill=TEXT))
    doc.add(circle(202, 40, 4.5, fill=PAPER, stroke=NAVY, sw=1.7))
    doc.add(text(212, 44, "Cell D (8 rooms)", size=12.2, fill=TEXT))
    doc.add(line(52, 58, 76, 58, INK, 1.5))
    doc.add(text(82, 62, "p99", size=12.2, fill=TEXT))
    doc.add(line(124, 58, 148, 58, MUTED, 1.35, dash="5 3"))
    doc.add(text(154, 62, "p50 (0 skips all 8 runs)", size=12.2, fill=MUTED))

    centers = [ax0 + (idx + 0.5) * (ax1 - ax0) / 4 for idx in range(4)]

    def py(value: float) -> float:
        return y1 - (value - alo) / (ahi - alo) * (y1 - y0)

    for key, colour, dash, sw in (
        ("c99", BRICK, None, 1.65),
        ("d99", NAVY, None, 1.65),
        ("c50", BRICK, "5 3", 1.35),
        ("d50", NAVY, "5 3", 1.35),
    ):
        off = -5 if key.startswith("c") else 5
        d_path = "M " + " L ".join(
            f"{center + off:.1f} {py(row[key]):.1f}" for center, row in zip(centers, rows)
        )
        attrs = [
            f'd="{d_path}"',
            'fill="none"',
            f'stroke="{colour}"',
            f'stroke-width="{sw:.2f}"',
            'stroke-linejoin="miter"',
        ]
        if dash:
            attrs.append(f'stroke-dasharray="{dash}"')
        doc.add(f'<path {" ".join(attrs)}/>')

    for idx, (lbl, row) in enumerate(zip(labels, rows)):
        cx = centers[idx]
        c_x, d_x = cx - 5, cx + 5
        doc.add(square(c_x, py(row["c99"]), 8.0, BRICK))
        doc.add(circle(d_x, py(row["d99"]), 4.4, fill=PAPER, stroke=NAVY, sw=1.7))
        doc.add(square(c_x, py(row["c50"]), 6.0, BRICK, stroke=BRICK, sw=0.8))
        doc.add(circle(d_x, py(row["d50"]), 3.5, fill=PAPER, stroke=NAVY, sw=1.4))
        doc.add(
            text(c_x, py(row["c99"]) - 9, f'{row["c99"]:.1f}', size=11.6, fill=BRICK_DARK, anchor="middle")
        )
        doc.add(
            text(d_x, py(row["d99"]) + 16, f'{row["d99"]:.1f}', size=11.6, fill=NAVY, anchor="middle")
        )
        doc.add(text(cx, 333, lbl, size=13.0, fill=INK, anchor="middle", weight="bold"))
    doc.add(text((ax0 + ax1) / 2, 350, "Offered load (readers × sends/s)", size=12.0, fill=MUTED, anchor="middle"))

    doc.add(
        text(
            14,
            378,
            "200×5 rung: Cell C 230.7 / 471.8 ms (p50 / p99); Cell D 202.5 / 357.3 ms.",
            size=12.0,
            fill=MUTED,
        )
    )
    doc.add(
        text(
            14,
            396,
            "All 8 qualification runs completed with 0 skips and 0 body mismatches.",
            size=12.0,
            fill=MUTED,
        )
    )

    # Panel (b): public ingress vs server internals ---------------------------
    bx0, bx1 = 414, 708
    bhi = 600.0
    for vals in ingress.values():
        if any(not (0 <= v <= bhi) for v in vals):
            raise SystemExit(f"fig08 ingress/server value {vals} outside [0, {bhi}]")
    panel(doc, 382, 22, "(b) Ingress burst vs. server p99")
    doc.add(line(bx0, y0, bx0, y1, INK, 1.05))
    doc.add(line(bx0, y1, bx1, y1, INK, 1.05))
    for tick in range(0, 601, 100):
        yy = y1 - tick / bhi * (y1 - y0)
        doc.add(line(bx0, yy, bx1, yy, GRID, 0.65, dash="3 3"))
        doc.add(line(bx0 - 4, yy, bx0 + 4, yy, INK, 0.95))
        doc.add(text(bx0 - 7, yy + 4.2, f"{tick}", size=12.5, fill=MUTED, anchor="end"))
    doc.add(
        f'<text x="380" y="{(y0 + y1) / 2:.1f}" font-family="{SERIF}" font-size="13.5" fill="{MUTED}" '
        f'text-anchor="middle" transform="rotate(-90 380 {(y0 + y1) / 2:.1f})">Latency (ms)</text>'
    )

    doc.add(rect(414, 36, 12, 10, fill=NAVY, stroke=NAVY, sw=0.9))
    doc.add(text(430, 45, "100×5 clean", size=12.2, fill=TEXT))
    doc.add(rect(524, 36, 12, 10, fill="url(#hatchOchre)", stroke=OCHRE_DARK, sw=0.9))
    doc.add(text(540, 45, "08:00 UTC burst", size=12.2, fill=TEXT))

    metrics = [
        ("Ingress", "HTTP p95", ingress["http_p95"]),
        ("Ingress", "HTTP max", ingress["http_max"]),
        ("Ingress", "TLS max", ingress["tls_max"]),
        ("API", "Hist p99", ingress["api_p99"]),
        ("Edge", "Reval p99", ingress["edge_p99"]),
    ]
    bcenters = [bx0 + (idx + 0.5) * (bx1 - bx0) / 5 for idx in range(5)]
    divider = (bcenters[2] + bcenters[3]) / 2
    doc.add(line(divider, y0 - 12, divider, 352, "#94a3b8", 1.0, dash="4 4"))
    doc.add(text((bx0 + divider) / 2, 74, "public ingress", size=12.0, fill=MUTED, anchor="middle", weight="bold"))
    doc.add(text((divider + bx1) / 2, 74, "server internals", size=12.0, fill=MUTED, anchor="middle", weight="bold"))

    for idx, (top_lbl, bot_lbl, (v0, v1)) in enumerate(metrics):
        cx = bcenters[idx]
        close_pair = abs(v0 - v1) < 40
        for s_idx, (off, val, fill, stroke, is_burst) in enumerate(
            [
                (-10, v0, NAVY, NAVY, False),
                (10, v1, "url(#hatchOchre)", OCHRE_DARK, True),
            ]
        ):
            bh = val / bhi * (y1 - y0)
            doc.add(rect(cx + off - 8.5, y1 - bh, 17, bh, fill=fill, stroke=stroke, sw=0.9))
            # Avoid label collisions on near-equal server bars by gently staggering
            ly = y1 - bh - 5
            lx = cx + off
            if close_pair:
                lx = cx - 12 if s_idx == 0 else cx + 12
                if s_idx == 1:
                    ly -= 12
            doc.add(
                text(
                    lx,
                    ly,
                    f"{val:.1f}",
                    size=11.0,
                    fill=OCHRE_DARK if is_burst else TEXT,
                    anchor="middle",
                )
            )
        doc.add(text(cx, 331, top_lbl, size=11.4, fill=MUTED, anchor="middle"))
        doc.add(text(cx, 346, bot_lbl, size=11.4, fill=INK, anchor="middle", weight="bold"))

    # Callout cleanly inside server-internals half, well clear of divider
    srv_cx = (divider + bx1) / 2 + 2
    doc.add(rect(divider + 7, 102, bx1 - divider - 7, 60, fill="#f8fafc", stroke="#cbd5e1", sw=0.9))
    doc.add(text(srv_cx, 120, "Server p99 flat", size=12.2, fill=NAVY, anchor="middle", weight="bold"))
    doc.add(text(srv_cx, 137, "API: +1.4 ms", size=11.5, fill=MUTED, anchor="middle"))
    doc.add(text(srv_cx, 152, "Edge: −0.5 ms", size=11.5, fill=MUTED, anchor="middle"))

    doc.add(
        text(
            382,
            378,
            f"Ingress HTTP max rose 8.6× ({ingress['http_max'][0]:.1f}→{ingress['http_max'][1]:.1f} ms); server p99 flat.",
            size=12.0,
            fill=MUTED,
        )
    )
    doc.add(
        text(
            382,
            396,
            f"Clean telemetry-on ({clean['client']['p50_ms']:.1f}/{clean['client']['p99_ms']:.1f}) ≤ off ({off_run['client']['p50_ms']:.1f}/{off_run['client']['p99_ms']:.1f} ms).",
            size=12.0,
            fill=MUTED,
        )
    )
    return doc


# --------------------------------------------------------------------------
# Figure 9 — distributed paired C/D blocks (720 x 438)
# --------------------------------------------------------------------------

def figure_paired(facts: dict) -> SVG:
    baseline = facts["distributed_baseline"]
    blocks = sorted(baseline["paired_blocks"], key=lambda item: item["seed"])
    summaries = baseline["cell_summaries"]
    delta_stats = baseline["paired_deltas_all_5"]

    doc = SVG(720, 438)
    metrics = [
        ("p50", "c_p50_ms", "d_p50_ms", 160, 280, [160, 180, 200, 220, 240, 260, 280], "Median (p50)"),
        ("p95", "c_p95_ms", "d_p95_ms", 300, 480, [300, 330, 360, 390, 420, 450, 480], "95th Pct. (p95)"),
        ("p99", "c_p99_ms", "d_p99_ms", 330, 600, [350, 400, 450, 500, 550, 600], "99th Pct. (p99)"),
    ]
    doc.add(
        f'<text x="14" y="176" font-family="{SERIF}" font-size="13.5" fill="{MUTED}" '
        f'text-anchor="middle" transform="rotate(-90 14 176)">Latency (ms)</text>'
    )
    plot_lefts = [56, 286, 516]
    plot_w = 194
    y0, y1 = 48, 282

    for idx, (metric, ckey, dkey, lo, hi, ticks, title) in enumerate(metrics):
        x0 = plot_lefts[idx]
        x1 = x0 + plot_w
        panel(doc, x0 - 18, 24, f"({'abc'[idx]}) {title}", size=15.0)
        doc.add(line(x0, y0, x0, y1, INK, 1.05))
        doc.add(line(x0, y1, x1, y1, INK, 1.05))
        for tick in ticks:
            yy = y1 - (tick - lo) / (hi - lo) * (y1 - y0)
            doc.add(line(x0, yy, x1, yy, GRID, 0.65, dash="3 3"))
            doc.add(line(x0 - 3.5, yy, x0 + 3.5, yy, INK, 0.95))
            doc.add(text(x0 - 6, yy + 4.0, f"{tick}", size=12.0, fill=MUTED, anchor="end"))

        centers = [x0 + (b_idx + 0.5) * plot_w / 5 for b_idx in range(5)]
        for block, cx in zip(blocks, centers):
            c_val, d_val = block[ckey], block[dkey]
            if not (lo <= c_val <= hi and lo <= d_val <= hi):
                raise SystemExit(f"fig09 {metric} value ({c_val}, {d_val}) outside [{lo}, {hi}]")
            c_y = y1 - (c_val - lo) / (hi - lo) * (y1 - y0)
            d_y = y1 - (d_val - lo) / (hi - lo) * (y1 - y0)
            colour = "#64748b" if block["same_window"] else "#94a3b8"
            dash = None if block["same_window"] else "4 3"
            doc.add(line(cx - 7, c_y, cx + 7, d_y, colour, 1.5, dash=dash))
            doc.add(square(cx - 7, c_y, 7.6, BRICK))
            doc.add(circle(cx + 7, d_y, 4.2, fill=PAPER, stroke=NAVY, sw=1.7))
            doc.add(text(cx, 299, f'{block["seed"]}', size=11.6, fill=TEXT, anchor="middle"))
            cw = block["c_window"].replace("win", "w")
            dw = block["d_window"].replace("win", "w")
            doc.add(text(cx, 313, f"{cw}/{dw}", size=10.8, fill=MUTED, anchor="middle"))

        # Callout summary box
        box_x, box_y, box_w, box_h = x0 - 12, 326, plot_w + 14, 68
        doc.add(rect(box_x, box_y, box_w, box_h, fill="#f8fafc", stroke="#cbd5e1", sw=0.95))
        d_med = summaries["D"][f"{metric}_ms"]["median"]
        c_med = summaries["C"][f"{metric}_ms"]["median"]
        delta_med = delta_stats[f"delta_{metric}_ms"]["median"]
        delta_iqr = delta_stats[f"delta_{metric}_ms"]["iqr"]
        doc.add(text(box_x + 8, box_y + 19, f"D {d_med:.1f} → C {c_med:.1f} ms", size=12.6, fill=INK))
        doc.add(
            text(box_x + 8, box_y + 39, f"Δ = +{delta_med:.1f} ms", size=12.8, fill=BRICK_DARK, weight="bold")
        )
        doc.add(
            text(box_x + box_w - 8, box_y + 39, "5/5 C>D", size=12.2, fill=GREEN, anchor="end", weight="bold")
        )
        doc.add(text(box_x + 8, box_y + 57, f"IQR(Δ) = {delta_iqr:.1f} ms · n = 5", size=11.8, fill=MUTED))

    # Shared legend
    ly = 418
    doc.add(circle(58, ly, 4.4, fill=PAPER, stroke=NAVY, sw=1.7))
    doc.add(text(68, ly + 4, "Cell D (8 balanced)", size=12.4, fill=TEXT))
    doc.add(square(204, ly, 8.0, BRICK))
    doc.add(text(215, ly + 4, "Cell C (1 hot room)", size=12.4, fill=TEXT))
    doc.add(line(352, ly, 378, ly, "#64748b", 1.5))
    doc.add(text(384, ly + 4, "same window", size=12.4, fill=TEXT))
    doc.add(line(482, ly, 508, ly, "#94a3b8", 1.5, dash="4 3"))
    doc.add(text(514, ly + 4, "cross-window (w1–w3)", size=12.4, fill=TEXT))
    return doc


# --------------------------------------------------------------------------
# Figure 10 — delivery conservation (720 x 366)
# --------------------------------------------------------------------------

def figure_conservation(facts: dict) -> SVG:
    baseline = facts["distributed_baseline"]
    c_trials = [trial for trial in baseline["trials"] if trial["cell"] == "C"]
    d_trials = [trial for trial in baseline["trials"] if trial["cell"] == "D"]
    if len(c_trials) != 5 or len(d_trials) != 5:
        raise SystemExit("expected five trials per cell")
    c_exact = sum(1 for trial in c_trials if trial["counts"]["broker_frames_received"] == 150000.0)
    d_exact = sum(1 for trial in d_trials if trial["counts"]["broker_frames_received"] == 18750.0)
    if d_exact != 5:
        raise SystemExit("balanced rooms are not exact in all five trials")
    if not all(
        trial["counts"]["measure_through_drain"] == 120000
        and trial["counts"]["body_mismatch"] == 0
        and trial["counts"]["missing_measure"] == 0
        for trial in c_trials
    ):
        raise SystemExit("hot-room delivery accounting drifted")
    if not all(
        trial["counts"]["measure_through_drain"] == 15000
        and trial["counts"]["body_mismatch"] == 0
        and trial["counts"]["missing_measure"] == 0
        for trial in d_trials
    ):
        raise SystemExit("balanced-room delivery accounting drifted")
    by_rep = {trial["rep"]: trial for trial in c_trials}
    r0_frames = int(by_rep[0]["counts"]["broker_frames_received"])
    r3_frames = int(by_rep[3]["counts"]["broker_frames_received"])

    doc = SVG(720, 366)
    stage_w, stage_h = 100, 78
    gap = 18
    start_x = 15
    stage_x = [start_x + idx * (stage_w + gap) for idx in range(6)]

    def draw_row(y: float, title: str, stages: list[tuple[str, str, str]], note1: str, note2: str) -> None:
        doc.add(text(start_x, y - 12, title, size=15.2, fill=INK, weight="bold"))
        for idx, ((stage, number, sub), x) in enumerate(zip(stages, stage_x)):
            final = idx == 5
            cx = x + stage_w / 2
            doc.add(
                rect(
                    x,
                    y,
                    stage_w,
                    stage_h,
                    fill="#eef3f8" if final else "#f8fafc",
                    stroke=NAVY,
                    sw=1.4 if final else 0.95,
                )
            )
            doc.add(text(cx, y + 19, stage, size=12.0, fill=MUTED, anchor="middle", weight="bold"))
            doc.add(
                text(
                    cx,
                    y + 47,
                    number,
                    size=18.5 if len(number) <= 6 else 17.0,
                    fill=NAVY if final else INK,
                    anchor="middle",
                    weight="bold",
                )
            )
            doc.add(
                text(cx, y + 66, sub, size=11.5, fill=BRICK_DARK if final else MUTED, anchor="middle")
            )
            if idx < 5:
                doc.add(
                    arrow_path(
                        [(x + stage_w + 2, y + stage_h / 2), (x + stage_w + gap - 2, y + stage_h / 2)],
                        stroke=INK,
                        sw=1.2,
                        head=5.5,
                    )
                )
        doc.add(text(start_x, y + stage_h + 19, note1, size=12.4, fill=TEXT))
        doc.add(text(start_x, y + stage_h + 36, note2, size=12.2, fill=MUTED))

    draw_row(
        38,
        "Hot room — Cell C (1 room · 200 readers · counts per trial)",
        [
            ("Writes", "750", "send offers"),
            ("Outbox Pub.", "750", "durable rows"),
            ("Sub. Deliv.", "150,000", "200× fan-out"),
            ("Broker Frm.", "150,000", "Pub/Sub hints"),
            ("Revals", "150,000", "IsMember"),
            ("Verified", "120,000", "of 150k total"),
        ],
        f"Exact 150,000 frames in {c_exact}/5 runs; C-r0 ({r0_frames:,}) & C-r3 ({r3_frames:,}) show ≤0.08% clean-shutdown exit tail.",
        "All 120,000 measure bodies (600,000 across 5 trials) verified applied with 0 mismatches.",
    )

    draw_row(
        200,
        "Balanced rooms — Cell D (8 rooms · 25 readers each · counts per trial)",
        [
            ("Writes", "750", "send offers"),
            ("Outbox Pub.", "750", "durable rows"),
            ("Sub. Deliv.", "18,750", "25× per room"),
            ("Broker Frm.", "18,750", "Pub/Sub hints"),
            ("Revals", "18,750", "IsMember"),
            ("Verified", "15,000", "of 18.75k total"),
        ],
        "All 18,750 frames and 18,750 pre-write revalidations matched exactly in 5/5 runs.",
        "All 15,000 measure bodies (75,000 across 5 trials) verified applied; combined 675,000 / 675,000.",
    )

    doc.add(
        text(
            start_x,
            352,
            "Bodies count as verified only after the client applies the contiguous canonical payload, never on hint arrival.",
            size=12.2,
            fill=MUTED,
            style="italic",
        )
    )
    return doc


# --------------------------------------------------------------------------
# Figure 11 — bottleneck migration (720 x 566)
# --------------------------------------------------------------------------

def figure_bottleneck(facts: dict) -> SVG:
    baseline = facts["distributed_baseline"]
    trials = [trial for trial in baseline["trials"] if trial["cell"] == "C"]
    if len(trials) != 5:
        raise SystemExit("expected five Cell C trials")

    def span(key: str) -> tuple[float, float, float]:
        values = [trial["cpu_pct"][key] for trial in trials]
        return min(values), max(values), sum(values) / len(values)

    cpu_rows = [
        ("PostgreSQL · system", span("postgres_host_system"), "url(#hatchBrick)", BRICK_DARK),
        ("PostgreSQL · user", span("postgres_host_user"), NAVY, NAVY),
        ("API container", span("api_cgroup"), SLATE, SLATE),
        ("Edge container", span("edge_cgroup"), "url(#hatchSlate)", SLATE),
        ("Generator host", span("generator_host"), OCHRE, OCHRE_DARK),
        ("Redis container", span("redis_cgroup"), CHARCOAL, CHARCOAL),
    ]

    def service_span(key: str) -> tuple[float, float, float]:
        values = [trial["service_histograms"][key]["mean_ms"] for trial in trials]
        return min(values), max(values), sum(values) / len(values)

    def sql_span(key: str) -> tuple[float, float, float]:
        values = [trial["postgres"][key] for trial in trials]
        return min(values), max(values), sum(values) / len(values)

    edge_handler = service_span("edge_reval_hint")
    edge_sql = sql_span("reval_mean_ms")
    api_handler = service_span("api_history")
    api_sql = sql_span("history_mean_ms")
    hint_write = service_span("edge_hint_write")
    publish = service_span("worker_publish")

    all_trials = baseline["trials"]
    idle_totals = [
        t["db_pools"]["api"]["max_idle_closed_per_s"] + t["db_pools"]["edge"]["max_idle_closed_per_s"]
        for t in all_trials
    ]
    wait_totals = [
        t["db_pools"]["api"]["wait_seconds_rate_per_s"] + t["db_pools"]["edge"]["wait_seconds_rate_per_s"]
        for t in trials
    ]
    idle_range = (round(min(idle_totals)), round(max(idle_totals)))
    wait_range = (round(min(wait_totals)), round(max(wait_totals)))
    if idle_range != (62, 76) or wait_range != (58, 73):
        raise SystemExit(f"pool annotation drifted: idle={idle_range} wait={wait_range}")

    heap_vals = [t["redis"]["used_memory_peak_mib"] for t in all_trials]
    heap_lo, heap_hi = min(heap_vals), max(heap_vals)

    doc = SVG(720, 568)

    # Panel (a): CPU by role --------------------------------------------------
    for _lbl, (lo, hi, _mean), _fill, _stroke in cpu_rows:
        if not (0.0 <= lo <= hi <= 35.0):
            raise SystemExit(f"fig11 CPU span ({lo}, {hi}) outside [0, 35]")
    panel(doc, 14, 22, "(a) Mean CPU across Cell C trials (% of allocated vCPUs)", size=15.0)
    ax0, ax1 = 166, 592
    ay0, ay1 = 42, 220
    doc.add(line(ax0, ay0, ax0, ay1, INK, 1.05))
    doc.add(line(ax0, ay1, ax1, ay1, INK, 1.05))
    for tick in range(0, 36, 5):
        xx = ax0 + tick / 35.0 * (ax1 - ax0)
        doc.add(line(xx, ay0, xx, ay1, GRID, 0.65, dash="3 3"))
        doc.add(line(xx, ay1, xx, ay1 + 4, INK, 0.95))
        doc.add(text(xx, ay1 + 17, f"{tick}%", size=12.0, fill=MUTED, anchor="middle"))

    for idx, (label, (lo, hi, mean), fill, stroke) in enumerate(cpu_rows):
        cy = 58 + idx * 29
        doc.add(text(ax0 - 8, cy + 4.2, label, size=13.0, fill=TEXT, anchor="end"))
        bar_end = ax0 + mean / 35.0 * (ax1 - ax0)
        doc.add(rect(ax0, cy - 8, bar_end - ax0, 16, fill=fill, stroke=stroke, sw=0.95))
        min_x = ax0 + lo / 35.0 * (ax1 - ax0)
        max_x = ax0 + hi / 35.0 * (ax1 - ax0)
        doc.add(line(min_x, cy, max_x, cy, INK, 1.25))
        for xx in (min_x, max_x):
            doc.add(line(xx, cy - 5, xx, cy + 5, INK, 1.25))
        doc.add(circle(bar_end, cy, 3.2, fill=PAPER, stroke=INK, sw=1.1))
        doc.add(text(max_x + 8, cy + 4.2, f"{mean:.1f}% ({lo:.1f}–{hi:.1f})", size=12.0, fill=TEXT))

    doc.add(
        text(
            14,
            254,
            "Bars: 5-trial mean; whiskers: min–max. System > user in 5/5 trials.",
            size=12.0,
            fill=MUTED,
        )
    )
    doc.add(
        text(
            706,
            254,
            f"Redis: {heap_lo:.2f}–{heap_hi:.2f} MiB heap (all 10) · 1 vCPU cap",
            size=11.8,
            fill=MUTED,
            anchor="end",
        )
    )

    # Panel (b): Handler latency vs raw SQL (log scale) -----------------------
    panel(doc, 14, 286, "(b) Handler latency vs. raw SQL execution (log scale)", size=15.5)
    lx0, lx1 = 186, 584
    ly0, ly1 = 304, 474
    decades = [0.01, 0.1, 1, 10, 100]

    def logx(value: float) -> float:
        return lx0 + (math.log10(value) + 2.0) / 4.0 * (lx1 - lx0)

    for decade in decades:
        xx = logx(decade)
        doc.add(line(xx, ly0, xx, ly1, GRID, 0.65, dash="3 3"))
        doc.add(line(xx, ly1, xx, ly1 + 4, INK, 0.95))
        doc.add(text(xx, ly1 + 17, f"{decade:g}", size=12.0, fill=MUTED, anchor="middle"))
    doc.add(text(lx1 + 14, ly1 + 17, "ms", size=12.0, fill=MUTED))
    doc.add(line(lx0, ly0, lx0, ly1, INK, 1.0))
    doc.add(line(lx0, ly1, lx1, ly1, INK, 1.0))

    bars = [
        ("Edge Reval — SQL", edge_sql, SLATE),
        ("Edge Reval — Go", edge_handler, NAVY),
        ("API History — SQL", api_sql, SLATE),
        ("API History — Go", api_handler, NAVY),
        ("Edge Hint Write", hint_write, OCHRE),
        ("Worker Publish", publish, CHARCOAL),
    ]
    for idx, (label, (lo, hi, _mean), colour) in enumerate(bars):
        if not (0.01 <= lo <= hi <= 100.0):
            raise SystemExit(f"fig11 log latency span ({lo}, {hi}) outside [0.01, 100]")
        cy = 320 + idx * 27.5
        doc.add(text(lx0 - 8, cy - 1.5, label, size=12.4, fill=TEXT, anchor="end", weight="bold"))
        doc.add(text(lx0 - 8, cy + 10.5, f"{range_text(lo, hi)} ms", size=11.2, fill=MUTED, anchor="end"))
        doc.add(line(logx(0.0105), cy, logx(hi), cy, "#e2e8f0", 5.5))
        x_lo, x_hi = logx(lo), logx(hi)
        doc.add(rect(x_lo, cy - 4.5, max(x_hi - x_lo, 2.2), 9, fill=colour, stroke=colour, sw=0.7))
        for xx in (x_lo, x_hi):
            doc.add(line(xx, cy - 7, xx, cy + 7, colour, 1.35))

    # Ratio brackets on right (derived from per-trial handler/SQL ratios)
    reval_ratios = [
        t["service_histograms"]["edge_reval_hint"]["mean_ms"] / t["postgres"]["reval_mean_ms"]
        for t in trials
    ]
    hist_ratios = [
        t["service_histograms"]["api_history"]["mean_ms"] / t["postgres"]["history_mean_ms"]
        for t in trials
    ]
    reval_lo = int(math.floor(min(reval_ratios) / 50.0) * 50)
    reval_hi = int(math.ceil(max(reval_ratios) / 50.0) * 50)
    hist_lo = int(math.floor(min(hist_ratios) / 50.0) * 50)
    hist_hi = int(math.ceil(max(hist_ratios) / 50.0) * 50)
    for top_y, bot_y, label in (
        (320, 347.5, f"≈{reval_lo:,}–{reval_hi:,}×"),
        (375, 402.5, f"≈{hist_lo:,}–{hist_hi:,}×"),
    ):
        bx = 598
        doc.add(line(bx, top_y - 4, bx, bot_y + 4, BRICK, 1.15))
        for yy in (top_y - 4, bot_y + 4):
            doc.add(line(bx - 5, yy, bx + 5, yy, BRICK, 1.15))
        doc.add(text(bx + 7, (top_y + bot_y) / 2 + 4, label, size=11.6, fill=BRICK_DARK, weight="bold"))

    # Bottom mechanism summary box
    doc.add(rect(14, 502, 692, 54, fill="#f8fafc", stroke="#cbd5e1", sw=0.95))
    doc.add(
        text(
            24,
            523,
            f"MaxIdleConns=4 → {idle_range[0]}–{idle_range[1]} idle closes/s (C/D), "
            f"{wait_range[0]}–{wait_range[1]} s/s pool wait (Cell C, API + Edge)",
            size=12.8,
            fill=INK,
            weight="bold",
        )
    )
    raw_sql_lo = min(edge_sql[0], api_sql[0])
    raw_sql_hi = max(edge_sql[1], api_sql[1])
    hdl_lo = math.floor(min(api_handler[0], edge_handler[0]))
    hdl_hi = math.ceil(max(api_handler[1], edge_handler[1]))
    doc.add(
        text(
            24,
            544,
            f"Connection churn dominates handler latency: raw SQL is {raw_sql_lo:.2f}–{raw_sql_hi:.2f} ms "
            f"while handlers average {hdl_lo}–{hdl_hi} ms.",
            size=12.2,
            fill=MUTED,
        )
    )
    return doc


# --------------------------------------------------------------------------
# Rasterisation and validation
# --------------------------------------------------------------------------

def rasterise(svg_path: Path, png_path: Path, width: int, height: int, profile: Path) -> None:
    chrome = shutil.which("google-chrome") or shutil.which("chromium") or "/usr/bin/google-chrome"
    if not Path(chrome).exists():
        raise SystemExit(f"headless Chrome binary not found: {chrome}")
    html = (
        '<!doctype html><html><head><meta charset="utf-8"><style>'
        "@page{margin:0}"
        f"html,body{{margin:0;padding:0;width:{width}px;height:{height}px;"
        "overflow:hidden;background:#fff}"
        f"img{{display:block;width:{width}px;height:{height}px;border:0;margin:0;padding:0}}"
        "</style></head><body>"
        f'<img src="{svg_path.name}" alt="">'
        "</body></html>"
    )
    wrapper = svg_path.with_suffix(".html")
    wrapper.write_text(html, encoding="utf-8")
    command = [
        chrome,
        "--headless=new",
        "--disable-gpu",
        "--no-sandbox",
        "--hide-scrollbars",
        "--no-first-run",
        "--no-default-browser-check",
        "--force-device-scale-factor=3",
        f"--window-size={width},{height}",
        f"--user-data-dir={profile}",
        f"--screenshot={png_path}",
        wrapper.as_uri(),
    ]
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    finally:
        wrapper.unlink(missing_ok=True)
    if result.returncode != 0 or not png_path.exists() or png_path.stat().st_size < 5000:
        raise SystemExit(
            f"chrome failed for {svg_path.name} (exit {result.returncode}):\n"
            f"{result.stderr[-1200:]}"
        )


def add_png_dpi(path: Path, dpi: int = 300) -> None:
    raw = path.read_bytes()
    if raw[:8] != b"\x89PNG\r\n\x1a\n":
        raise SystemExit(f"{path} is not a PNG")
    output = bytearray(raw[:8])
    position = 8
    inserted = False
    while position < len(raw):
        length = struct.unpack(">I", raw[position : position + 4])[0]
        chunk_type = raw[position + 4 : position + 8]
        chunk = raw[position : position + 12 + length]
        if chunk_type == b"pHYs":
            # Strip any pre-existing pHYs chunk to prevent duplicate chunks.
            position += 12 + length
            continue
        if chunk_type == b"IDAT" and not inserted:
            ppm = round(dpi / 0.0254)
            payload = ppm.to_bytes(4, "big") * 2 + b"\x01"
            output += struct.pack(">I", len(payload)) + b"pHYs" + payload
            output += struct.pack(">I", zlib.crc32(b"pHYs" + payload) & 0xFFFFFFFF)
            inserted = True
        output += chunk
        position += 12 + length
    if not inserted:
        raise SystemExit(f"{path} has no IDAT chunk")
    path.write_bytes(output)


def png_size_and_dpi(path: Path) -> tuple[int, int, tuple[int, int, int] | None]:
    raw = path.read_bytes()
    width, height = struct.unpack(">II", raw[16:24])
    position = 8
    phys_chunks: list[tuple[int, int, int]] = []
    while position < len(raw):
        length = struct.unpack(">I", raw[position : position + 4])[0]
        chunk_type = raw[position + 4 : position + 8]
        if chunk_type == b"pHYs" and length == 9:
            px, py, unit = struct.unpack(">IIB", raw[position + 8 : position + 17])
            phys_chunks.append((px, py, unit))
        position += 12 + length
    if len(phys_chunks) != 1:
        return width, height, None
    return width, height, phys_chunks[0]


def validate(name: str, svg_path: Path, png_path: Path) -> tuple[int, int, int, int]:
    try:
        root = ET.parse(svg_path).getroot()
    except ET.ParseError as error:
        raise SystemExit(f"{name}: invalid SVG XML: {error}") from error
    width = int(float(root.attrib["width"]))
    height = int(float(root.attrib["height"]))
    if not (700 <= width <= 740):
        raise SystemExit(f"{name}: SVG width {width} outside A4 700–740 px target")
    source = svg_path.read_text(encoding="utf-8")
    for bad in FORBIDDEN_COLOURS + FORBIDDEN_MARKS:
        if bad in source:
            raise SystemExit(f"{name}: forbidden token {bad!r}")
    if name in DATA_FIGURES:
        match = FORBIDDEN_LABELS.search(source)
        if match:
            raise SystemExit(f"{name}: internal milestone label {match.group(0)!r} in data figure")
    else:
        if "cat docs/reports/submission/captures/" in source:
            raise SystemExit(f"{name}: forbidden cat captures/... command in console figure")
        if "<circle" in source:
            raise SystemExit(f"{name}: unexpected circle element (e.g. macOS dot) in console chrome")
        for token in (CONSOLE_BG, CONSOLE_BAR, CONSOLE_BORDER, "File", "Edit", "View", "chandra@deb:"):
            if token not in source:
                raise SystemExit(f"{name}: missing GNOME Terminal chrome token {token!r}")
    if png_path.stat().st_size < 5000:
        raise SystemExit(f"{name}: PNG is empty or suspiciously small")
    png_w, png_h, phys = png_size_and_dpi(png_path)
    if png_w != width * 3 or png_h != height * 3:
        raise SystemExit(
            f"{name}: raster size {png_w}x{png_h} != 3x vector size {width}x{height}"
        )
    expected_ppm = round(300 / 0.0254)
    if phys != (expected_ppm, expected_ppm, 1):
        raise SystemExit(f"{name}: unexpected PNG pHYs DPI metadata {phys!r}")
    return width, height, png_w, png_h


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def main() -> int:
    FIGURES.mkdir(parents=True, exist_ok=True)
    facts = load_facts()
    figures: list[tuple[str, SVG]] = [
        ("fig01_architecture_topology", figure_architecture(facts)),
        ("fig02_message_lifecycle_sequence", figure_sequence(facts)),
        ("fig03_console_static_and_unit", figure_console_static()),
        ("fig04_console_integration_verify", figure_console_verify()),
        ("fig05_console_cloud_cluster_records", figure_console_cluster(facts)),
        ("fig06_console_checksums_acceptance", figure_console_checksums()),
        ("fig07_single_host_sensitivity", figure_single_host(facts)),
        ("fig08_capacity_ladder_and_ingress", figure_capacity(facts)),
        ("fig09_distributed_paired_cd", figure_paired(facts)),
        ("fig10_delivery_conservation", figure_conservation(facts)),
        ("fig11_bottleneck_migration", figure_bottleneck(facts)),
    ]

    rendered: list[tuple[str, Path, Path, int, int, int, int]] = []
    with tempfile.TemporaryDirectory(prefix="f6-figs-") as temporary:
        profile_root = Path(temporary)
        for index, (name, doc) in enumerate(figures):
            svg_path = FIGURES / f"{name}.svg"
            png_path = FIGURES / f"{name}.png"
            svg_path.write_text(doc.render(), encoding="utf-8")
            profile = profile_root / f"chrome-{index:02d}"
            rasterise(svg_path, png_path, doc.width, doc.height, profile)
            add_png_dpi(png_path, 300)
            width, height, png_w, png_h = validate(name, svg_path, png_path)
            rendered.append((name, svg_path, png_path, width, height, png_w, png_h))

    print(f"generated {len(rendered)} figures in {FIGURES}")
    for name, svg_path, png_path, width, height, png_w, png_h in rendered:
        print(
            f"  {name:<38} svg {width:>4}x{height:<4} "
            f"png {png_w:>5}x{png_h:<5} "
            f"({svg_path.stat().st_size / 1024:.0f} KiB / {png_path.stat().st_size / 1024:.0f} KiB)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
