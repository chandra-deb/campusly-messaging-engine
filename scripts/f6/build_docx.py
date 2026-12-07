#!/usr/bin/env python3
"""Build the NUIST final-course-report DOCX/PDF from a Markdown source.

The script clones the official NUIST template (cover calligraphy, logos,
headers, section break, margins) and replaces only the editable body.  It is
pure Python 3 standard library; LibreOffice is used only for the final PDF
export.

Example:
    python3 scripts/f6/build_docx.py \
        --template docs/reports/Final_Report_Template.docx \
        --input docs/reports/submission/report.md \
        --output-docx docs/reports/submission/BARMON_CHANDRA_DEB+202353080101.docx \
        --output-pdf docs/reports/submission/BARMON_CHANDRA_DEB+202353080101.pdf
"""

from __future__ import annotations

import argparse
import math
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET
from xml.sax.saxutils import escape, quoteattr

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------

W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
R_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"
CT_NS = "http://schemas.openxmlformats.org/package/2006/content-types"
A_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
PIC_NS = "http://schemas.openxmlformats.org/drawingml/2006/picture"
WP_NS = "http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"

TEXT_WIDTH_TWIPS = 9014  # A4 11906 - left 1418 - right 1474 (template margins)
EMU_PER_CM = 360000
MAX_FIGURE_WIDTH_CM = 15.5
MAX_FIGURE_HEIGHT_CM = 19.0

TNR = "Times New Roman"
MONO = "DejaVu Sans Mono"
INK = "111827"
MUTED = "94A3B8"

REPO_ROOT = Path(__file__).resolve().parents[2]
SUBMISSION_DIR = REPO_ROOT / "docs" / "reports" / "submission"
DEFAULT_INPUT = SUBMISSION_DIR / "report.md"
DEFAULT_DOCX = SUBMISSION_DIR / "BARMON_CHANDRA_DEB+202353080101.docx"
DEFAULT_PDF = SUBMISSION_DIR / "BARMON_CHANDRA_DEB+202353080101.pdf"

# The template is an untracked NUIST asset in the main checkout.  Keep the
# repo-relative path first so the script stays portable, then fall back to the
# machine path named by the task.
TEMPLATE_CANDIDATES = [
    REPO_ROOT / "docs" / "reports" / "Final_Report_Template.docx",
    Path("/home/chandra/Projects/campusly-messaging/docs/reports/Final_Report_Template.docx"),
]

DEFAULTS = {
    "course_name": "Introduction to Cloud Computing",
    "school": "School of Computer Science (CIE)",
    "major": "Computer Science and Technology",
    "year": "2023",
    "class_name": "Class(1)",
    "student_name": "Barmon Chandra Deb",
    "student_id": "202353080101",
    "date": "7th December 2026",
}

PLACEHOLDER_MARKERS = (
    "Write your abstract here",
    "Write your introduction here",
    "Your subsection name",
    "Write your paragraphs",
    "Write something",
    "Write somethings",
    "Xxxxxx",
    "Here is the conclusion for the whole paper",
)


class BuildError(RuntimeError):
    pass


# --------------------------------------------------------------------------
# Small XML helpers
# --------------------------------------------------------------------------


def esc(text: str) -> str:
    return escape(text)


def run(
    text: str,
    size: int = 24,
    *,
    bold: bool = False,
    italic: bool = False,
    underline: bool = False,
    font: str = TNR,
    color: str | None = None,
    vert: str | None = None,
) -> str:
    """Return a w:r with one or more w:t/w:tab children."""
    if text == "":
        return ""
    rpr = [
        f'<w:rFonts w:ascii="{font}" w:hAnsi="{font}" w:cs="{font}" w:eastAsia="{font}"/>'
    ]
    if bold:
        rpr.append("<w:b/><w:bCs/>")
    if italic:
        rpr.append("<w:i/><w:iCs/>")
    if color:
        rpr.append(f'<w:color w:val="{color}"/>')
    rpr.append(f'<w:sz w:val="{size}"/><w:szCs w:val="{size}"/>')
    if underline:
        rpr.append('<w:u w:val="single"/>')
    if vert:
        rpr.append(f'<w:vertAlign w:val="{vert}"/>')
    rpr_xml = "<w:rPr>" + "".join(rpr) + "</w:rPr>"

    pieces: list[str] = []
    for idx, part in enumerate(text.split("\t")):
        if idx:
            pieces.append(f"<w:r>{rpr_xml}<w:tab/></w:r>")
        if part:
            pieces.append(
                f'<w:r>{rpr_xml}<w:t xml:space="preserve">{esc(part)}</w:t></w:r>'
            )
    return "".join(pieces)


MATH_COMMANDS = {
    "Delta": "Δ",
    "Gamma": "Γ",
    "Lambda": "Λ",
    "Omega": "Ω",
    "Phi": "Φ",
    "Pi": "Π",
    "Psi": "Ψ",
    "Sigma": "Σ",
    "Theta": "Θ",
    "Xi": "Ξ",
    "alpha": "α",
    "beta": "β",
    "gamma": "γ",
    "delta": "δ",
    "epsilon": "ε",
    "zeta": "ζ",
    "eta": "η",
    "theta": "θ",
    "iota": "ι",
    "kappa": "κ",
    "lambda": "λ",
    "mu": "μ",
    "nu": "ν",
    "xi": "ξ",
    "pi": "π",
    "rho": "ρ",
    "sigma": "σ",
    "tau": "τ",
    "upsilon": "υ",
    "phi": "φ",
    "chi": "χ",
    "psi": "ψ",
    "omega": "ω",
    "in": "∈",
    "le": "≤",
    "leq": "≤",
    "ge": "≥",
    "geq": "≥",
    "ne": "≠",
    "neq": "≠",
    "times": "×",
    "to": "→",
    "rightarrow": "→",
    "leftarrow": "←",
    "approx": "≈",
    "cdot": "·",
    "pm": "±",
    "infty": "∞",
    "sum": "Σ",
    "prod": "Π",
    "sqrt": "√",
    "lceil": "⌈",
    "rceil": "⌉",
    "lfloor": "⌊",
    "rfloor": "⌋",
    "mid": "|",
    "vert": "|",
    "lvert": "|",
    "rvert": "|",
    "quad": "  ",
    "qquad": "    ",
    ",": "\u2009",
    ";": " ",
    ":": " ",
    "!": "",
    " ": " ",
    "%": "%",
    "&": "&",
    "#": "#",
    "_": "_",
    "{": "{",
    "}": "}",
}

MATH_UPRIGHT = {"mathrm", "text", "operatorname", "mathit", "mathbf", "mathsf", "mathtt"}


def _math_group(text: str, start: int) -> tuple[str, int]:
    """Read a {...} group starting at text[start]; return content and next index."""
    if start >= len(text) or text[start] != "{":
        return "", start
    depth = 0
    i = start
    while i < len(text):
        if text[i] == "\\":
            i += 2
            continue
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i], i + 1
        i += 1
    return text[start + 1 :], len(text)


def _math_atom(text: str, start: int) -> tuple[str, int]:
    """Read the next atom (group, command, or character)."""
    if start >= len(text):
        return "", start
    if text[start] == "{":
        return _math_group(text, start)
    if text[start] == "\\":
        m = re.match(r"\\([A-Za-z]+|.)", text[start:], re.S)
        if not m:
            return text[start], start + 1
        command = m.group(1)
        i = start + m.end()
        if command in MATH_UPRIGHT:
            if i < len(text) and text[i] == "{":
                return _math_group(text, i)
            return "", i
        if command == "\\":
            return "\n", i
        return MATH_COMMANDS.get(command, command), i
    return text[start], start + 1


def _math_tokens(text: str, vert: str | None = None) -> list[tuple[str, str | None]]:
    tokens: list[tuple[str, str | None]] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch in "_^":
            atom, i = _math_atom(text, i + 1)
            nested = "subscript" if ch == "_" else "superscript"
            tokens.extend(_math_tokens(atom, nested))
            continue
        if ch == "{":
            group, i = _math_group(text, i)
            tokens.extend(_math_tokens(group, vert))
            continue
        if ch == "\\":
            atom, i = _math_atom(text, i)
            tokens.append((atom, vert))
            continue
        if ch == "}":
            i += 1
            continue
        # Accumulate ordinary characters for fewer runs.
        j = i + 1
        while j < len(text) and text[j] not in "_^{}\\":
            j += 1
        tokens.append((text[i:j], vert))
        i = j
    # Merge adjacent tokens that share vertical alignment.
    merged: list[tuple[str, str | None]] = []
    for value, token_vert in tokens:
        if not value:
            continue
        if merged and merged[-1][1] == token_vert:
            merged[-1] = (merged[-1][0] + value, token_vert)
        else:
            merged.append((value, token_vert))
    return merged


def math_runs(
    latex: str,
    size: int,
    *,
    bold: bool = False,
    italic: bool = False,
) -> str:
    if not latex.strip():
        return ""
    out = []
    for value, vert in _math_tokens(latex):
        out.append(run(value, size, bold=bold, italic=italic, vert=vert))
    return "".join(out)


def inline(
    text: str,
    size: int = 24,
    *,
    bold: bool = False,
    italic: bool = False,
    color: str | None = None,
) -> str:
    """Render a small, deliberately conservative Markdown inline subset."""
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]

        # Inline LaTeX math: $...$ -> readable Unicode with real sub/superscripts.
        if ch == "$":
            j = text.find("$", i + 1)
            if j > i + 1:
                out.append(math_runs(text[i + 1 : j], size, bold=bold, italic=italic))
                i = j + 1
                continue

        # Backslash escape.
        if ch == "\\" and i + 1 < n:
            out.append(run(text[i + 1], size, bold=bold, italic=italic, color=color))
            i += 2
            continue

        # `code`
        if ch == "`":
            j = text.find("`", i + 1)
            if j > i:
                # 9.5 pt in body text; table cells are 9 pt, so use 8 pt
                # there to keep code tokens from forcing awkward wraps.
                code_size = max(15, size - 2) if size <= 18 else min(19, size)
                out.append(
                    run(
                        text[i + 1 : j],
                        code_size,
                        bold=bold,
                        italic=italic,
                        font=MONO,
                        color="1E293B",
                    )
                )
                i = j + 1
                continue

        # **bold**
        if text.startswith("**", i):
            j = text.find("**", i + 2)
            if j > i + 2:
                out.append(inline(text[i + 2 : j], size, bold=True, italic=italic, color=color))
                i = j + 2
                continue

        # *italic*
        if ch == "*":
            j = text.find("*", i + 1)
            if j > i + 1:
                out.append(inline(text[i + 1 : j], size, bold=bold, italic=True, color=color))
                i = j + 1
                continue

        # [link text](url) -- keep the human-readable label.
        if ch == "[":
            m = re.match(r"\[([^\]]+)\]\(([^)]+)\)", text[i:])
            if m:
                out.append(inline(m.group(1), size, bold=bold, italic=italic, color=color))
                i += m.end()
                continue

        # Accumulate a plain run.
        j = i + 1
        while j < n and text[j] not in "`*[$\\":
            j += 1
        out.append(run(text[i:j], size, bold=bold, italic=italic, color=color))
        i = j
    return "".join(out)


def ppr(
    *,
    size: int = 24,
    bold: bool = False,
    italic: bool = False,
    jc: str | None = "left",
    before: int = 0,
    after: int = 0,
    line: int | None = None,
    line_rule: str = "auto",
    first_line: int | None = None,
    left: int | None = None,
    hanging: int | None = None,
    keep_next: bool = False,
    keep_lines: bool = False,
    page_break: bool = False,
    outline: int | None = None,
    tabs: list[tuple[str, int]] | None = None,
    border: str = "",
    shading: str | None = None,
) -> str:
    parts: list[str] = []
    if keep_next:
        parts.append("<w:keepNext/>")
    if keep_lines:
        parts.append("<w:keepLines/>")
    if page_break:
        parts.append("<w:pageBreakBefore/>")
    if border:
        parts.append(border)
    if shading:
        parts.append(f'<w:shd w:val="clear" w:color="auto" w:fill="{shading}"/>')
    if tabs:
        tab_xml = "".join(f'<w:tab w:val="{val}" w:pos="{pos}"/>' for val, pos in tabs)
        parts.append(f"<w:tabs>{tab_xml}</w:tabs>")
    spacing: list[str] = []
    if before:
        spacing.append(f'w:before="{before}"')
    if after:
        spacing.append(f'w:after="{after}"')
    if line is not None:
        spacing.append(f'w:line="{line}" w:lineRule="{line_rule}"')
    if spacing:
        parts.append("<w:spacing " + " ".join(spacing) + "/>")
    ind: list[str] = []
    if left is not None:
        ind.append(f'w:left="{left}"')
    if hanging is not None:
        ind.append(f'w:hanging="{hanging}"')
    if first_line is not None:
        ind.append(f'w:firstLine="{first_line}"')
    if ind:
        parts.append("<w:ind " + " ".join(ind) + "/>")
    if jc:
        parts.append(f'<w:jc w:val="{jc}"/>')
    if outline is not None:
        parts.append(f'<w:outlineLvl w:val="{outline}"/>')
    # Paragraph-mark run properties keep empty paragraphs the right height.
    rpr = [f'<w:rFonts w:ascii="{TNR}" w:hAnsi="{TNR}" w:cs="{TNR}"/>']
    if bold:
        rpr.append("<w:b/><w:bCs/>")
    if italic:
        rpr.append("<w:i/><w:iCs/>")
    rpr.append(f'<w:sz w:val="{size}"/><w:szCs w:val="{size}"/>')
    parts.append("<w:rPr>" + "".join(rpr) + "</w:rPr>")
    return "<w:pPr>" + "".join(parts) + "</w:pPr>"


def para(runs: str, **kwargs) -> str:
    return "<w:p>" + ppr(**kwargs) + runs + "</w:p>"


def page_break_para() -> str:
    return (
        "<w:p>"
        + ppr(size=12, line=240)
        + '<w:r><w:br w:type="page"/></w:r>'
        + "</w:p>"
    )


def border(
    side: str,
    *,
    val: str = "single",
    sz: int = 4,
    color: str = INK,
    space: int = 0,
) -> str:
    return (
        f'<w:{side} w:val="{val}" w:sz="{sz}" w:space="{space}" w:color="{color}"/>'
    )


def none_borders() -> str:
    sides = ("top", "left", "bottom", "right", "insideH", "insideV")
    return "<w:tblBorders>" + "".join(
        f'<w:{side} w:val="none" w:sz="0" w:space="0" w:color="auto"/>' for side in sides
    ) + "</w:tblBorders>"


def table_cell(
    content: str,
    width: int,
    *,
    borders: str = "",
    fill: str | None = None,
    margins: tuple[int, int, int, int] = (60, 70, 60, 70),
    valign: str = "center",
) -> str:
    top, left, bottom, right = margins
    parts = [
        f'<w:tcW w:w="{width}" w:type="dxa"/>',
        borders,
    ]
    if fill:
        parts.append(f'<w:shd w:val="clear" w:color="auto" w:fill="{fill}"/>')
    parts.append(
        "<w:tcMar>"
        f'<w:top w:w="{top}" w:type="dxa"/>'
        f'<w:left w:w="{left}" w:type="dxa"/>'
        f'<w:bottom w:w="{bottom}" w:type="dxa"/>'
        f'<w:right w:w="{right}" w:type="dxa"/>'
        "</w:tcMar>"
    )
    if valign:
        parts.append(f'<w:vAlign w:val="{valign}"/>')
    return "<w:tc><w:tcPr>" + "".join(parts) + "</w:tcPr>" + content + "</w:tc>"


def table_row(
    cells: list[str],
    *,
    header: bool = False,
    cant_split: bool = True,
    height: int | None = None,
) -> str:
    props: list[str] = []
    if cant_split:
        props.append("<w:cantSplit/>")
    if height:
        props.append(f'<w:trHeight w:val="{height}" w:hRule="atLeast"/>')
    if header:
        props.append("<w:tblHeader/>")
    trpr = "<w:trPr>" + "".join(props) + "</w:trPr>" if props else ""
    return "<w:tr>" + trpr + "".join(cells) + "</w:tr>"


# --------------------------------------------------------------------------
# Front matter and title balancing
# --------------------------------------------------------------------------


def normalise_key(key: str) -> str:
    key = key.strip().lower()
    key = re.sub(r"[\s-]+", "_", key)
    return key


def parse_front_matter(text: str) -> tuple[dict[str, object], str]:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if text.startswith("\ufeff"):
        text = text[1:]
    m = re.match(r"^---[ \t]*\n(.*?)\n---[ \t]*(?:\n|$)", text, re.S)
    if not m:
        return {}, text
    block = m.group(1)
    body = text[m.end() :]
    data: dict[str, object] = {}
    lines = block.split("\n")
    i = 0
    while i < len(lines):
        raw = lines[i]
        if not raw.strip() or raw.lstrip().startswith("#"):
            i += 1
            continue
        km = re.match(r"^([A-Za-z0-9_][A-Za-z0-9_ .-]*):[ \t]*(.*)$", raw)
        if not km:
            i += 1
            continue
        key = normalise_key(km.group(1))
        value = km.group(2).strip()
        i += 1

        if value in ("|", ">", "|-", ">-", "|+", ">+"):
            block_lines: list[str] = []
            while i < len(lines) and (not lines[i].strip() or lines[i][:1] in (" ", "\t")):
                block_lines.append(lines[i].strip())
                i += 1
            while block_lines and not block_lines[-1]:
                block_lines.pop()
            if value.startswith(">"):
                data[key] = " ".join(x for x in block_lines if x)
            else:
                data[key] = "\n".join(block_lines).strip()
            continue

        if value == "":
            items: list[str] = []
            while i < len(lines):
                nxt = lines[i]
                if not nxt.strip():
                    i += 1
                    continue
                im = re.match(r"^\s*-\s+(.*)$", nxt)
                if not im:
                    break
                items.append(im.group(1).strip())
                i += 1
            if items:
                data[key] = items
                continue
            # Otherwise it is a nested mapping or an empty scalar; skip it.
            data[key] = ""
            continue

        if value.startswith("[") and value.endswith("]"):
            inner = value[1:-1].strip()
            data[key] = [
                unquote_scalar(p.strip()) for p in inner.split(",") if p.strip()
            ]
        else:
            data[key] = unquote_scalar(value)
    return data, body


def unquote_scalar(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        quote = value[0]
        value = value[1:-1]
        if quote == '"':
            value = (
                value.replace("\\n", "\n")
                .replace("\\t", "\t")
                .replace('\\"', '"')
                .replace("\\\\", "\\")
            )
        else:
            value = value.replace("''", "'")
    return value.strip()


def meta(data: dict[str, object], *keys: str, default: str = "") -> str:
    for key in keys:
        value = data.get(normalise_key(key))
        if isinstance(value, (list, tuple)):
            value = "; ".join(str(x) for x in value)
        if value is not None and str(value).strip():
            return str(value).strip()
    return default


def balanced_lines(title: str, max_chars: int = 56, max_lines: int = 3) -> list[str]:
    words = title.split()
    if not words:
        return [""]
    if len(title) <= max_chars or len(words) == 1:
        return [title]
    n_lines = 2 if len(title) <= max_chars * 2 else min(
        max_lines, max(2, math.ceil(len(title) / max_chars))
    )
    n_lines = min(n_lines, len(words))
    target = len(title) / n_lines
    prefix = [0]
    for word in words:
        prefix.append(prefix[-1] + len(word))
    # score a candidate line by deviation from the target plus overflow.
    def line_score(start: int, end: int) -> float:
        length = prefix[end] - prefix[start] + max(0, end - start - 1)
        overflow = max(0, length - max_chars)
        return (length - target) ** 2 + 2000 * overflow * overflow

    from functools import lru_cache

    @lru_cache(maxsize=None)
    def best(k: int, start: int) -> tuple[float, tuple[int, ...]]:
        remaining = len(words) - start
        if k == 1:
            return line_score(start, len(words)), (len(words),)
        if remaining < k:
            return float("inf"), ()
        best_score = float("inf")
        best_split: tuple[int, ...] = ()
        # leave at least k-1 words for the remaining lines.
        for end in range(start + 1, len(words) - k + 2):
            tail_score, tail = best(k - 1, end)
            score = line_score(start, end) + tail_score
            if score < best_score:
                best_score = score
                best_split = (end,) + tail
        return best_score, best_split

    _, cuts = best(n_lines, 0)
    lines: list[str] = []
    start = 0
    for end in cuts:
        lines.append(" ".join(words[start:end]))
        start = end
    return [line for line in lines if line]


# --------------------------------------------------------------------------
# DOCX package manipulation
# --------------------------------------------------------------------------

TAG_RE = re.compile(
    r'<(/?)([A-Za-z_][\w:.-]*)((?:"[^"]*"|\'[^\']*\'|[^>"\'])*?)(/?)>', re.S
)


def top_level_elements(inner: str) -> list[tuple[str, str]]:
    """Return (name, raw_xml) for direct children of a w:body fragment.

    A tiny tag scanner is used instead of ElementTree so that the original
    namespace declarations, rsid attributes and drawing markup survive byte
    for byte.
    """
    out: list[tuple[str, str]] = []
    stack: list[str] = []
    current_start: int | None = None
    current_name: str | None = None
    for m in TAG_RE.finditer(inner):
        closing, name, _attrs, selfclose = m.groups()
        if closing:
            if not stack:
                continue
            # Well-formed XML: pop the matching element.
            if stack[-1] != name:
                # Be forgiving: pop until the matching name.
                while stack and stack[-1] != name:
                    stack.pop()
            if stack:
                stack.pop()
            if not stack and current_start is not None:
                out.append((current_name or "", inner[current_start : m.end()]))
                current_start = None
                current_name = None
            continue

        if not stack and current_start is None:
            current_start = m.start()
            current_name = name
        if selfclose:
            if not stack and current_start is not None:
                out.append((current_name or "", inner[current_start : m.end()]))
                current_start = None
                current_name = None
        else:
            stack.append(name)
    return out


def find_sectpr(fragment: str) -> str | None:
    m = re.search(r"<w:sectPr\b[^>]*>.*?</w:sectPr>", fragment, re.S)
    if m:
        return m.group(0)
    m = re.search(r"<w:sectPr\b[^>]*/>", fragment, re.S)
    return m.group(0) if m else None


def read_xml_part(zf: zipfile.ZipFile, name: str) -> ET.Element:
    return ET.fromstring(zf.read(name))


def write_xml_part(root: ET.Element, *, default_ns: str | None = None) -> bytes:
    if default_ns:
        ET.register_namespace("", default_ns)
    return ET.tostring(root, encoding="UTF-8", xml_declaration=True)


def update_content_types(xml_bytes: bytes) -> bytes:
    ET.register_namespace("", CT_NS)
    root = ET.fromstring(xml_bytes)
    defaults = {el.get("Extension", "").lower() for el in root.findall(f"{{{CT_NS}}}Default")}
    if "png" not in defaults:
        # Records must be children of Types; ordering is not significant.
        root.append(
            ET.Element(
                f"{{{CT_NS}}}Default",
                {"Extension": "png", "ContentType": "image/png"},
            )
        )
    return ET.tostring(root, encoding="UTF-8", xml_declaration=True)


def update_relationships(
    xml_bytes: bytes,
    *,
    remove_targets: set[str],
    additions: list[tuple[str, str]],
) -> bytes:
    ET.register_namespace("", REL_NS)
    root = ET.fromstring(xml_bytes)
    for rel in list(root):
        if rel.get("Target") in remove_targets:
            root.remove(rel)
    used = {rel.get("Id") for rel in root}
    for rid, target in additions:
        if rid in used:
            raise BuildError(f"relationship id collision: {rid}")
        ET.SubElement(
            root,
            f"{{{REL_NS}}}Relationship",
            {
                "Id": rid,
                "Type": "http://schemas.openxmlformats.org/officeDocument/2006/relationships/image",
                "Target": target,
            },
        )
        used.add(rid)
    return ET.tostring(root, encoding="UTF-8", xml_declaration=True)


def next_relationship_ids(xml_bytes: bytes, count: int) -> list[str]:
    root = ET.fromstring(xml_bytes)
    maximum = 0
    for rel in root:
        m = re.fullmatch(r"rId(\d+)", rel.get("Id", ""))
        if m:
            maximum = max(maximum, int(m.group(1)))
    return [f"rId{maximum + i}" for i in range(1, count + 1)]


def update_core_properties(xml_bytes: bytes, title: str, author: str) -> bytes:
    text = xml_bytes.decode("utf-8")
    replacements = {
        "dc:title": title,
        "dc:creator": author,
        "cp:lastModifiedBy": author,
    }
    for tag, value in replacements.items():
        pattern = rf"<{re.escape(tag)}\b[^>]*/>|<{re.escape(tag)}\b[^>]*>.*?</{re.escape(tag)}>"
        replacement = f"<{tag}>{esc(value)}</{tag}>"
        if re.search(pattern, text, re.S):
            text = re.sub(pattern, replacement, text, count=1, flags=re.S)
        else:
            text = text.replace(
                "</cp:coreProperties>", replacement + "</cp:coreProperties>", 1
            )
    return text.encode("utf-8")


# --------------------------------------------------------------------------
# Markdown rendering
# --------------------------------------------------------------------------


def is_blank(line: str) -> bool:
    return not line.strip()


def strip_outer_emphasis(text: str) -> str:
    text = text.strip()
    if len(text) >= 2 and text[0] == "*" and text[-1] == "*" and not text.startswith("**"):
        return text[1:-1].strip()
    return text


def split_table_row(line: str) -> list[str]:
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    # Remove one trailing delimiter unless it is escaped.
    if s.endswith("|") and not s.endswith("\\|"):
        s = s[:-1]
    cells: list[str] = []
    buf: list[str] = []
    escaped = False
    for ch in s:
        if escaped:
            buf.append(ch)
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch == "|":
            cells.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    cells.append("".join(buf).strip())
    return cells


def alignment_for(cell: str) -> str:
    s = cell.strip()
    left = s.startswith(":")
    right = s.endswith(":")
    if left and right:
        return "center"
    if right:
        return "right"
    return "left"


def looks_like_separator(cells: list[str]) -> bool:
    if not cells:
        return False
    return all(re.fullmatch(r":?-{2,}:?", c.strip()) for c in cells)


def table_widths(rows: list[list[str]]) -> list[int]:
    cols = max((len(r) for r in rows), default=1)
    if cols <= 1:
        return [TEXT_WIDTH_TWIPS]

    def visible(cell: str) -> str:
        return re.sub(r"[`*]", "", cell).strip()

    maxlens: list[int] = []
    min_widths: list[int] = []
    per_char_alpha = 96 if cols <= 6 else 82
    per_char_num = 74 if cols <= 6 else 66
    floor_w = 880 if cols <= 6 else 620
    for c in range(cols):
        values = [visible(r[c]) if c < len(r) else "" for r in rows]
        # Cap long hashes so one 64-char SHA-256 digest does not starve adjacent prose columns.
        eff_lens = [min(56, len(v)) for v in values]
        longest = max(eff_lens, default=0)
        maxlens.append(max(6, longest))
        words = [
            word
            for v in values
            for word in re.split(r"\s+", v)
            if word
        ]
        # Ignore >22-char hex digests when computing unbreakable word floors.
        normal_words = [w for w in words if not (len(w) >= 24 and re.fullmatch(r"[0-9a-fA-F.,;…]+", w))]
        longest_word_value = max(normal_words or words, key=len, default="")
        capped_len = min(len(longest_word_value), 20)
        per_char = per_char_alpha if any(ch.isalpha() for ch in longest_word_value) else per_char_num
        min_widths.append(max(floor_w, capped_len * per_char + 140))

    if sum(min_widths) > TEXT_WIDTH_TWIPS:
        scale = TEXT_WIDTH_TWIPS / sum(min_widths)
        min_widths = [max(560, int(w * scale)) for w in min_widths]
        diff = TEXT_WIDTH_TWIPS - sum(min_widths)
        min_widths[min_widths.index(max(min_widths))] += diff

    widths = list(min_widths)
    remaining = TEXT_WIDTH_TWIPS - sum(widths)
    if remaining > 0:
        total_weight = float(sum(maxlens))
        extras = [int(remaining * w / total_weight) for w in maxlens]
        widths = [w + e for w, e in zip(widths, extras)]
        widths[widths.index(max(widths))] += TEXT_WIDTH_TWIPS - sum(widths)
    return widths


def render_pipe_table(rows: list[list[str]]) -> str:
    if not rows:
        return ""
    cols = max((len(r) for r in rows), default=0)
    if cols == 0:
        return ""
    rows = [r + [""] * (cols - len(r)) for r in rows]
    aligns = ["left"] * cols
    header_rows = 1
    if len(rows) >= 2 and looks_like_separator(rows[1]):
        aligns = [alignment_for(c) for c in rows[1]]
        header_rows = 1
        data_rows = [rows[0]] + rows[2:]
    else:
        data_rows = rows
    widths = table_widths(data_rows)
    cell_size = 18 if cols <= 6 else 16
    cell_pad_x = 70 if cols <= 6 else 45
    cell_pad_y = 55 if cols <= 6 else 45
    keep_together = len(data_rows) <= 11

    out: list[str] = []
    out.append("<w:tbl>")
    out.append(
        "<w:tblPr>"
        f'<w:tblW w:w="{TEXT_WIDTH_TWIPS}" w:type="dxa"/>'
        '<w:jc w:val="center"/>'
        '<w:tblInd w:w="0" w:type="dxa"/>'
        "<w:tblBorders>"
        + border("top", sz=12, color=INK)
        + border("left", val="none", color="auto")
        + border("bottom", sz=12, color=INK)
        + border("right", val="none", color="auto")
        + border("insideH", val="none", color="auto")
        + border("insideV", val="none", color="auto")
        + "</w:tblBorders>"
        '<w:tblLayout w:type="fixed"/>'
        "<w:tblCellMar>"
        f'<w:top w:w="{cell_pad_y}" w:type="dxa"/>'
        f'<w:left w:w="{cell_pad_x}" w:type="dxa"/>'
        f'<w:bottom w:w="{cell_pad_y}" w:type="dxa"/>'
        f'<w:right w:w="{cell_pad_x}" w:type="dxa"/>'
        "</w:tblCellMar>"
        '<w:tblLook w:val="04A0" w:firstRow="1" w:lastRow="0" '
        'w:firstColumn="0" w:lastColumn="0" w:noHBand="1" w:noVBand="1"/>'
        "</w:tblPr>"
    )
    out.append(
        "<w:tblGrid>"
        + "".join(f'<w:gridCol w:w="{w}"/>' for w in widths)
        + "</w:tblGrid>"
    )

    for r_idx, row in enumerate(data_rows):
        is_header = r_idx == 0 and header_rows == 1
        row_keep_next = is_header or (keep_together and r_idx < len(data_rows) - 1)
        cells: list[str] = []
        for c_idx, value in enumerate(row):
            align = aligns[c_idx]
            cell_borders = ""
            if is_header:
                cell_borders = (
                    "<w:tcBorders>"
                    + border("top", val="none", color="auto")
                    + border("left", val="none", color="auto")
                    + border("bottom", sz=6, color=INK)
                    + border("right", val="none", color="auto")
                    + "</w:tcBorders>"
                )
            cell_para = (
                "<w:p>"
                + ppr(
                    size=cell_size,
                    bold=is_header,
                    jc=align,
                    before=0,
                    after=0,
                    line=215,
                    first_line=0,
                    left=0,
                    keep_next=row_keep_next,
                )
                + inline(value, cell_size, bold=is_header)
                + "</w:p>"
            )
            cells.append(
                table_cell(
                    cell_para,
                    widths[c_idx],
                    borders=cell_borders,
                    margins=(cell_pad_y, cell_pad_x, cell_pad_y, cell_pad_x),
                    valign="center",
                )
            )
        out.append(table_row(cells, header=is_header, cant_split=True))
    out.append("</w:tbl>")
    return "".join(out)


def png_dimensions(path: Path) -> tuple[int, int]:
    data = path.read_bytes()
    if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n":
        raise BuildError(f"not a PNG file: {path}")
    if data[12:16] != b"IHDR":
        raise BuildError(f"PNG missing IHDR chunk: {path}")
    width, height = struct.unpack(">II", data[16:24])
    if width <= 0 or height <= 0:
        raise BuildError(f"invalid PNG dimensions: {path}")
    return width, height


class Builder:
    def __init__(self, report_dir: Path, first_relationship: int):
        self.report_dir = report_dir
        self.figure_no = 0
        self.listing_no = 0
        self.media: list[tuple[str, bytes]] = []
        self.relationships: list[tuple[str, str]] = []
        self._next_rid = first_relationship

    # -- figures ---------------------------------------------------------
    def add_figure(self, file_value: str, width_value: str, caption: str) -> str:
        source = self._resolve_figure(file_value)
        width_cm = self._parse_width(width_value)
        pixel_w, pixel_h = png_dimensions(source)
        self.figure_no += 1
        number = self.figure_no
        width_emu = int(round(width_cm * EMU_PER_CM))
        height_emu = int(round(width_emu * pixel_h / pixel_w))
        max_height = int(round(MAX_FIGURE_HEIGHT_CM * EMU_PER_CM))
        if height_emu > max_height:
            height_emu = max_height
            width_emu = int(round(height_emu * pixel_w / pixel_h))
        max_width = int(round(MAX_FIGURE_WIDTH_CM * EMU_PER_CM))
        if width_emu > max_width:
            width_emu = max_width
            height_emu = int(round(width_emu * pixel_h / pixel_w))

        media_name = f"word/media/fig_{number:02d}.png"
        self.media.append((media_name, source.read_bytes()))
        rid = f"rId{self._next_rid}"
        self._next_rid += 1
        self.relationships.append((rid, f"media/fig_{number:02d}.png"))

        drawing = (
            "<w:r><w:drawing>"
            '<wp:inline distT="0" distB="0" distL="0" distR="0">'
            f'<wp:extent cx="{width_emu}" cy="{height_emu}"/>'
            f'<wp:docPr id="{9000 + number}" name="Figure {number}" '
            f"descr={quoteattr(caption[:250])}/>"
            "<wp:cNvGraphicFramePr>"
            '<a:graphicFrameLocks xmlns:a="'
            + A_NS
            + '" noChangeAspect="1"/>'
            "</wp:cNvGraphicFramePr>"
            '<a:graphic xmlns:a="'
            + A_NS
            + '"><a:graphicData uri="'
            + PIC_NS
            + '"><pic:pic xmlns:pic="'
            + PIC_NS
            + '">'
            "<pic:nvPicPr>"
            f'<pic:cNvPr id="{9000 + number}" name="fig_{number:02d}.png"/>'
            '<pic:cNvPicPr><a:picLocks noChangeAspect="1"/></pic:cNvPicPr>'
            "</pic:nvPicPr>"
            "<pic:blipFill>"
            f'<a:blip r:embed="{rid}"/>'
            "<a:stretch><a:fillRect/></a:stretch>"
            "</pic:blipFill>"
            "<pic:spPr>"
            f'<a:xfrm><a:off x="0" y="0"/><a:ext cx="{width_emu}" cy="{height_emu}"/></a:xfrm>'
            '<a:prstGeom prst="rect"><a:avLst/></a:prstGeom>'
            "</pic:spPr>"
            "</pic:pic></a:graphicData></a:graphic>"
            "</wp:inline></w:drawing></w:r>"
        )
        figure_para = (
            "<w:p>"
            + ppr(
                size=24,
                jc="center",
                before=120,
                after=60,
                line=240,
                first_line=0,
                left=0,
                keep_next=True,
                keep_lines=True,
            )
            + drawing
            + "</w:p>"
        )

        caption = caption.strip()
        if not caption:
            caption = f"Fig. {number}."
        cm = re.match(r"^(Fig\.\s*\d+\.)\s*(.*)$", caption, re.I)
        if cm:
            caption_runs = run(cm.group(1) + " ", 21, bold=True) + inline(cm.group(2), 21)
        else:
            caption_runs = inline(caption, 21)
        caption_para = para(
            caption_runs,
            size=21,
            jc="both",
            before=0,
            after=140,
            line=280,
            first_line=0,
            left=0,
            keep_lines=True,
        )
        return figure_para + caption_para

    def _resolve_figure(self, file_value: str) -> Path:
        if not file_value:
            raise BuildError("figure directive is missing file=...")
        candidates: list[Path] = []
        raw = Path(file_value)
        if raw.is_absolute():
            candidates.append(raw)
        else:
            candidates.append(self.report_dir / raw)
        # The report may point at the SVG while the DOCX embeds the PNG.
        for candidate in list(candidates):
            if candidate.suffix.lower() != ".png":
                candidates.append(candidate.with_suffix(".png"))
                candidates.append(candidate.with_suffix(".PNG"))
        # Prefer the PNG even when the Markdown points at the SVG.
        for candidate in candidates:
            if candidate.is_file() and candidate.suffix.lower() == ".png":
                return candidate
        for candidate in candidates:
            if candidate.is_file():
                return candidate
        tried = ", ".join(str(c) for c in candidates)
        raise BuildError(f"figure file not found (tried: {tried})")

    @staticmethod
    def _parse_width(value: str) -> float:
        if not value:
            return MAX_FIGURE_WIDTH_CM
        m = re.search(r"[-+]?\d*\.?\d+", value)
        if not m:
            return MAX_FIGURE_WIDTH_CM
        width = float(m.group(0))
        if "%" in value:
            width = MAX_FIGURE_WIDTH_CM * width / 100.0
        if width <= 0:
            width = MAX_FIGURE_WIDTH_CM
        return min(width, MAX_FIGURE_WIDTH_CM)

    # -- code listings ---------------------------------------------------
    def add_listing(
        self,
        code_lines: list[str],
        *,
        title: str,
        filename: str = "",
        lang: str = "",
    ) -> str:
        self.listing_no += 1
        if not title:
            title = f"Listing {self.listing_no}"
        total = max(1, len(code_lines))
        number_width = max(2, len(str(total)))

        header_runs = run(title, 17, bold=True)
        if filename:
            header_runs += (
                '<w:r><w:rPr><w:rFonts w:ascii="'
                + TNR
                + '" w:hAnsi="'
                + TNR
                + '" w:cs="'
                + TNR
                + '"/><w:i/><w:iCs/><w:sz w:val="15"/><w:szCs w:val="15"/></w:rPr>'
                "<w:tab/></w:r>"
                + run(filename, 15, italic=True, color="475569")
            )
        header_para = (
            "<w:p>"
            + ppr(
                size=17,
                jc="left",
                before=0,
                after=0,
                line=240,
                first_line=0,
                left=0,
                tabs=[("right", TEXT_WIDTH_TWIPS - 180)],
            )
            + header_runs
            + "</w:p>"
        )
        header_cell = table_cell(
            header_para,
            TEXT_WIDTH_TWIPS,
            borders=(
                "<w:tcBorders>"
                + border("top", sz=12, color=INK)
                + border("left", val="none", color="auto")
                + border("bottom", sz=4, color=MUTED)
                + border("right", val="none", color="auto")
                + "</w:tcBorders>"
            ),
            fill="F1F5F9",
            margins=(70, 90, 60, 90),
            valign="center",
        )

        body_paras: list[str] = []
        if not code_lines:
            code_lines = [""]
        # OOXML stores font sizes in half-points; 8.2 pt is not representable
        # exactly, so the code body uses the nearest clean 8 pt.
        for idx, line in enumerate(code_lines, start=1):
            line = line.rstrip("\n")
            number_text = f"{idx:>{number_width}}  "
            runs = run(number_text, 16, font=MONO, color=MUTED)
            # Preserve tabs as real Word tabs; leading spaces are preserved by
            # xml:space="preserve" in run().
            for tab_idx, part in enumerate(line.split("\t")):
                if tab_idx:
                    runs += (
                        "<w:r><w:rPr>"
                        f'<w:rFonts w:ascii="{MONO}" w:hAnsi="{MONO}" w:cs="{MONO}"/>'
                        '<w:sz w:val="16"/><w:szCs w:val="16"/></w:rPr><w:tab/></w:r>'
                    )
                if part:
                    runs += run(part, 16, font=MONO, color=INK)
            if not line:
                runs += run(" ", 16, font=MONO, color=INK)
            body_paras.append(
                "<w:p>"
                + ppr(
                    size=16,
                    jc="left",
                    before=0,
                    after=0,
                    line=220,
                    first_line=0,
                    left=0,
                )
                + runs
                + "</w:p>"
            )
        body_cell = table_cell(
            "".join(body_paras),
            TEXT_WIDTH_TWIPS,
            borders=(
                "<w:tcBorders>"
                + border("top", val="none", color="auto")
                + border("left", val="none", color="auto")
                + border("bottom", sz=12, color=INK)
                + border("right", val="none", color="auto")
                + "</w:tcBorders>"
            ),
            fill="FAFAFA",
            margins=(60, 90, 90, 90),
            valign="top",
        )

        table = (
            "<w:tbl>"
            "<w:tblPr>"
            f'<w:tblW w:w="{TEXT_WIDTH_TWIPS}" w:type="dxa"/>'
            '<w:jc w:val="center"/><w:tblInd w:w="0" w:type="dxa"/>'
            + none_borders()
            + '<w:tblLayout w:type="fixed"/>'
            "<w:tblCellMar>"
            '<w:top w:w="0" w:type="dxa"/><w:left w:w="0" w:type="dxa"/>'
            '<w:bottom w:w="0" w:type="dxa"/><w:right w:w="0" w:type="dxa"/>'
            "</w:tblCellMar>"
            '<w:tblLook w:val="04A0" w:firstRow="1" w:lastRow="0" '
            'w:firstColumn="0" w:lastColumn="0" w:noHBand="0" w:noVBand="0"/>'
            "</w:tblPr>"
            f'<w:tblGrid><w:gridCol w:w="{TEXT_WIDTH_TWIPS}"/></w:tblGrid>'
            + table_row([header_cell], header=True, cant_split=True)
            + table_row([body_cell], header=False, cant_split=True)
            + "</w:tbl>"
        )
        return table


class MarkdownRenderer:
    def __init__(self, builder: Builder):
        self.builder = builder
        self.warnings: list[str] = []

    # -- directive helpers ----------------------------------------------
    @staticmethod
    def parse_directive(line: str) -> tuple[str, dict[str, str]] | None:
        m = re.match(r"^\s*:::([A-Za-z][\w-]*)\s*(?:\{(.*)\})?\s*$", line)
        if not m:
            return None
        name = m.group(1).lower()
        attrs: dict[str, str] = {}
        body = m.group(2) or ""
        for am in re.finditer(r'([A-Za-z_][\w-]*)\s*=\s*"([^"]*)"', body):
            attrs[am.group(1).lower()] = am.group(2)
        for am in re.finditer(r"([A-Za-z_][\w-]*)\s*=\s*'([^']*)'", body):
            attrs.setdefault(am.group(1).lower(), am.group(2))
        return name, attrs

    @staticmethod
    def collect_directive(lines: list[str], start: int) -> tuple[list[str], int]:
        body: list[str] = []
        i = start + 1
        while i < len(lines):
            if lines[i].strip() == ":::":
                return body, i + 1
            body.append(lines[i])
            i += 1
        return body, i

    # -- block detection --------------------------------------------------
    @staticmethod
    def is_block_start(line: str) -> bool:
        s = line.strip()
        if not s:
            return True
        if s.startswith("#") or s.startswith(":::") or s.startswith("```"):
            return True
        if s.startswith("|") or s.startswith("> "):
            return True
        if re.match(r"^[-*+]\s+", s):
            return True
        if re.match(r"^\*\*Table\s+\d+\b", s, re.I):
            return True
        if s in ("---", "***", "___"):
            return True
        return False

    # -- public rendering -------------------------------------------------
    def render(self, lines: list[str]) -> str:
        return self._render_blocks(lines, in_references=False)

    def _render_blocks(self, lines: list[str], *, in_references: bool) -> str:
        out: list[str] = []
        i = 0
        while i < len(lines):
            line = lines[i]
            s = line.strip()
            if not s:
                i += 1
                continue
            if s.startswith("<!--"):
                while i < len(lines) and "-->" not in lines[i]:
                    i += 1
                i += 1
                continue

            directive = self.parse_directive(line)
            if directive:
                name, attrs = directive
                body, i = self.collect_directive(lines, i)
                if name == "figure":
                    caption = attrs.get("caption", "")
                    if not caption:
                        caption = " ".join(x.strip() for x in body if x.strip())
                    out.append(
                        self.builder.add_figure(
                            attrs.get("file", ""),
                            attrs.get("width", str(MAX_FIGURE_WIDTH_CM)),
                            caption,
                        )
                    )
                elif name == "listing":
                    code_lines, lang = self._extract_fenced_code(body)
                    out.append(
                        self.builder.add_listing(
                            code_lines,
                            title=attrs.get("title", ""),
                            filename=attrs.get("file", ""),
                            lang=lang,
                        )
                    )
                else:
                    # Unknown directive: render its body as ordinary prose.
                    out.append(self._render_blocks(body, in_references=in_references))
                continue

            if s.startswith("```"):
                code_lines, i = self._collect_fence(lines, i)
                out.append(
                    self.builder.add_listing(
                        code_lines, title="Code excerpt", filename="", lang=s[3:].strip()
                    )
                )
                continue

            heading = re.match(r"^(#{1,6})\s+(.*?)\s*#*\s*$", line)
            if heading:
                level = len(heading.group(1))
                text = heading.group(2).strip()
                if level == 1:
                    out.append(
                        para(
                            inline(text, 30, bold=True),
                            size=30,
                            bold=True,
                            jc="left",
                            before=240,
                            after=120,
                            first_line=0,
                            left=0,
                            keep_next=True,
                            outline=0,
                        )
                    )
                elif level == 2:
                    out.append(
                        para(
                            inline(text, 24, bold=True),
                            size=24,
                            bold=True,
                            jc="left",
                            before=180,
                            after=80,
                            first_line=0,
                            left=0,
                            keep_next=True,
                            outline=1,
                        )
                    )
                else:
                    out.append(
                        para(
                            inline(text, 23, bold=True),
                            size=23,
                            bold=True,
                            jc="left",
                            before=120,
                            after=60,
                            first_line=0,
                            left=0,
                            keep_next=True,
                            outline=2,
                        )
                    )
                i += 1
                continue

            table_label = re.match(r"^\*\*(Table\s+\d+)\b(.*?)\*\*\s*$", s, re.I)
            if table_label:
                i, table_xml = self._render_table_block(lines, i, table_label)
                out.append(table_xml)
                continue

            if s.startswith("|"):
                i, table_xml = self._render_pipe_block(lines, i)
                out.append(table_xml)
                continue

            if re.match(r"^[-*+]\s+", s):
                indent = len(line) - len(line.lstrip(" "))
                level = min(3, indent // 2)
                text = re.sub(r"^[-*+]\s+", "", s, count=1)
                out.append(
                    para(
                        run("\u2022  ", 23) + inline(text, 23),
                        size=23,
                        jc="both",
                        before=0,
                        after=40,
                        line=320,
                        left=420 + 210 * level,
                        hanging=210,
                    )
                )
                i += 1
                continue

            if s.startswith(">"):
                text = re.sub(r"^>\s?", "", s)
                out.append(
                    para(
                        inline(text, 24),
                        size=24,
                        jc="both",
                        before=0,
                        after=60,
                        line=340,
                        left=420,
                        first_line=0,
                    )
                )
                i += 1
                continue

            if in_references and re.match(r"^\[\d+\]", s):
                entry = [s]
                i += 1
                while i < len(lines):
                    nxt = lines[i].strip()
                    if not nxt:
                        break
                    if re.match(r"^\[\d+\]", nxt) or nxt.startswith("#"):
                        break
                    entry.append(nxt)
                    i += 1
                text = " ".join(entry)
                out.append(
                    para(
                        inline(text, 21),
                        size=21,
                        jc="left",
                        before=0,
                        after=60,
                        line=280,
                        left=420,
                        hanging=420,
                        keep_lines=True,
                    )
                )
                continue

            # Ordinary paragraph: gather continuation lines.
            parts = [s]
            i += 1
            while i < len(lines):
                nxt = lines[i]
                if self.is_block_start(nxt):
                    break
                parts.append(nxt.strip())
                i += 1
            text = " ".join(parts)
            # Paragraphs containing long unbreakable hex digests avoid wide justification rivers.
            has_long_hash = re.search(r"[0-9a-f]{32,}", text) is not None
            out.append(
                para(
                    inline(text, 24),
                    size=24,
                    jc="left" if has_long_hash else "both",
                    before=0,
                    after=80,
                    line=360,
                    first_line=480,
                )
            )
        return "".join(out)

    # -- tables -----------------------------------------------------------
    def _render_table_block(
        self, lines: list[str], start: int, label_match: re.Match[str]
    ) -> tuple[int, str]:
        label = label_match.group(1)
        inline_title = label_match.group(2).strip()
        title = ""
        i = start + 1
        if inline_title:
            title = strip_outer_emphasis(inline_title.lstrip(":. ").strip())
        else:
            while i < len(lines) and not lines[i].strip():
                i += 1
            if i < len(lines):
                tm = re.match(r"^\*(?!\*)(.+?)\*\s*$", lines[i].strip())
                if tm:
                    title = tm.group(1).strip()
                    i += 1
        while i < len(lines) and not lines[i].strip():
            i += 1
        if i >= len(lines) or not lines[i].strip().startswith("|"):
            # Not a real table: at least keep a readable caption.
            out = para(
                inline(label, 20, bold=True),
                size=20,
                jc="left",
                before=160,
                after=20,
                keep_next=True,
            )
            if title:
                out += para(
                    inline(title, 20),
                    size=20,
                    jc="left",
                    before=0,
                    after=60,
                    keep_next=True,
                )
            self.warnings.append(f"{label}: caption found without a pipe table")
            return i, out

        rows: list[list[str]] = []
        while i < len(lines) and lines[i].strip().startswith("|"):
            rows.append(split_table_row(lines[i]))
            i += 1
        out = para(
            inline(label, 20, bold=True),
            size=20,
            bold=True,
            jc="left",
            before=160,
            after=20,
            first_line=0,
            left=0,
            keep_next=True,
        )
        if title:
            out += para(
                inline(title, 20),
                size=20,
                jc="left",
                before=0,
                after=60,
                first_line=0,
                left=0,
                keep_next=True,
                keep_lines=True,
            )
        out += render_pipe_table(rows)
        out += para("", size=12, before=0, after=80, line=240)
        return i, out

    def _render_pipe_block(self, lines: list[str], start: int) -> tuple[int, str]:
        rows: list[list[str]] = []
        i = start
        while i < len(lines) and lines[i].strip().startswith("|"):
            rows.append(split_table_row(lines[i]))
            i += 1
        out = render_pipe_table(rows)
        out += para("", size=12, before=0, after=80, line=240)
        return i, out

    # -- figures/code helpers --------------------------------------------
    @staticmethod
    def _collect_fence(lines: list[str], start: int) -> tuple[list[str], int]:
        fence = lines[start].strip()
        marker = fence[:3]
        body: list[str] = []
        i = start + 1
        while i < len(lines):
            if lines[i].strip().startswith(marker):
                return body, i + 1
            body.append(lines[i])
            i += 1
        return body, i

    def _extract_fenced_code(self, body: list[str]) -> tuple[list[str], str]:
        for idx, line in enumerate(body):
            if line.strip().startswith("```"):
                lang = line.strip()[3:].strip()
                code = body[idx + 1 :]
                while code and code[-1].strip().startswith("```"):
                    code = code[:-1]
                # Stop at a closing fence if present.
                for j, candidate in enumerate(code):
                    if candidate.strip().startswith("```"):
                        code = code[:j]
                        break
                return code, lang
        # No fence: every non-empty line is code.
        return [line for line in body], ""


# --------------------------------------------------------------------------
# Cover page, abstract, footer
# --------------------------------------------------------------------------


def cover_table(metadata: dict[str, str]) -> str:
    rows = [
        ("Course Name", metadata["course_name"]),
        ("School", metadata["school"]),
        ("Major", metadata["major"]),
        ("Year", metadata["year"]),
        ("Class", metadata["class_name"]),
        ("Student Name", metadata["student_name"]),
        ("Student ID", metadata["student_id"]),
    ]
    label_w, value_w = 2500, 5100
    out = [
        "<w:tbl>",
        "<w:tblPr>",
        f'<w:tblW w:w="{label_w + value_w}" w:type="dxa"/>',
        '<w:jc w:val="center"/>',
        '<w:tblInd w:w="0" w:type="dxa"/>',
        none_borders(),
        '<w:tblLayout w:type="fixed"/>',
        "<w:tblCellMar>"
        '<w:top w:w="0" w:type="dxa"/><w:left w:w="80" w:type="dxa"/>'
        '<w:bottom w:w="0" w:type="dxa"/><w:right w:w="80" w:type="dxa"/>'
        "</w:tblCellMar>",
        '<w:tblLook w:val="04A0" w:firstRow="0" w:lastRow="0" '
        'w:firstColumn="0" w:lastColumn="0" w:noHBand="1" w:noVBand="1"/>',
        "</w:tblPr>",
        f'<w:tblGrid><w:gridCol w:w="{label_w}"/><w:gridCol w:w="{value_w}"/></w:tblGrid>',
    ]
    for label, value in rows:
        label_para = (
            "<w:p>"
            + ppr(
                size=28,
                jc="left",
                before=0,
                after=0,
                line=360,
                first_line=0,
                left=0,
            )
            + run(label, 28)
            + "</w:p>"
        )
        value_para = (
            "<w:p>"
            + ppr(
                size=28,
                jc="left",
                before=0,
                after=0,
                line=360,
                first_line=0,
                left=0,
            )
            + run(value, 28, bold=True, underline=True)
            + "</w:p>"
        )
        out.append(
            table_row(
                [
                    table_cell(
                        label_para,
                        label_w,
                        margins=(20, 0, 20, 0),
                        valign="center",
                    ),
                    table_cell(
                        value_para,
                        value_w,
                        margins=(20, 0, 20, 0),
                        valign="center",
                    ),
                ],
                cant_split=True,
                height=460,
            )
        )
    out.append("</w:tbl>")
    return "".join(out)


def cover_xml(metadata: dict[str, str], title: str) -> str:
    out: list[str] = []
    # Heading from the template: 22 pt, centred, underlined.
    out.append(
        para(
            run("Final Course Report", 44, underline=True),
            size=44,
            jc="center",
            before=80,
            after=240,
            line=440,
            first_line=0,
        )
    )
    # Title label plus a balanced two/three-line title.
    out.append(
        para(
            run("Title:", 32),
            size=32,
            jc="center",
            before=280,
            after=60,
            line=300,
            first_line=0,
        )
    )
    title_lines = balanced_lines(title)
    title_runs: list[str] = []
    for idx, line in enumerate(title_lines):
        if idx:
            title_runs += (
                '<w:r><w:rPr><w:rFonts w:ascii="'
                + TNR
                + '" w:hAnsi="'
                + TNR
                + '" w:cs="'
                + TNR
                + '"/><w:b/><w:bCs/><w:sz w:val="32"/><w:szCs w:val="32"/>'
                '<w:u w:val="single"/></w:rPr><w:br/></w:r>'
            )
        title_runs += run(line, 32, bold=True, underline=True)
    out.append(
        para(
            "".join(title_runs),
            size=32,
            bold=True,
            jc="center",
            before=0,
            after=180,
            line=300,
            first_line=0,
        )
    )
    # Push the metadata block into the lower half of the page.
    out.append(para("", size=24, before=360, after=0, line=240))
    out.append(cover_table(metadata))
    out.append(
        para(
            run(metadata["date"], 24),
            size=24,
            jc="center",
            before=600,
            after=0,
            line=280,
            first_line=0,
        )
    )
    out.append(page_break_para())
    return "".join(out)


def abstract_xml(
    heading: str,
    paragraphs: list[str],
    keywords: str,
    sectpr: str,
) -> str:
    out: list[str] = [
        para(
            run(heading, 32, bold=True),
            size=32,
            bold=True,
            jc="left",
            before=0,
            after=120,
            line=320,
            keep_next=True,
            first_line=0,
        )
    ]
    for paragraph in paragraphs:
        text = " ".join(paragraph.split())
        if not text:
            continue
        out.append(
            para(
                inline(text, 24),
                size=24,
                jc="both",
                before=0,
                after=80,
                line=360,
                first_line=480,
            )
        )
    if keywords:
        key_text = keywords.strip()
        if not key_text.endswith((".", ";", "。")):
            key_text += "."
        out.append(
            para(
                run("Key Words: ", 24, bold=True) + run(key_text, 24),
                size=24,
                jc="both",
                before=240,
                after=80,
                line=360,
                first_line=0,
            )
        )
    # The section-break paragraph must be empty and carry the preserved
    # sectPr so the front matter stays unnumbered.
    out.append(
        "<w:p><w:pPr>"
        '<w:spacing w:before="0" w:after="0" w:line="240" w:lineRule="auto"/>'
        '<w:rPr><w:rFonts w:ascii="'
        + TNR
        + '" w:hAnsi="'
        + TNR
        + '" w:cs="'
        + TNR
        + '"/><w:sz w:val="12"/><w:szCs w:val="12"/></w:rPr>'
        + sectpr
        + "</w:pPr></w:p>"
    )
    return "".join(out)


def footer_xml(student_id: str) -> bytes:
    # A borderless tab-stopped footer: ID on the left, "N | Page" on the right.
    rpr = (
        f'<w:rFonts w:ascii="{TNR}" w:hAnsi="{TNR}" w:cs="{TNR}"/>'
        '<w:sz w:val="19"/><w:szCs w:val="19"/>'
    )
    xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<w:ftr xmlns:w="{W_NS}" xmlns:r="{R_NS}">'
        "<w:p>"
        '<w:pPr>'
        f'<w:tabs><w:tab w:val="right" w:pos="{TEXT_WIDTH_TWIPS}"/></w:tabs>'
        '<w:spacing w:before="0" w:after="0" w:line="240" w:lineRule="auto"/>'
        '<w:ind w:left="0" w:right="0" w:firstLine="0"/>'
        '<w:jc w:val="left"/>'
        f"<w:rPr>{rpr}</w:rPr>"
        "</w:pPr>"
        f'<w:r><w:rPr>{rpr}</w:rPr><w:t xml:space="preserve">Student ID: {esc(student_id)}</w:t></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:tab/></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:fldChar w:fldCharType="begin"/></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:instrText xml:space="preserve"> PAGE </w:instrText></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:fldChar w:fldCharType="separate"/></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:t>1</w:t></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:fldChar w:fldCharType="end"/></w:r>'
        f'<w:r><w:rPr>{rpr}</w:rPr><w:t xml:space="preserve"> | Page</w:t></w:r>'
        "</w:p>"
        "</w:ftr>"
    )
    return xml.encode("utf-8")


# --------------------------------------------------------------------------
# Markdown splitting
# --------------------------------------------------------------------------


def extract_abstract(
    lines: list[str], front: dict[str, object]
) -> tuple[str, list[str], str, list[str]]:
    """Return (heading, abstract paragraphs, keywords, remaining body lines)."""
    heading = "Abstract"
    abstract_lines: list[str] = []
    body_start = 0
    found = False
    for idx, line in enumerate(lines):
        m = re.match(r"^#\s+(Abstract|摘\s*要)\s*$", line.strip(), re.I)
        if m:
            heading = "Abstract"
            found = True
            i = idx + 1
            while i < len(lines) and not re.match(r"^#\s+", lines[i]):
                abstract_lines.append(lines[i])
                i += 1
            body_start = i
            break

    if not found:
        raw = front.get("abstract")
        if isinstance(raw, str) and raw.strip():
            abstract_lines = raw.replace("\n\n", "\n\u0000\n").split("\n")
            abstract_lines = [
                part.replace("\u0000", "").strip()
                for part in " ".join(abstract_lines).split("\u0000")
                if part.strip()
            ]
        body_start = 0

    keywords = meta(front, "keywords", "key_words", "keyword")
    paragraphs: list[str] = []
    current: list[str] = []
    for line in abstract_lines:
        s = line.strip()
        km = re.match(r"^\*\*Key\s*Words:?\*\*\s*(.*)$", s, re.I) or re.match(
            r"^Key\s*Words:?\s*(.*)$", s, re.I
        )
        if km:
            if not keywords:
                keywords = km.group(1).strip()
            continue
        if not s:
            if current:
                paragraphs.append(" ".join(current))
                current = []
            continue
        if s.startswith("#"):
            continue
        current.append(s)
    if current:
        paragraphs.append(" ".join(current))
    return heading, paragraphs, keywords, lines[body_start:]


def extract_cover_metadata(front: dict[str, object], title: str) -> dict[str, str]:
    return {
        "course_name": meta(front, "course_name", "course", default=DEFAULTS["course_name"]),
        "school": meta(front, "school", "department", default=DEFAULTS["school"]),
        "major": meta(front, "major", "programme", "program", default=DEFAULTS["major"]),
        "year": meta(front, "year", default=DEFAULTS["year"]),
        "class_name": meta(
            front, "class_name", "class", "class_group", default=DEFAULTS["class_name"]
        ),
        "student_name": meta(
            front,
            "student_name",
            "author",
            "name",
            default=DEFAULTS["student_name"],
        ),
        "student_id": meta(
            front, "student_id", "studentid", "student_number", default=DEFAULTS["student_id"]
        ),
        "date": meta(front, "date", "submission_date", default=DEFAULTS["date"]),
        "title": title,
    }


# --------------------------------------------------------------------------
# Package build
# --------------------------------------------------------------------------


def resolve_template(cli_value: str | None) -> Path:
    if cli_value:
        path = Path(cli_value).expanduser()
        if not path.is_file():
            raise BuildError(f"template not found: {path}")
        return path
    env = os.environ.get("NUIST_REPORT_TEMPLATE")
    if env:
        path = Path(env).expanduser()
        if path.is_file():
            return path
    for candidate in TEMPLATE_CANDIDATES:
        if candidate.is_file():
            return candidate
    raise BuildError(
        "NUIST template not found; pass --template or set NUIST_REPORT_TEMPLATE "
        f"(tried: {', '.join(str(p) for p in TEMPLATE_CANDIDATES)})"
    )


def read_template(template: Path) -> tuple[dict[str, bytes], list[str]]:
    with zipfile.ZipFile(template, "r") as zf:
        names = zf.namelist()
        parts = {name: zf.read(name) for name in names}
    return parts, names


def build_package(
    *,
    template: Path,
    input_path: Path,
    output_docx: Path,
) -> dict[str, object]:
    markdown = input_path.read_text(encoding="utf-8")
    front, text = parse_front_matter(markdown)
    title = meta(
        front,
        "title",
        "report_title",
        default="Designing and Evaluating a Standalone Distributed Messaging Engine",
    )
    metadata = extract_cover_metadata(front, title)
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    heading, abstract_paras, keywords, body_lines = extract_abstract(lines, front)

    parts, names = read_template(template)
    doc_xml = parts["word/document.xml"].decode("utf-8")
    root_match = re.search(r"<w:document\b[^>]*>", doc_xml)
    body_match = re.search(r"<w:body\b[^>]*>", doc_xml)
    body_end = doc_xml.rfind("</w:body>")
    if not root_match or not body_match or body_end < 0:
        raise BuildError("template word/document.xml is missing w:document/w:body")
    body_inner = doc_xml[body_match.end() : body_end]
    elements = top_level_elements(body_inner)
    if len(elements) < 2 or elements[0][0] != "w:p" or elements[1][0] != "w:p":
        raise BuildError("template cover page paragraphs P00/P01 not found")
    cover_logos = elements[0][1] + elements[1][1]

    sectpr_front = None
    sectpr_final = None
    for name, fragment in elements:
        if name == "w:p" and "<w:sectPr" in fragment:
            sectpr_front = find_sectpr(fragment)
        elif name == "w:sectPr":
            sectpr_final = fragment
    if not sectpr_front or not sectpr_final:
        raise BuildError("template section properties (sectPr[0]/sectPr[1]) not found")

    rels_xml = parts["word/_rels/document.xml.rels"]
    future_ids = next_relationship_ids(rels_xml, 64)
    first_rid = int(re.match(r"rId(\d+)", future_ids[0]).group(1))
    builder = Builder(input_path.parent, first_rid)
    renderer = MarkdownRenderer(builder)

    ref_index = None
    for idx, line in enumerate(body_lines):
        if re.match(r"^#\s+References?\s*$", line.strip(), re.I):
            ref_index = idx
            break
    if ref_index is None:
        rendered_body = renderer.render(body_lines)
        reference_content = ""
    else:
        rendered_body = renderer.render(body_lines[:ref_index])
        ref_heading = body_lines[ref_index].strip()
        reference_lines = body_lines[ref_index + 1 :]
        reference_content = para(
            inline(re.sub(r"^#\s+", "", ref_heading), 30, bold=True),
            size=30,
            bold=True,
            jc="left",
            before=240,
            after=120,
            first_line=0,
            left=0,
            keep_next=True,
            outline=0,
        ) + renderer._render_blocks(reference_lines, in_references=True)

    assembled_body = (
        cover_logos
        + cover_xml(metadata, title)
        + abstract_xml(heading, abstract_paras, keywords, sectpr_front)
        + rendered_body
        + reference_content
        + sectpr_final
    )
    new_doc_xml = (
        doc_xml[: body_match.end()] + assembled_body + doc_xml[body_end:]
    ).encode("utf-8")

    # Validate the new document before touching the package.
    try:
        ET.fromstring(new_doc_xml)
    except ET.ParseError as exc:
        # Show a compact context window to make a malformed Markdown character
        # easy to find without dumping a multi-megabyte XML file.
        line, column = getattr(exc, "position", (1, 0))
        text = new_doc_xml.decode("utf-8", "replace").splitlines()
        context = text[line - 1][max(0, column - 160) : column + 160] if text else ""
        raise BuildError(
            f"generated word/document.xml is not well-formed: {exc}; context: {context!r}"
        ) from exc

    rels_new = update_relationships(
        rels_xml,
        remove_targets={"media/image5.wmf", "media/image6.wmf"},
        additions=builder.relationships,
    )
    content_types_new = update_content_types(parts["[Content_Types].xml"])

    # Remove unused sample images and the old footer; replace the footer with a
    # clean page-number strip.
    remove_parts = {
        "word/media/image5.wmf",
        "word/media/image6.wmf",
        "word/document.xml",
        "word/footer4.xml",
        "word/_rels/document.xml.rels",
        "[Content_Types].xml",
    }
    output_docx.parent.mkdir(parents=True, exist_ok=True)
    temp_docx = output_docx.with_name(output_docx.name + ".tmp")
    with zipfile.ZipFile(temp_docx, "w", zipfile.ZIP_DEFLATED) as zout:
        # Content types first is conventional and inexpensive.
        zout.writestr("[Content_Types].xml", content_types_new)
        for name in names:
            if name in remove_parts:
                continue
            data = parts[name]
            if name == "docProps/core.xml":
                data = update_core_properties(data, title, metadata["student_name"])
            zout.writestr(name, data)
        zout.writestr("word/document.xml", new_doc_xml)
        zout.writestr("word/footer4.xml", footer_xml(metadata["student_id"]))
        zout.writestr("word/_rels/document.xml.rels", rels_new)
        for media_name, media_data in builder.media:
            zout.writestr(media_name, media_data)

    validate_docx(temp_docx, expected_figures=builder.figure_no)
    temp_docx.replace(output_docx)

    stats = {
        "title": title,
        "figures": len(builder.media),
        "listings": builder.listing_no,
        "abstract_paragraphs": len(abstract_paras),
        "warnings": renderer.warnings,
        "docx": str(output_docx),
    }
    return stats


def validate_docx(path: Path, expected_figures: int | None = None) -> None:
    with zipfile.ZipFile(path, "r") as zf:
        bad = zf.testzip()
        if bad:
            raise BuildError(f"corrupt DOCX zip entry: {bad}")
        names = set(zf.namelist())
        for required in (
            "[Content_Types].xml",
            "word/document.xml",
            "word/_rels/document.xml.rels",
            "word/footer4.xml",
        ):
            if required not in names:
                raise BuildError(f"DOCX is missing required part: {required}")
        if expected_figures is not None:
            embedded = sorted(n for n in names if n.startswith("word/media/fig_") and n.endswith(".png"))
            if len(embedded) != expected_figures:
                raise BuildError(
                    f"embedded figure count mismatch in DOCX package: {len(embedded)} media vs {expected_figures} figures"
                )

        # Every XML/rels part must parse.
        for name in names:
            if name.endswith(".xml") or name.endswith(".rels"):
                try:
                    ET.fromstring(zf.read(name))
                except ET.ParseError as exc:
                    raise BuildError(f"malformed XML in {name}: {exc}") from exc

        ctypes = ET.fromstring(zf.read("[Content_Types].xml"))
        png_default = any(
            (el.get("Extension") or "").lower() == "png"
            and (el.get("ContentType") or "") == "image/png"
            for el in ctypes
        )
        if not png_default:
            raise BuildError("[Content_Types].xml is missing the png default")

        rels = ET.fromstring(zf.read("word/_rels/document.xml.rels"))
        rel_map = {rel.get("Id"): rel.get("Target") for rel in rels}
        doc = ET.fromstring(zf.read("word/document.xml"))
        r_embed = f"{{{R_NS}}}embed"
        r_id = f"{{{R_NS}}}id"
        for el in doc.iter():
            for attr in (r_embed, r_id):
                rid = el.get(attr)
                if not rid:
                    continue
                if rid not in rel_map:
                    raise BuildError(f"document references missing relationship {rid}")
                target = rel_map[rid]
                if target is None:
                    raise BuildError(f"relationship {rid} has no target")
                if target.startswith("http"):
                    continue
                resolved = os.path.normpath(os.path.join("word", target)).replace("\\", "/")
                if resolved.startswith("../"):
                    resolved = resolved[3:]
                if resolved not in names:
                    raise BuildError(
                        f"relationship {rid} points at missing part {resolved}"
                    )

        # Two sections: unnumbered front matter and body starting at 1.
        sects = list(doc.iter(f"{{{W_NS}}}sectPr"))
        if len(sects) != 2:
            raise BuildError(f"expected 2 sectPr, found {len(sects)}")
        starts = []
        for sect in sects:
            num = sect.find(f"{{{W_NS}}}pgNumType")
            starts.append(None if num is None else num.get(f"{{{W_NS}}}start"))
        if starts[0] != "0" or starts[1] != "1":
            raise BuildError(f"unexpected page-number starts: {starts}")

        footer = zf.read("word/footer4.xml").decode("utf-8")
        if "Student ID:" not in footer or "PAGE" not in footer:
            raise BuildError("footer4.xml is missing the student ID or PAGE field")
        if "PAGE" not in footer or "| Page" not in footer:
            raise BuildError("footer4.xml is missing the page-number strip")


# --------------------------------------------------------------------------
# PDF export
# --------------------------------------------------------------------------


def export_pdf(docx_path: Path, pdf_path: Path) -> None:
    office = shutil.which("libreoffice") or shutil.which("soffice")
    if not office:
        raise BuildError("LibreOffice (libreoffice/soffice) is required to export the PDF")
    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    profile = tempfile.mkdtemp(prefix="nuist-lo-profile-")
    try:
        cmd = [
            office,
            "--headless",
            "--norestore",
            f"-env:UserInstallation=file://{profile}",
            "--convert-to",
            "pdf",
            "--outdir",
            str(pdf_path.parent),
            str(docx_path),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if proc.returncode != 0:
            raise BuildError(
                "LibreOffice PDF export failed: "
                + (proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}")
            )
        produced = pdf_path.parent / (docx_path.stem + ".pdf")
        if produced != pdf_path:
            if not produced.is_file():
                raise BuildError(f"LibreOffice did not produce {produced}")
            produced.replace(pdf_path)
        if not pdf_path.is_file() or pdf_path.stat().st_size == 0:
            raise BuildError(f"PDF export produced no output: {pdf_path}")
    finally:
        shutil.rmtree(profile, ignore_errors=True)


def pdf_page_count(pdf_path: Path) -> int | None:
    info = shutil.which("pdfinfo")
    if not info:
        return None
    try:
        proc = subprocess.run(
            [info, str(pdf_path)], capture_output=True, text=True, timeout=60
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    m = re.search(r"^Pages:\s+(\d+)", proc.stdout, re.M)
    return int(m.group(1)) if m else None


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def default_template_path() -> str | None:
    env = os.environ.get("NUIST_REPORT_TEMPLATE")
    if env:
        return env
    for candidate in TEMPLATE_CANDIDATES:
        if candidate.is_file():
            return str(candidate)
    return None


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build the NUIST final-course-report DOCX and PDF."
    )
    parser.add_argument(
        "--template",
        default=default_template_path(),
        help="Official NUIST Final_Report_Template.docx",
    )
    parser.add_argument(
        "--input",
        default=str(DEFAULT_INPUT),
        help="Markdown report source (default: %(default)s)",
    )
    parser.add_argument(
        "--output-docx",
        default=str(DEFAULT_DOCX),
        help="Output DOCX path (default: %(default)s)",
    )
    parser.add_argument(
        "--output-pdf",
        default=str(DEFAULT_PDF),
        help="Output PDF path (default: %(default)s)",
    )
    parser.add_argument(
        "--skip-pdf",
        action="store_true",
        help="Build the DOCX only (useful for fast OOXML checks)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        template = resolve_template(args.template)
        input_path = Path(args.input).expanduser().resolve()
        if not input_path.is_file():
            raise BuildError(f"report source not found: {input_path}")
        output_docx = Path(args.output_docx).expanduser().resolve()
        output_pdf = Path(args.output_pdf).expanduser().resolve()

        stats = build_package(
            template=template,
            input_path=input_path,
            output_docx=output_docx,
        )
        print(f"template : {template}")
        print(f"source   : {input_path}")
        print(f"docx     : {output_docx} ({output_docx.stat().st_size:,} bytes)")
        print(
            f"content  : {stats['figures']} figures, {stats['listings']} listings, "
            f"{stats['abstract_paragraphs']} abstract paragraph(s)"
        )
        for warning in stats["warnings"]:
            print(f"warning  : {warning}", file=sys.stderr)

        if not args.skip_pdf:
            export_pdf(output_docx, output_pdf)
            pages = pdf_page_count(output_pdf)
            suffix = f", {pages} pages" if pages is not None else ""
            print(f"pdf      : {output_pdf} ({output_pdf.stat().st_size:,} bytes{suffix})")
        return 0
    except BuildError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except subprocess.TimeoutExpired:
        print("error: LibreOffice PDF export timed out", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
