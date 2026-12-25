"""CJK-width-aware plain-text tables for the CLI."""

from __future__ import annotations

import unicodedata


def display_width(text: str) -> int:
    """Terminal columns occupied by ``text`` (wide / fullwidth = 2)."""
    width = 0
    for ch in text:
        width += 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
    return width


def pad(text: str, width: int, align: str = "left") -> str:
    gap = max(0, width - display_width(text))
    if align == "right":
        return " " * gap + text
    if align == "center":
        left = gap // 2
        return " " * left + text + " " * (gap - left)
    return text + " " * gap


def render_table(headers: list[str], rows: list[list[str]],
                 aligns: list[str] | None = None) -> str:
    aligns = aligns or ["left"] * len(headers)
    widths = [display_width(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], display_width(str(cell)))
    lines = []
    lines.append("  ".join(pad(h, widths[i], aligns[i]) for i, h in enumerate(headers)).rstrip())
    lines.append("  ".join("-" * widths[i] for i in range(len(headers))))
    for row in rows:
        lines.append(
            "  ".join(pad(str(cell), widths[i], aligns[i]) for i, cell in enumerate(row)).rstrip()
        )
    return "\n".join(lines)
