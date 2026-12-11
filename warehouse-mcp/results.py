"""Render query rows for an MCP reply: a text table or JSON lines, bounded in size.

Long cells are cut to ``max_cell_chars`` and marked ``... [+N chars]``, so an agent
can see how much is missing and ask for the full value (max_cell_chars=0). However
large the cells, a reply stays under MAX_RESPONSE_CHARS: rows past that are left
for the next get_rows page, and a single cell is never longer than the reply limit.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Optional

# Characters in one reply's rows. About 25,000 tokens: enough for a page of wide
# rows or one long document, small enough not to swamp an agent's context.
MAX_RESPONSE_CHARS = 100_000
# The query tool's preview cuts cells at this many characters unless asked otherwise.
DEFAULT_PREVIEW_CELL_CHARS = 100
# Table columns are padded to the longest value, up to this width; longer values
# run past the column instead of widening every row.
TABLE_PAD_LIMIT = 100
FORMATS = ("table", "json")


@dataclass
class Rendered:
    text: str
    rows_shown: int
    cells_cut: int
    size_limited: bool


def _cap(max_cell_chars: Optional[int]) -> int:
    """The per-cell limit: max_cell_chars, or the reply limit when it is 0 or None."""
    if not max_cell_chars or max_cell_chars > MAX_RESPONSE_CHARS:
        return MAX_RESPONSE_CHARS
    return max_cell_chars


def cut_text(text: str, cap: int) -> tuple[str, bool]:
    if len(text) <= cap:
        return text, False
    return f"{text[:cap]}... [+{len(text) - cap} chars]", True


def _json_cell(value: Any, cap: int) -> tuple[Any, bool]:
    if value is None or isinstance(value, (bool, int, float)):
        return value, False
    if isinstance(value, str):
        return cut_text(value, cap)
    if isinstance(value, (dict, list)):
        encoded = json.dumps(value, default=str, ensure_ascii=False)
        if len(encoded) <= cap:
            return value, False
        return cut_text(encoded, cap)
    # Decimal, dates, UUIDs, bytes: their text form, exactly as PostgreSQL wrote it.
    return cut_text(str(value), cap)


def render_rows(
    rows: list[dict[str, Any]],
    columns: list[str],
    *,
    max_cell_chars: Optional[int] = None,
    fmt: str = "table",
    budget: int = MAX_RESPONSE_CHARS,
) -> Rendered:
    """Rows as a table (``fmt='table'``) or one JSON object per line (``fmt='json'``)."""
    if not rows:
        return Rendered("(no rows)", 0, 0, False)
    cap = _cap(max_cell_chars)
    cells_cut = 0

    if fmt == "json":
        lines = []
        for row in rows:
            obj = {}
            for col in columns:
                obj[col], cut = _json_cell(row.get(col), cap)
                cells_cut += cut
            lines.append(json.dumps(obj, default=str, ensure_ascii=False))
        header: list[str] = []
    else:
        str_rows = []
        for row in rows:
            cells = {}
            for col in columns:
                value = row.get(col)
                text = "NULL" if value is None else str(value)
                cells[col], cut = cut_text(text, cap)
                cells_cut += cut
            str_rows.append(cells)
        widths = {
            col: min(max([len(col)] + [len(r[col]) for r in str_rows]), TABLE_PAD_LIMIT)
            for col in columns
        }
        head = " | ".join(col.ljust(widths[col]) for col in columns)
        header = [head, "-" * len(head)]
        lines = [" | ".join(r[col].ljust(widths[col]) for col in columns) for r in str_rows]

    out = list(header)
    used = sum(len(line) + 1 for line in out)
    shown = 0
    size_limited = False
    for line in lines:
        if used + len(line) + 1 > budget:
            size_limited = True
            if shown == 0:
                # Always show something: the first row, cut to what fits.
                room = max(budget - used, 1000)
                out.append(f"{line[:room]}... [reply size limit]")
                shown = 1
            break
        out.append(line)
        used += len(line) + 1
        shown += 1
    return Rendered("\n".join(out), shown, cells_cut, size_limited)
