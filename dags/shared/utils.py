from __future__ import annotations

import re
import unicodedata
from pathlib import Path
from typing import Union

import pandas as pd


_NULL_STRINGS = {"null", "none", "nan", "n/a"}


def replace_nulls_with_dash(df: pd.DataFrame) -> pd.DataFrame:
    """Replace null-like values with '-' for object columns.

    Notes:
        - We intentionally *do not* force numeric columns to strings,
          because rating aggregations in MongoDB expect numeric types.
        - This replaces both actual missing values (NaN/None) and string values like 'null'.
    """
    out = df.copy()
    obj_cols = out.select_dtypes(include=["object"]).columns

    if len(obj_cols) == 0:
        return out

    # Replace string 'null' like values (case-insensitive, surrounding spaces allowed)
    pattern = re.compile(r"^\s*(" + "|".join(_NULL_STRINGS) + r")\s*$", re.IGNORECASE)

    for col in obj_cols:
        series = out[col]
        # Replace strings
        series = series.map(lambda x: "-" if isinstance(x, str) and pattern.match(x) else x)
        # Replace actual NaNs
        series = series.fillna("-")
        out[col] = series

    return out


def _is_keep_char(ch: str) -> bool:
    """Keep letters, punctuation, and whitespace; drop symbols (emojis, etc.).

    This matches the requirement to leave only *text* and punctuation marks in the `content` column.
    """
    if ch.isspace():
        return True

    cat = unicodedata.category(ch)
    # Unicode categories: L* = letters, P* = punctuation
    if not cat:
        return False
    return cat[0] in {"L", "P"}


def clean_content_text(text: object) -> str:
    """Remove emojis / symbols from text, keeping text + punctuation.

    Keeps:
        - Letters (any language)
        - Punctuation marks
        - Whitespace (collapsed to single spaces)
    """
    if text is None or (isinstance(text, float) and pd.isna(text)):
        return "-"

    s = str(text)
    kept_chars = [ch for ch in s if _is_keep_char(ch)]
    cleaned = "".join(kept_chars)

    # Normalize whitespace
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned if cleaned else "-"


PathLike = Union[str, Path]


def ensure_dirs(*dirs: PathLike) -> None:
    """Create directories if they do not already exist."""
    for d in dirs:
        Path(d).mkdir(parents=True, exist_ok=True)
