"""
Guesses gender from a first name using a bundled table. Nothing leaves the machine.

`first_names.tsv.gz` is `name<TAB>F|M|N` (female, male, or neither side reaches 75%), sorted by UTF-8 bytes.
It combines the UCI "Gender by Name" dataset (CC BY 4.0), WGND 2.0 from WIPO (CC0 1.0) and,
for non-Latin spellings, Wikidata (CC0).
Rebuild it with `scripts/build_name_table.py`.
"""
import gzip
import unicodedata
from functools import lru_cache
from pathlib import Path

MALE = "male"
FEMALE = "female"
GENDER_NEUTRAL = "gender-neutral"  # neither side reaches the threshold
UNKNOWN = "error"  # not in the table; the value the old API integration stored for this case

_LABELS = {b"F": FEMALE, b"M": MALE, b"N": GENDER_NEUTRAL}


@lru_cache(maxsize=1)
def _table() -> bytes:
    # Millions of names: kept as one sorted blob (~45 MB) because a dict would take hundreds of MB
    return gzip.decompress(Path(__file__).with_name("first_names.tsv.gz").read_bytes())


def _find(name: str):
    """Binary search over the sorted lines. Returns the gender, or None if the name isn't there."""
    table, key = _table(), name.encode("utf-8")
    low, high = 0, len(table)
    while low < high:
        start = table.rfind(b"\n", 0, (low + high) // 2) + 1
        end = table.index(b"\n", start)
        found, label = table[start:end].split(b"\t")
        if found == key:
            return _LABELS[label]
        if found < key:
            low = end + 1
        else:
            high = start
    return None


def gender_of_name(name: str) -> str:
    """Looks up the first word of `name`. Returns MALE, FEMALE, GENDER_NEUTRAL or UNKNOWN."""
    words = (name or "").split()
    if not words:
        return UNKNOWN
    first = unicodedata.normalize("NFC", words[0]).lower()
    plain = "".join(c for c in unicodedata.normalize("NFKD", first) if not unicodedata.combining(c))
    # Dropping marks changes the name in some scripts (Japanese kana, for one), so only do it where it's safe
    strip_ok = unicodedata.name(first[0], "").startswith(("LATIN", "GREEK", "ARABIC"))
    return _find(first) or (strip_ok and _find(plain)) or UNKNOWN
