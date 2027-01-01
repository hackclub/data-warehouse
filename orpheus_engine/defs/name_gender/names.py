"""
Guesses gender from a first name using a bundled table. Nothing leaves the machine.

`first_names.tsv.gz` is `name<TAB>female count<TAB>male count`, built from the UCI "Gender by Name" dataset
(https://archive.ics.uci.edu/dataset/591/gender+by+name, CC BY 4.0: government birth records from the US, UK,
Canada and Australia), keeping names with at least 20 records.
"""
import gzip
import unicodedata
from functools import lru_cache
from pathlib import Path

MALE = "male"
FEMALE = "female"
GENDER_NEUTRAL = "gender-neutral"  # neither side reaches the threshold
UNKNOWN = "error"  # not in the table; the value the old API integration stored for this case

PROBABILITY_THRESHOLD = 0.75


@lru_cache(maxsize=1)
def _table() -> dict:
    with gzip.open(Path(__file__).with_name("first_names.tsv.gz"), "rt", encoding="utf-8") as f:
        return {name: (int(female), int(male)) for name, female, male in (line.split("\t") for line in f)}


def gender_of_name(name: str) -> str:
    """Looks up the first word of `name`. Returns MALE, FEMALE, GENDER_NEUTRAL or UNKNOWN."""
    words = (name or "").split()
    if not words:
        return UNKNOWN
    first = unicodedata.normalize("NFC", words[0]).lower()
    plain = "".join(c for c in unicodedata.normalize("NFKD", first) if not unicodedata.combining(c))
    counts = _table().get(first) or _table().get(plain)
    if counts is None:
        return UNKNOWN
    female, male = counts
    if female / (female + male) >= PROBABILITY_THRESHOLD:
        return FEMALE
    if male / (female + male) >= PROBABILITY_THRESHOLD:
        return MALE
    return GENDER_NEUTRAL
