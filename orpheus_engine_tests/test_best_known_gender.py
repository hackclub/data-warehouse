from unittest.mock import MagicMock

import pytest

from orpheus_engine.defs.name_gender.names import gender_of_name
from orpheus_engine.defs.loops.definitions import _determine_best_known_gender


@pytest.mark.parametrize(
    "name_guess, self_reported, expected",
    [
        ("female", "Male", "male"),
        ("male", "Non-binary", "nonbinary"),
        ("female", "prefer not to say", None),
        ("female", "", "female"),
        ("gender-neutral", None, None),
        ("error", None, None),
    ],
)
def test_best_known_gender(name_guess, self_reported, expected):
    assert _determine_best_known_gender(name_guess, self_reported, MagicMock()) == expected


@pytest.mark.parametrize(
    "name, expected",
    [
        ("Mary Smith", "female"),
        ("ARJUN", "male"),
        ("José Garcia", "male"),
        ("Alex Kim", "male"),
        ("Yuki Tanaka", "gender-neutral"),
        ("浩然", "male"),
        ("민준", "male"),
        ("Seoyeon", "female"),
        ("Дмитрий", "male"),
        ("محمد", "male"),
        ("فاطمة", "female"),
        ("陽翔", "male"),
        ("Qzxv Nobody", "error"),
        ("", "error"),
    ],
)
def test_gender_of_name(name, expected):
    assert gender_of_name(name) == expected
