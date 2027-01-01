from unittest.mock import MagicMock, patch

import pytest

from orpheus_engine.defs.genderize.resources import GenderizeResource, GenderizeResult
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


def test_nomen_miss_falls_back_to_genderize():
    genderize = MagicMock(status_code=200)
    genderize.json.return_value = {"gender": "female", "probability": 0.99}
    with patch("requests.get", side_effect=[MagicMock(status_code=404), genderize]) as get:
        assert GenderizeResource(api_key="k").get_gender("Mary Smith", "US") == GenderizeResult.FEMALE
    assert get.call_args_list[0].args[0] == "https://nomen.sh/api/gender?name=Mary"
