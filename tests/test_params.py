import dataclasses

import pytest

from agentic_etl.params import Params


def test_defaults_are_the_stated_values():
    assert dataclasses.asdict(Params()) == {
        "n": 500,
        "m": 30,
        "d": 3,
        "horizon": 60,
        "b": 100,
        "b_inner": 75,
        "alpha": 0.025,
        "candidates": 3,
        "theta_ok": 0.01,
        "gamma": 0.5,
        "prior": (0.5, 30.0),
    }


@pytest.mark.parametrize(
    "bad",
    [
        {"b_inner": 100, "b": 100},
        {"d": -1},
        {"n": 0},
        {"m": 0},
        {"m": 501},
        {"alpha": 0.0},
        {"gamma": 1.5},
        {"candidates": 0},
        {"theta_ok": 1.0},
        {"prior": (0.0, 30.0)},
    ],
)
def test_impossible_settings_are_refused(bad):
    with pytest.raises(ValueError):
        Params(**bad)


def test_params_cannot_be_changed_after_creation():
    with pytest.raises(dataclasses.FrozenInstanceError):
        Params().n = 1  # ty: ignore[invalid-assignment]
