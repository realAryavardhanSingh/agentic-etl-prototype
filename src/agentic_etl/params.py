"""The settings of the controller, in one place."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Params:
    n: int = 500  # rows in a batch
    m: int = 30  # audited rows in a batch
    d: int = 3  # batches until an audit result arrives
    horizon: int = 60  # longest incident, in batches
    b: int = 100  # stated budget: wrong rows released during a trial
    b_inner: int = 75  # budget the controller works with
    alpha: float = 0.025  # error of the confidence sequences, split over the candidates
    candidates: int = 3  # repairs tried before a person decides
    theta_ok: float = 0.01  # acceptable share of wrong rows
    gamma: float = 0.5  # share of the remaining room used in one batch
    prior: tuple[float, float] = (0.5, 30.0)  # Beta mixture of the confidence sequence

    def __post_init__(self) -> None:
        checks = {
            "n must be positive": self.n > 0,
            "m must be between 1 and n": 0 < self.m <= self.n,
            "d must not be negative": self.d >= 0,
            "horizon must be positive": self.horizon > 0,
            "b_inner must be positive and below b": 0 < self.b_inner < self.b,
            "alpha must be between 0 and 1": 0 < self.alpha < 1,
            "candidates must be positive": self.candidates > 0,
            "theta_ok must be between 0 and 1": 0 < self.theta_ok < 1,
            "gamma must be between 0 and 1": 0 <= self.gamma <= 1,
            "prior must be two positive numbers": min(self.prior) > 0,
        }
        for message, holds in checks.items():
            if not holds:
                raise ValueError(message)
