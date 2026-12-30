"""Putting held rows back, without flooding whoever reads the table.

The backlog is only known d batches late. Each batch releases `gain * old backlog` rows.
With too high a gain the loop reacts to a backlog that is long gone and starts to swing.
"""

import math
from collections import deque

LARGEST = 1e12


def gain_limit(d: int) -> float:
    """The loop q[k+1] = q[k] - gain * q[k-d] settles only below this gain."""
    return 2 * math.cos(d * math.pi / (2 * d + 1))


class ReplayLoop:
    def __init__(self, gain: float, d: int, spare: int) -> None:
        if not 0 < gain <= gain_limit(d) / 2:
            raise ValueError("the gain must be above 0 and at most half the stability limit")
        self.gain, self.spare = gain, spare
        self.backlog = 0
        self._seen: deque[int] = deque(maxlen=d + 1)

    def step(self, arrivals: int) -> int:
        """Add rows to the backlog and say how many go out in this batch."""
        self.backlog += arrivals
        self._seen.append(self.backlog)
        wanted = math.ceil(self.gain * self._seen[0])
        release = min(wanted, self.spare, self.backlog)
        self.backlog -= release
        return release


def ring(gain: float, d: int, steps: int) -> list[float]:
    """Distance of the backlog from its target after a push of 100 rows, without the
    limits that a real loop has. For the panel that lets a visitor go too far."""
    values = [100.0] * (d + 1)
    for _ in range(steps):
        following = values[-1] - gain * values[-1 - d]
        values.append(min(max(following, -LARGEST), LARGEST))
    return values[d:]
