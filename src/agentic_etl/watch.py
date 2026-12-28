"""The audit watch: notices when released rows turn bad."""

import math

from agentic_etl.params import Params

GOOD, BAD, THRESHOLD = 0.01, 0.10, 9.0
STEP_WRONG = math.log(BAD / GOOD)
STEP_RIGHT = math.log((1 - BAD) / (1 - GOOD))


class AuditWatch:
    """A CUSUM on audited rows: 1% wrong against 10% wrong."""

    def __init__(self, p: Params) -> None:
        self.score = 0.0

    def add(self, audited: int, wrong: int) -> bool:
        """Book audit results. True means alarm."""
        step = wrong * STEP_WRONG + (audited - wrong) * STEP_RIGHT
        self.score = max(0.0, self.score + step)
        return self.score > THRESHOLD
