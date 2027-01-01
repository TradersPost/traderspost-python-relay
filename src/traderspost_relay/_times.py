"""How long things last, in seconds."""

import time
from dataclasses import dataclass
from datetime import datetime, timezone

SIGN_IN = 600
SESSION = 30 * 24 * 3600
REGISTERED = 29 * 24 * 3600
"""TradersPost deletes an app that nobody signed in to for 30 days."""
RENEW_BEFORE = 60
"""A token that ends this soon is renewed first."""
CALL = 30
"""A call to TradersPost."""
STORE = 10
"""A question to the store."""
RENEWAL = CALL + 4 * STORE
"""A renewal is one call, a look in the store and a few tries to save, and no other process renews meanwhile."""


@dataclass
class Times:
    """Those that are shorter in the tests, which can also put the clock ahead."""

    linger: float = 30
    """How long a connection to TradersPost stays when the last device left. A page that is loaded again, or a short loss,
    then costs nothing."""
    claim_lasts: float = 60
    """A process that dies without a word keeps its people this long. Then another process goes on."""
    claim_every: float = 15
    check_every: float = 60
    """How long a process goes on with a sign-in that ended in another one."""
    finish: float = 5
    """What your own code has to finish when it must stop, before it is cancelled."""
    slowest_write: float = 10
    """A device that takes nothing for so long is cut off."""
    ahead: float = 0

    def now(self) -> float:
        return time.time() + self.ahead


def written(at: float) -> str:
    """A time as TradersPost writes it."""
    return datetime.fromtimestamp(at, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
