"""What an app decides, and what its own code gets."""

import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field

import httpx
from traderspost import AsyncClient, Scope
from traderspost.stream_messages import Message
from traderspost.streaming import Subscription

from traderspost_relay.store import Store


@dataclass(frozen=True)
class Allow:
    """A call that the client may make."""

    method: str
    path: str
    """A regular expression for the whole path, such as ``/v1/connection-accounts/[^/]+/orders``."""
    _pattern: re.Pattern[str] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_pattern", re.compile(self.path))

    def matches(self, method: str, path: str) -> bool:
        return method == self.method and self._pattern.fullmatch(path) is not None


@dataclass(frozen=True, eq=False)
class Person:
    """A TradersPost account that is signed in, with the permissions it gave, on one or more devices."""

    account_id: str
    name: str
    client: AsyncClient
    """The SDK for this person, for your own calls."""
    _subscribe: Callable[[Subscription], None] = field(repr=False)

    def subscribe(self, subscription: Subscription) -> None:
        """Gets your own code live data, which ``Config.happened`` is told. Call it in ``Config.start``, or later while
        your own code runs."""
        self._subscribe(subscription)


@dataclass
class Change:
    """A call of the client that changes something."""

    who: Person
    method: str
    path: str
    body: bytes
    """What is sent: ``Config.before`` may change it."""
    status: int = 0
    """What TradersPost answered, for ``Config.after``."""
    answer: bytes = b""


@dataclass(frozen=True, kw_only=True)
class Config:
    """What an app decides."""

    name: str
    """What people see when they allow the app."""
    api: str
    """The address of TradersPost."""
    address: str
    """The public address of this server."""
    client_addresses: Sequence[str]
    """Where a sign-in may go back to."""
    allowed: Sequence[Allow]
    """The calls the client may make. Anything else is refused."""
    scopes: Sequence[Scope]
    """What the client may ask for."""

    store: Store | None = None
    """Keeps the sign-ins, so that they are still there after this server slept or started again, and shares them between
    processes. Without one they are in memory, which is for your own computer."""
    secret: str = field(default="", repr=False)
    """Encrypts what goes into the store: 32 characters or more, and the same in every process. With another one people
    sign in again."""

    always_on: bool = False
    """Keeps your own code running for everybody who is signed in, with no client connected. It needs a host that does not
    sleep. Without it your own code runs while a client of the person is connected, and then this server holds nothing
    open and can sleep."""
    start: Callable[[Person], Awaitable[None]] | None = None
    """Called when your own code begins for a person, before anything is heard: each time a client connects after there was
    none, and with ``always_on`` at the sign-in and when a process starts. Call ``who.subscribe()`` in it. With more than
    one process it runs in one of them."""
    happened: Callable[[Person, Message], Awaitable[None]] | None = None
    """Called with what ``who.subscribe()`` asked for, one message after the other. For one person it is never called twice
    at a time. When your own code must stop for the person, it has 5 seconds to finish and is then cancelled, as another
    process may go on with it."""
    before: Callable[[Change], Awaitable[None]] | None = None
    """Called before the client changes something. It can change the body, or refuse the call: ``raise Refused(...)``."""
    after: Callable[[Change], Awaitable[None]] | None = None
    """Called when TradersPost answered."""

    http_client: httpx.AsyncClient | None = None
    """Sends the calls. Leave it out: the one that is made here never sends a call twice."""
