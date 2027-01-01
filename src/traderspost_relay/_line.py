"""One connection to TradersPost, for one kind of data of one person."""

import asyncio
import json
import logging
from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any

from traderspost import AuthenticationError, StreamFatalError, TradersPostError
from traderspost.stream_messages import AccessChanged, Message, Reconnecting, Subscribed
from traderspost.streaming import ConnectFactory, Endpoint, Socket, Stream, Subscription, websockets_connect

from traderspost_relay import _device
from traderspost_relay._device import Device, DeviceSubscription, Frame, text_of

if TYPE_CHECKING:
    from traderspost_relay._member import Member
    from traderspost_relay._sessions import Session

log = logging.getLogger("traderspost_relay")

_LONGEST_WAIT = 30
_STAND_IN = "traderspost-relay-"
"""What the SDK is told to subscribe to for a device. What the device asked for goes out in its place."""


class Line:
    """All devices of the person on this process and your own code share it. What a device subscribes to stays its own, so
    TradersPost sends each its own snapshot. Your own code gets the messages of the SDK. The devices get the frames as
    they came, see ``_Tapped``."""

    def __init__(self, member: "Member", endpoint: Endpoint) -> None:
        self._member = member
        self._endpoint = endpoint
        self._times = member.people.times
        self._client = member.people.api.client(self._access_token)
        self._stream: Stream | None = None
        self._using: Session | None = None  # the sign-in whose token this connection was opened with
        self._hello: Frame | None = None
        self._ready = asyncio.Event()  # set when there is a hello
        self._devices: set[Device] = set()
        self._last_left = 0.0
        self._count = 0
        # The subscriptions of devices: by their stand-in, by the id of the command that the SDK sent, and by the id that
        # TradersPost gave them.
        self._asked: dict[str, DeviceSubscription] = {}
        self._sent: dict[str, DeviceSubscription] = {}
        self._known: dict[str, DeviceSubscription] = {}
        # And those of your own code, by the id of the command and by the id that TradersPost gave them.
        self._own: set[str] = set()
        self._own_known: set[str] = set()
        self._running = member.people.work(self._run())

    def stop(self) -> None:
        self._member.people.end(self._running)

    async def _access_token(self) -> str:
        token, self._using = await self._member.token()

        return token

    async def _run(self) -> None:
        """Keeps the connection. The SDK connects again by itself, and this does when the SDK gives up, such as when the
        sign-in it used is over."""
        failures = 0
        while True:
            started = self._times.now()
            try:
                await self._connected()
            except TradersPostError as error:
                log.warning("The %s connection to TradersPost ended: %s", self._endpoint, error)
                await self._another(error)
            except Exception:
                log.exception("The %s connection to TradersPost ended", self._endpoint)
            finally:
                self._stream = None
                self.disconnect(_device.RESTART, "going_away")
            if self._times.now() - started > _LONGEST_WAIT:
                failures = 0
            await asyncio.sleep(min(_LONGEST_WAIT, 2 ** min(failures, 5)))
            failures += 1

    async def _connected(self) -> None:
        self._own, self._own_known = set(), set()
        # The SDK ends a stream when its last subscription was refused. A device first connects and then subscribes, so
        # there is one that is never sent.
        nobody = Subscription((f"{_STAND_IN}nobody",))
        subscriptions = [nobody, *self._member.owned(self._endpoint)]
        async with self._client.stream(self._endpoint, subscriptions, connect=_tapped(self)) as stream:
            self._stream = stream
            async for message in stream:
                self._take(message)

    async def _another(self, error: TradersPostError) -> None:
        """Moves on to another device of the person when TradersPost does not take the sign-in of this one any more."""
        if self._using is None:
            return
        if isinstance(error, AuthenticationError):
            await self._member.people.sessions.forget(self._using)
        elif isinstance(error, StreamFatalError) and error.close_code == _device.REMOVED:
            self._member.last(self._using)

    def _soon(self, do: Coroutine[Any, Any, Any]) -> None:
        """Tells the SDK something. It is not done by the one who asks: the SDK then also writes what others asked for, and
        that must not end with a device."""
        self._member.people.work(_quietly(do))

    # --- For your own code --------------------------------------------------------------------------------------------

    def subscribe(self, one: Subscription) -> None:
        # Without a stream it is asked for when there is one.
        if self._stream is not None:
            self._soon(self._stream.subscribe(one))

    def unsubscribe_owned(self, owned: list[Subscription]) -> None:
        if self._stream is not None:
            for one in owned:
                self._soon(self._stream.unsubscribe(one))
        self._own, self._own_known = set(), set()

    def _take(self, message: Message) -> None:
        if isinstance(message, Reconnecting):
            why = message.error or message.cause or message.close_code
            log.warning("The %s connection to TradersPost was lost, and is made again: %s", self._endpoint, why)
            self._own_known = set()
            # The devices would think that they are connected, with prices that are old. They connect again, and get a
            # snapshot.
            if message.close_code == _device.IDLE:
                self.disconnect(_device.IDLE, "idle")
            else:
                self.disconnect(_device.RESTART, "going_away")
        elif isinstance(message, Subscribed):
            if message.id in self._own:
                self._own_known.add(message.subscription_id)
        elif self._own_known and (
            isinstance(message, AccessChanged)
            or not self._own_known.isdisjoint(getattr(message, "subscriptions", None) or ())
        ):
            self._member.own.hear(message)

    # --- For the devices ----------------------------------------------------------------------------------------------

    def join(self, device: Device) -> asyncio.Event:
        """It is set when the device can be greeted."""
        self._devices.add(device)

        return self._ready

    @property
    def hello(self) -> Frame | None:
        """What TradersPost said when it greeted this server, or None when the connection was lost again."""
        return None if self._hello is None else dict(self._hello)

    def leave(self, device: Device) -> None:
        self._devices.discard(device)
        for one in list(device.subscriptions.values()):
            self.unsubscribe(one)
        self._last_left = self._times.now()

    @property
    def unused(self) -> bool:
        return not self._devices and self._times.now() - self._last_left >= self._times.linger

    def disconnect(self, code: int, reason: str, of: "Session | None" = None) -> None:
        """Disconnects the devices, or those of one sign-in."""
        for device in self._devices:
            if of is None or device.who is of:
                device.end(code, reason)
        if of is None:
            # What TradersPost called them ends with the connection.
            self._known, self._sent = {}, {}
            self._hello = None
            if self._ready.is_set():
                self._ready = asyncio.Event()

    def ask(self, one: DeviceSubscription) -> bool:
        """Subscribes for a device, or once more for a resync. It says False when the connection was lost."""
        if self._stream is None or self._hello is None:
            return False
        self._count += 1
        one.stand_in = Subscription((f"{_STAND_IN}{self._count}",))
        one.device.subscriptions[one.id] = one
        self._asked[one.stand_in.channels[0]] = one
        self._soon(self._stream.subscribe(one.stand_in))

        return True

    def unsubscribe(self, one: DeviceSubscription) -> None:
        if self._stream is not None:
            self._soon(self._stream.unsubscribe(one.stand_in))
        self._asked.pop(one.stand_in.channels[0], None)
        self._sent.pop(one.sent, None)
        self._known.pop(one.known, None)
        one.device.subscriptions.pop(one.id, None)

    def command(self, text: str) -> str | None:
        """What is sent to TradersPost in place of a command of the SDK, or None for nothing."""
        command = json.loads(text)
        if command["op"] != "subscribe":
            return text
        channel = command["channels"][0] if command["channels"] else ""
        if not channel.startswith(_STAND_IN):
            self._own.add(command["id"])

            return text
        one = self._asked.get(channel)
        if one is None:
            return None
        one.sent = command["id"]
        self._sent[one.sent] = one

        return text_of({**one.command, "id": one.sent})

    def heard(self, text: str | bytes) -> str | bytes:
        """Gives a frame of TradersPost to the devices it is for, and says what the SDK gets of it."""
        try:
            frame = json.loads(text)
        except (ValueError, RecursionError):
            return text
        if not isinstance(frame, dict):
            return text
        match frame.get("type"):
            case "hello":
                self._hello = frame
                self._ready.set()
            case "subscribed":
                self._subscribed(frame)
                # The SDK needs the ids. Without them it cannot unsubscribe, and it drops them when it cannot read
                # something else in there.
                return text_of({name: frame.get(name) for name in ("type", "id", "subscription_id")})
            case "error":
                self._refused(frame)
            case "unsubscribed":
                # Only one that ended by itself is news: the others were asked for, and are answered already.
                one = self._known.get(_string(frame, "subscription_id"))
                if one is not None:
                    self.unsubscribe(one)
                    frame.pop("id", None)
                    one.device.write({**frame, "subscription_id": one.id})
            case "pong" | "reauthorized" | "goodbye":
                pass
            case "access.changed":
                for device in self._devices:
                    device.write(frame)
            case _:
                self._event(frame)

        return text

    def _subscribed(self, frame: Frame) -> None:
        one = self._sent.get(_string(frame, "id"))
        if one is None:
            return
        one.known = _string(frame, "subscription_id")
        self._known[one.known] = one
        # After a resync the device has its answer from the first time.
        if not one.again:
            one.device.write({**frame, "id": one.asked, "subscription_id": one.id})

    def _refused(self, frame: Frame) -> None:
        one = self._sent.get(_string(frame, "id"))
        if one is None:
            log.warning("TradersPost refused something: %s", _string(frame, "message"))

            return
        self.unsubscribe(one)
        one.device.write({**frame, "id": one.asked})

    def _event(self, frame: Frame) -> None:
        ids = frame.get("subscriptions")
        theirs: dict[Device, list[str]] = {}
        for id_ in ids if isinstance(ids, list) else []:
            one = self._known.get(id_) if isinstance(id_, str) else None
            if one is not None:
                theirs.setdefault(one.device, []).append(one.id)
                if one.again and frame.get("type") == "snapshot":
                    frame["reason"] = "client_requested"
        for device, mine in theirs.items():
            device.write(device.numbered({**frame, "subscriptions": mine}))


def _string(frame: Frame, name: str) -> str:
    value = frame.get(name)

    return value if isinstance(value, str) else ""


async def _quietly(do: Coroutine[Any, Any, Any]) -> None:
    try:
        await do
    except TradersPostError:
        pass  # the stream has just ended, and the next one begins anew


def _tapped(line: Line) -> ConnectFactory:
    inner = websockets_connect()

    async def connect(url: str, subprotocol: str, ticket: str) -> Socket:
        return _Tapped(await inner(url, subprotocol, ticket), line)

    return connect


class _Tapped:
    """Sits between the SDK and the connection to TradersPost. The SDK keeps the connection: sessions, tickets, pings,
    renewals, and how fast commands may come. Here the devices get the frames as they came, and their subscriptions go out
    as they asked for them."""

    def __init__(self, inner: Socket, line: Line) -> None:
        self._inner = inner
        self._line = line

    async def recv(self) -> str | bytes:
        return self._line.heard(await self._inner.recv())

    async def send(self, data: str) -> None:
        command = self._line.command(data)
        if command is not None:
            await self._inner.send(command)

    async def close(self, code: int = 1000) -> None:
        await self._inner.close(code)
