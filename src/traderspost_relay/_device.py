"""The connection of a device. To it this server looks like the stream of TradersPost."""

import asyncio
import json
import logging
import time
from typing import TYPE_CHECKING, Any, TypeAlias

from starlette.websockets import WebSocket, WebSocketDisconnect
from traderspost.streaming import Endpoint, Subscription

from traderspost_relay._sessions import Session
from traderspost_relay._times import written
from traderspost_relay._vault import StoreFailed, make_secret

if TYPE_CHECKING:
    from traderspost_relay._devices import Devices
    from traderspost_relay._line import Line
    from traderspost_relay._member import Member

log = logging.getLogger("traderspost_relay")

# The close codes of the stream of TradersPost.
CLOSED = 1000
PROTOCOL = 4400
SESSION_ENDED = 4401
REMOVED = 4403
IDLE = 4410
RESTART = 4503
BEHIND = 4509

_LASTS = 15 * 60
"""A device shows this often that it may still see the account: TradersPost is asked with the token of that device."""
_SILENT = 75
"""A device pings every 20 seconds or so."""
_HELLO = 10
"""How long a device waits for the connection to TradersPost."""
_MOST_UNSENT = 1024
"""What a device may be behind before it is cut off. It then connects again and gets a snapshot."""
_RESYNC_EVERY = 5
"""TradersPost answers a repeated resync within 5 seconds with a refusal, and so does this server."""
_GOODBYE = 1

Frame: TypeAlias = dict[str, Any]
"""A message of the stream, so that what this server does not know goes on as it came."""


def text_of(frame: Frame) -> str:
    return json.dumps(frame, ensure_ascii=False, separators=(",", ":"))


class DeviceSubscription:
    def __init__(self, device: "Device", id_: str, asked: Any, command: Frame) -> None:
        self.device = device
        self.id = id_  # what the device calls it
        self.asked = asked  # the id of the command of the device
        self.command = command
        self.stand_in = Subscription(())
        # The id of the command that the SDK sent for it, and the id that TradersPost gave it. A resync gives it others.
        self.sent = ""
        self.known = ""
        self.again = False
        self.resynced = 0.0


class Device:
    def __init__(
        self, who: Session, member: "Member", endpoint: Endpoint, socket: WebSocket, devices: "Devices"
    ) -> None:
        self.who = who
        self.subscriptions: dict[str, DeviceSubscription] = {}  # by what the device calls them
        self._member = member
        self._endpoint = endpoint
        self._socket = socket
        self._devices = devices
        self._line: Line
        self._count = 0
        # Each device gets numbers of its own, without the gaps that the messages of others would leave.
        self._numbers: dict[tuple[Any, Any, Any], int] = {}
        self._unsent: asyncio.Queue[str] = asyncio.Queue()
        self._ended = asyncio.Event()
        self._code = CLOSED
        self._reason = ""
        self._expires: asyncio.TimerHandle | None = None

    async def serve(self) -> None:
        # It can have ended since the device asked.
        if self.who not in self._member.sessions:
            self.end(REMOVED, "access_removed")

            return await self._part()
        self._member.arrived()
        self._line = self._member.line(self._endpoint)
        ready = self._line.join(self)
        doing = [
            asyncio.create_task(do) for do in (self._read(ready), self._write_all(), self._check(), self._ended.wait())
        ]
        try:
            await asyncio.wait(doing, return_when=asyncio.FIRST_COMPLETED)
        finally:
            self.end(CLOSED, "")
            self._line.leave(self)
            self._member.device_left()
            if self._expires is not None:
                self._expires.cancel()
            for one in doing:
                one.cancel()
            for failed in await asyncio.gather(*doing, return_exceptions=True):
                if isinstance(failed, Exception) and not isinstance(failed, WebSocketDisconnect):
                    log.error("A device was disconnected", exc_info=failed)
        await self._part()

    def end(self, code: int, reason: str) -> None:
        if not self._ended.is_set():
            self._code, self._reason = code, reason
            self._ended.set()

    async def _part(self) -> None:
        """Says why before it closes, as TradersPost does."""
        goodbye = {"reason": self._reason}
        more = {"reconnect_after_ms": 1000} if self._code == RESTART else {}
        try:
            if self._code != CLOSED:
                text = text_of(self._frame("goodbye", None, **goodbye, **more))
                await asyncio.wait_for(self._socket.send_text(text), _GOODBYE)
            await asyncio.wait_for(self._socket.close(self._code, self._reason), _GOODBYE)
        except (asyncio.TimeoutError, WebSocketDisconnect, RuntimeError):
            pass  # it does not listen any more

    async def _check(self) -> None:
        """Ends the device when its person signed out in another process."""
        # Not "while True", here and below: before Python 3.12 asyncio.wait_for() can lose a cancel.
        while not self._ended.is_set():
            await asyncio.sleep(self._member.people.times.check_every)
            try:
                await self._member.people.sessions.find(self.who.key)
            except StoreFailed:
                pass  # it is asked again

    def _renew(self) -> None:
        """It may go on for a while, as it showed that it is still signed in."""
        if self._expires is not None:
            self._expires.cancel()
        self._expires = asyncio.get_running_loop().call_later(_LASTS, self.end, SESSION_ENDED, "session_expired")

    @staticmethod
    def _lasts() -> str:
        return written(time.time() + _LASTS)

    # --- What the device asks -----------------------------------------------------------------------------------------

    async def _read(self, ready: asyncio.Event) -> None:
        try:
            await asyncio.wait_for(ready.wait(), _HELLO)
        except asyncio.TimeoutError:
            return self.end(RESTART, "going_away")
        hello = self._line.hello
        if hello is None:
            return self.end(RESTART, "going_away")  # it was lost in the meantime
        self._renew()
        self.write({**hello, "session_id": make_secret(), "expires_at": self._lasts()})
        while not self._ended.is_set():
            try:
                message = await asyncio.wait_for(self._socket.receive(), _SILENT)
            except asyncio.TimeoutError:
                return
            if message["type"] != "websocket.receive":
                return
            try:
                asked = json.loads(message.get("text") or message.get("bytes") or "")
            except (ValueError, RecursionError):
                asked = None
            if not isinstance(asked, dict):
                return self.end(PROTOCOL, "protocol_error")
            await self._do(asked)

    async def _do(self, asked: Frame) -> None:
        id_, op, called = asked.get("id"), asked.get("op"), asked.get("subscription_id")
        one = self.subscriptions.get(called) if isinstance(called, str) else None
        match op:
            case "visibility":
                pass
            case "ping":
                self.write(self._frame("pong", id_))
            case "reauthorize":
                await self._reauthorize(id_, asked.get("ticket"))
            case "subscribe":
                self._count += 1
                if not self._line.ask(DeviceSubscription(self, f"sub-{self._count}", id_, asked)):
                    self.end(RESTART, "going_away")
            case "unsubscribe" | "resync" if one is None:
                self._refuse(id_, "not_found", "There is no such subscription.")
            case "unsubscribe" if one is not None:
                self._line.unsubscribe(one)
                self.write(self._frame("unsubscribed", id_, subscription_id=one.id))
            case "resync" if one is not None:
                if time.monotonic() - one.resynced < _RESYNC_EVERY and one.again:
                    return self._refuse(id_, "rate_limited", "Wait 5 seconds between two of these.")
                # Subscribed once more, which brings a snapshot for this device alone.
                self._line.unsubscribe(one)
                one.again, one.resynced = True, time.monotonic()
                if not self._line.ask(one):
                    self.end(RESTART, "going_away")
            case _:
                self._refuse(id_, "invalid_command", "This server does not know this command.")

    async def _reauthorize(self, id_: Any, ticket: Any) -> None:
        who = None
        try:
            who = await self._devices.take(ticket if isinstance(ticket, str) else "", self._endpoint)
        except StoreFailed as failed:
            log.warning("A device could not show that it is still signed in: %s", failed.why)
        if who is not self.who:
            return self._refuse(id_, "invalid_ticket", "Open a new streaming session.")
        self._renew()
        self.write(self._frame("reauthorized", id_, expires_at=self._lasts()))

    # --- What the device gets -----------------------------------------------------------------------------------------

    @staticmethod
    def _frame(type_: str, id_: Any, **more: Any) -> Frame:
        answers = {} if id_ is None or id_ == "" else {"id": id_}

        return {"type": type_, "ts": written(time.time()), **answers, **more}

    def _refuse(self, id_: Any, code: str, message: str) -> None:
        self.write(self._frame("error", id_, code=code, message=message))

    def numbered(self, frame: Frame) -> Frame:
        """Gives orders and positions the next number of their account. The parts of a snapshot share one."""
        if frame.get("seq") is None:
            return frame
        context = frame.get("context")
        context = context if isinstance(context, dict) else {}
        key = (str(context.get("connection_account_id")), str(context.get("mode")), str(frame.get("channel")))
        part = frame.get("part")
        if not isinstance(part, int) or part < 2:
            self._numbers[key] = self._numbers.get(key, 0) + 1

        return {**frame, "seq": self._numbers.get(key, 0)}

    def write(self, frame: Frame) -> None:
        """It never waits: one slow device must not hold up the others."""
        if self._ended.is_set():
            return
        if self._unsent.qsize() >= _MOST_UNSENT:
            return self.end(BEHIND, "slow_consumer")
        self._unsent.put_nowait(text_of(frame))

    async def _write_all(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            text = await self._unsent.get()
            late = loop.call_later(self._member.people.times.slowest_write, self.end, BEHIND, "slow_consumer")
            try:
                await self._socket.send_text(text)
            finally:
                late.cancel()
