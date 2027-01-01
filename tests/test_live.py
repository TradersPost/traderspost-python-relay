import asyncio

import pytest
from traderspost.stream_messages import Message
from traderspost.streaming import Subscription
from websockets.exceptions import InvalidStatus

from tests.conftest import World, order, until
from traderspost_relay import Allow, Change, Person, _server
from traderspost_relay._times import Times


async def test_devices_share_one_connection_and_each_gets_only_its_own(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    one, two = await app.phone(token, "market"), await app.phone(token, "market")
    theirs = await world.fake.socket("market", 1)
    mine = await one.subscribe("quotes", symbols=["AAPL"], unheard={"of": 1.0})
    asked = await theirs.next("subscribe")
    assert (asked["symbols"], asked["unheard"]) == (["AAPL"], {"of": 1})
    other = await two.subscribe("quotes", "bars", symbols=["MSFT"])
    first, second = asked["given"], await theirs.subscribed()

    await theirs.say({"type": "quote", "subscriptions": [second], "symbol": "MSFT"})
    await theirs.say({"type": "quote", "subscriptions": [first, second], "symbol": "AAPL"})
    assert await one.next() == {"type": "quote", "subscriptions": [mine], "symbol": "AAPL"}
    assert await two.next() == {"type": "quote", "subscriptions": [other], "symbol": "MSFT"}
    assert await two.next() == {"type": "quote", "subscriptions": [other], "symbol": "AAPL"}
    assert world.fake.connections("market") == 1

    # What nobody asks for any more ends at TradersPost too.
    await two.ask(op="unsubscribe", id="u", subscription_id=other)
    got = await two.next()
    assert (got["type"], got["id"], got["subscription_id"]) == ("unsubscribed", "u", other)
    assert (await theirs.next("unsubscribe"))["subscription_id"] == second
    await one.close()
    assert (await theirs.next("unsubscribe"))["subscription_id"] == first


async def test_what_this_server_does_not_know_goes_on_as_it_came(world: World) -> None:
    app = await world.app()
    phone = await app.phone(await app.sign_in(), "market")
    mine = await phone.subscribe("quotes", symbols=["AAPL"])
    theirs = await world.fake.socket("market", 1)
    text = '{"type":"new.thing","subscriptions":["%s"],"price":101.0,"more":{},"none":[],"text":"é/x"}'
    await theirs.say(text % await theirs.subscribed())
    assert await phone.text() == text % mine


async def test_numbers_have_no_gaps_for_a_device(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    one = await app.phone(token, "trading")
    theirs = await world.fake.socket("trading", 1)
    await one.subscribe("orders")
    first = await theirs.subscribed()
    two = await app.phone(token, "trading")
    await two.subscribe("orders")
    second = await theirs.subscribed()
    await theirs.say(order(first, type="snapshot", part=1))
    await theirs.say(order(first, type="snapshot", part=2))
    await theirs.say(order(second, type="snapshot", part=1))
    await theirs.say(order(first, second))
    assert [(await one.next())["seq"] for _ in range(3)] == [1, 1, 2]
    assert [(await two.next())["seq"] for _ in range(2)] == [1, 2]


async def test_a_resync_brings_a_snapshot_to_that_device_alone(world: World) -> None:
    app = await world.app()
    phone = await app.phone(await app.sign_in(), "trading")
    theirs = await world.fake.socket("trading", 1)
    mine = await phone.subscribe("orders")
    first = await theirs.subscribed()
    await phone.ask(op="resync", id="r", subscription_id=mine)
    assert (await theirs.next("unsubscribe"))["subscription_id"] == first
    again = await theirs.subscribed()
    assert again != first
    await theirs.say(order(again, type="snapshot", reason="subscribed"))
    got = await phone.next()
    assert (got["type"], got["reason"], got["subscriptions"]) == ("snapshot", "client_requested", [mine])
    await phone.ask(op="resync", id="r2", subscription_id=mine)
    got = await phone.next()
    assert (got["id"], got["code"]) == ("r2", "rate_limited")
    await phone.ask(op="resync", id="r3", subscription_id="invented")
    assert (await phone.next())["code"] == "not_found"


async def test_a_refused_subscription_is_told_and_the_connection_stays(world: World) -> None:
    app = await world.app()
    phone = await app.phone(await app.sign_in(), "market")
    (await world.fake.socket("market", 1)).refuses = "nonsense"
    await phone.ask(op="subscribe", id="bad", channels=["nonsense"])
    got = await phone.next()
    assert (got["type"], got["id"], got["code"]) == ("error", "bad", "not_found")
    await phone.subscribe("quotes", symbols=["AAPL"])
    await phone.ask(op="dance", id="d")
    got = await phone.next()
    assert (got["id"], got["code"]) == ("d", "invalid_command")
    await phone.ask(op="ping", id="p")
    got = await phone.next()
    assert (got["type"], got["id"]) == ("pong", "p")
    assert world.fake.connections("market") == 1


async def test_a_subscription_that_traderspost_ends_is_told(world: World) -> None:
    app = await world.app()
    phone = await app.phone(await app.sign_in(), "market")
    mine = await phone.subscribe("quotes", symbols=["AAPL"])
    theirs = await world.fake.socket("market", 1)
    await theirs.say({"type": "unsubscribed", "id": "theirs", "subscription_id": await theirs.subscribed()})
    assert await phone.next() == {"type": "unsubscribed", "subscription_id": mine}


async def test_nonsense_ends_a_device(world: World) -> None:
    app = await world.app()
    phone = await app.phone(await app.sign_in(), "market")
    await phone._socket.send("nonsense")
    assert (await phone.next())["reason"] == "protocol_error"
    assert await phone.closed() == 4400


async def test_your_own_code_hears_with_no_device_connected(world: World) -> None:
    app = await world.with_own_code()
    await app.sign_in()
    trading = await world.fake.socket("trading", 1)
    await trading.say(order(await trading.subscribed()))
    await until(lambda: world.heard == ["order"], "an order")
    market = await world.fake.socket("market", 1)
    quote = {"type": "quote", "subscriptions": [await market.subscribed()], "symbol": "AAPL"}
    await market.say({**quote, "ts": "2026-01-01T00:00:00Z"})
    await until(lambda: world.heard == ["order", "quote"], "a price")
    assert len(world.fake.to("/v1/account")) == 1


async def test_an_error_in_your_own_code_does_not_stop_the_server(world: World) -> None:
    async def happened(who: Person, message: Message) -> None:
        world.heard.append(str(message.type))
        raise ValueError("your code is wrong")

    app = await world.with_own_code(happened=happened)
    token = await app.sign_in()
    trading = await world.fake.socket("trading", 1)
    id_ = await trading.subscribed()
    await trading.say(order(id_))
    await trading.say(order(id_))
    await until(lambda: len(world.heard) == 2, "two orders")
    assert (await app.call("GET", "/hello", token)).status_code == 200


async def test_your_own_code_that_is_cancelled_from_within_begins_again(world: World) -> None:
    async def start(who: Person) -> None:
        world.heard.append("start")
        if len(world.heard) == 1:
            raise asyncio.CancelledError
        who.subscribe(Subscription.trading())

    app = await world.with_own_code(start=start, times=Times(claim_every=0.02))
    await app.sign_in()
    await world.fake.socket("trading", 1)
    assert world.heard == ["start", "start"]


async def test_a_lost_connection_disconnects_the_devices_and_comes_back(world: World) -> None:
    app = await world.with_own_code()
    token = await app.sign_in()
    phone = await app.phone(token, "trading")
    await phone.subscribe("orders")
    await (await world.fake.socket("trading", 1)).close()
    assert (await phone.next())["type"] == "goodbye"
    assert await phone.closed() == 4503
    again = await world.fake.socket("trading", 2)
    await again.say(order(await again.subscribed()))
    await until(lambda: world.heard == ["order"], "an order after the connection was lost")
    await (await app.phone(token, "trading")).subscribe("orders")
    assert world.fake.connections("trading") == 2


async def test_signing_out_ends_the_live_data_of_that_device_alone(world: World) -> None:
    app = await world.app()
    mine, other = await app.sign_in(), await app.sign_in()
    one, two = await app.phone(mine, "trading"), await app.phone(other, "trading")
    assert world.fake.connections("trading") == 1
    await app.sign_out(mine)
    assert await one.closed() == 4403
    await two.subscribe("orders")
    await app.sign_out(other)
    assert await two.closed() == 4403
    await (await world.fake.socket("trading", 1)).over()


async def test_the_others_go_on_with_a_token_that_still_works(world: World) -> None:
    app = await world.app()
    first = await app.sign_in()
    await app.phone(first, "trading")
    second = await app.sign_in()
    two = await app.phone(second, "trading")
    connection = await world.fake.socket("trading", 1)
    assert connection.token == "access-1"
    world.fake.refused = {"access-1"}
    await connection.close()
    assert await two.closed() == 4503
    # The first sign-in is over at TradersPost, so the connection is made with the second.
    assert (await world.fake.socket("trading", 2)).token == "access-2"
    await (await app.phone(second, "trading")).subscribe("orders")
    assert (await app.call("GET", "/v1/account", first)).status_code == 401


async def test_a_ticket_opens_one_connection_to_its_own_endpoint(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    ticket = await app.ticket(token, "trading")
    for given, endpoint in ((ticket, "market"), (ticket, "trading"), ("invented", "trading"), (token, "trading")):
        with pytest.raises(InvalidStatus) as no:
            await app.dial(given, endpoint)
        assert no.value.response.status_code == 401
    await app.dial(await app.ticket(token, "trading"), "trading")


async def test_a_device_goes_on_with_a_ticket_of_its_own(world: World) -> None:
    app = await world.app()
    mine, other = await app.sign_in(), await app.sign_in()
    phone = await app.phone(mine, "market")
    await phone.ask(op="reauthorize", id="a", ticket=await app.ticket(mine, "market"))
    got = await phone.next()
    assert (got["type"], got["id"]) == ("reauthorized", "a")
    for ticket in ("invented", await app.ticket(other, "market"), await app.ticket(mine, "trading")):
        await phone.ask(op="reauthorize", id="b", ticket=ticket)
        assert (await phone.next())["code"] == "invalid_ticket"


async def test_the_client_never_gets_a_ticket_or_an_address_of_traderspost(world: World) -> None:
    app = await world.app()
    answer = (await app.call("POST", "/v1/streaming/sessions", await app.sign_in(), "{}")).text
    assert "access-1" not in answer
    assert "/socket/" not in answer
    assert f"{app.web.address.replace('http:', 'ws:')}/stream/market" in answer
    assert '"extra":{}' in answer
    assert '"limits":{"max_connections":2' in answer


async def test_a_device_that_does_not_read_is_dropped(monkeypatch: pytest.MonkeyPatch, world: World) -> None:
    monkeypatch.setattr(_server, "_HANG_UP", 0.1)
    app = await world.app()
    token = await app.sign_in()
    slow, quick = await app.phone(token, "market"), await app.phone(token, "market")
    theirs = await world.fake.socket("market", 1)
    await slow.subscribe("quotes", symbols=["AAPL"])
    mine = await quick.subscribe("quotes", symbols=["MSFT"])
    first, second = await theirs.subscribed(), await theirs.subscribed()
    # `slow` is not read, so its messages stay with this server once the buffers of the computer are full.
    for _ in range(3000):
        await theirs.say({"type": "quote", "subscriptions": [first], "text": "x" * 20000})
    await theirs.say({"type": "quote", "subscriptions": [second], "symbol": "MSFT"})
    assert (await quick.next())["subscriptions"] == [mine]
    # What it had asked for is over, so it was cut off.
    assert (await theirs.next("unsubscribe"))["subscription_id"] == first


async def test_a_device_that_is_stuck_is_dropped_in_time(monkeypatch: pytest.MonkeyPatch, world: World) -> None:
    monkeypatch.setattr(_server, "_HANG_UP", 0.1)
    app = await world.app(times=Times(slowest_write=0.2))
    slow = await app.phone(await app.sign_in(), "market")
    theirs = await world.fake.socket("market", 1)
    await slow.subscribe("quotes", symbols=["AAPL"])
    first = await theirs.subscribed()
    # Fewer than it may be behind.
    for _ in range(900):
        await theirs.say({"type": "quote", "subscriptions": [first], "text": "x" * 20000})
    assert (await theirs.next("unsubscribe"))["subscription_id"] == first


async def test_a_process_that_is_full_refuses_a_device_softly(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    app.relay._devices.most = 1
    phone = await app.phone(token, "market")
    ticket = await app.ticket(token, "market")
    with pytest.raises(InvalidStatus) as no:
        await app.dial(ticket, "market")
    assert no.value.response.status_code == 503
    await phone.close()
    await until(lambda: app.relay._devices._count == 0, "the first one left")
    # The ticket was not used up.
    assert (await (await app.dial(ticket, "market")).next())["type"] == "hello"


# --- Asleep or always on ----------------------------------------------------------------------------------------------


async def test_it_sleeps_when_no_client_is_connected(world: World) -> None:
    app = await world.with_own_code(always_on=False, times=Times(linger=0.2))
    token = await app.sign_in()
    assert (await app.call("GET", "/hello", token)).status_code == 200
    await asyncio.sleep(0.1)
    assert world.fake.connections("trading") == 0
    for time in (1, 2):
        phone = await app.phone(token, "trading")
        trading, market = await world.fake.socket("trading", time), await world.fake.socket("market", time)
        await trading.say(order(await trading.subscribed()))
        await until(lambda time=time: len(world.heard) == time, "an order")  # type: ignore[misc]
        await phone.close()
        await trading.over()
        await market.over()


async def test_it_stops_when_a_cancel_was_lost(world: World) -> None:
    """Before Python 3.12 asyncio.wait_for() can do that."""
    app = await world.app()
    lost = asyncio.Event()

    async def loses_it() -> None:
        while True:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                if lost.is_set():
                    raise
                lost.set()

    task = app.relay._people.work(loses_it())
    await asyncio.sleep(0)
    app.relay._people.end(task)
    await asyncio.wait_for(app.relay.stop(), 5)
    assert lost.is_set()
    assert task.cancelled()


async def test_a_client_that_comes_back_soon_finds_the_same_connection(world: World) -> None:
    app = await world.app(times=Times(linger=0.3))
    token = await app.sign_in()
    await (await app.phone(token, "trading")).close()
    await asyncio.sleep(0.15)
    phone = await app.phone(token, "trading")
    await asyncio.sleep(0.3)
    await phone.subscribe("orders")
    assert world.fake.connections("trading") == 1


async def test_subscribing_outside_your_own_code_does_nothing(world: World) -> None:
    async def before(change: Change) -> None:
        change.who.subscribe(Subscription.trading())

    app = await world.app(before=before, more=[Allow("POST", "/v1/orders")])
    assert (await app.call("POST", "/v1/orders", await app.sign_in(), "{}")).status_code == 201
    await asyncio.sleep(0.05)
    assert world.fake.connections("trading") == 0


async def test_what_your_own_code_does_is_finished_when_it_must_stop(world: World) -> None:
    async def happened(who: Person, message: Message) -> None:
        world.heard.append("begins")
        await asyncio.sleep(0.2)
        world.heard.append("ends")

    app = await world.with_own_code(happened=happened)
    await app.sign_in()
    trading = await world.fake.socket("trading", 1)
    id_ = await trading.subscribed()
    await trading.say(order(id_))
    await trading.say(order(id_))
    await until(lambda: world.heard == ["begins"], "an order")
    await app.relay.stop()
    assert world.heard == ["begins", "ends"]
