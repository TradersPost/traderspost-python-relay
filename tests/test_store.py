"""What is shared between the processes of an app, and what is left after a restart."""

import asyncio
import time
from datetime import datetime, timedelta, timezone

import pytest
from traderspost.streaming import Subscription

from tests.app import SECRET, App, OpenStore, told
from tests.conftest import World, order, until
from traderspost_relay import Person
from traderspost_relay._times import Times
from traderspost_relay._vault import Vault


async def test_a_sign_in_is_still_there_after_a_restart(world: World) -> None:
    store = OpenStore()
    token = await (await world.app(store=store)).sign_in()
    again = await world.app(store=store)
    assert (await again.call("GET", "/v1/account", token)).status_code == 200
    await again.sign_in()
    assert len(world.fake.to("/oauth/register")) == 1
    # With another secret nobody is signed in, and people can sign in again.
    other = await world.app(store=store, secret="x" * 32)
    assert (await other.call("GET", "/v1/account", token)).status_code == 401
    assert (await other.call("GET", "/v1/account", await other.sign_in())).status_code == 200


async def test_a_sign_in_can_begin_in_one_process_and_end_in_another(world: World) -> None:
    store = OpenStore()
    one, two = await world.app(store=store), await world.app(store=store)
    code = told(await two.come_back(state=told(await one.ask(), "state")), "code")
    # Of two that come together only one gets it.
    answers = await asyncio.gather(one.take(code), two.take(code))
    assert sorted(answer.status_code for answer in answers) == [200, 400]


async def test_processes_share_one_renewal(world: World) -> None:
    store = OpenStore()
    one, two = await world.app(store=store), await world.app(store=store)
    world.fake.lasts = 30
    token = await one.sign_in()
    world.fake.lasts = 3600
    answers = await asyncio.gather(*(app.call("GET", "/v1/account", token) for app in (one, two) * 3))
    assert [answer.status_code for answer in answers] == [200] * 6
    assert len(world.fake.to("/oauth/token")) == 2


async def test_signing_out_in_one_process_counts_in_the_other(world: World) -> None:
    store = OpenStore()
    one, two = await world.app(store=store), await world.app(store=store, times=Times(check_every=0.05))
    token = await one.sign_in()
    phone = await two.phone(token, "trading")
    await one.sign_out(token)
    assert await phone.closed() == 4403
    assert (await two.call("GET", "/v1/account", token)).status_code == 401


async def test_nobody_is_signed_out_when_the_store_fails(world: World) -> None:
    store = OpenStore()
    one = await world.app(store=store)
    token = await one.sign_in()
    store.broken = True
    assert (await one.call("GET", "/v1/account", token)).status_code == 200
    two = await world.app(store=store)
    answer = await two.call("GET", "/v1/account", token)
    assert answer.status_code == 503
    assert "gone" not in answer.text
    store.broken = False
    assert (await two.call("GET", "/v1/account", token)).status_code == 200


async def test_the_store_never_gets_a_token_that_can_be_read(world: World) -> None:
    store = OpenStore()
    app = await world.app(store=store)
    token = await app.sign_in()
    ticket = await app.ticket(token, "trading")
    assert (await app.call("GET", "/hello", token)).status_code == 200
    assert len(store.values) >= 6
    for key, value in store.values.items():
        for secret in (token, ticket, "access-", "refresh-", "Test account"):
            assert secret.encode() not in key.encode() + value


async def test_a_value_only_opens_at_its_own_key_and_in_its_time() -> None:
    store = OpenStore()
    vault = Vault(store, SECRET, Times())
    later = datetime.now(timezone.utc) + timedelta(hours=1)
    await vault.save("session/one", {"is": "mine"}, time.time() + 3600)
    assert await vault.load("session/one") == {"is": "mine"}
    await store.put("session/two", store.values["session/one"], later)
    assert await vault.load("session/two") is None
    # Also when the store gives it for too long.
    await vault.save("session/old", {"is": "mine"}, time.time() - 1)
    await store.put("session/old", store.values["session/old"], later)
    assert await vault.load("session/old") is None


async def test_a_store_needs_a_long_secret(world: World) -> None:
    with pytest.raises(ValueError, match="32 characters"):
        App(world.fake, store=OpenStore(), secret="short")


async def test_a_server_that_is_always_on_goes_on_after_a_restart(world: World) -> None:
    store, quick = OpenStore(), Times(claim_lasts=5, claim_every=0.02, check_every=0.05)
    one = await world.with_own_code(store=store, times=quick)
    await one.sign_in()
    await world.fake.socket("trading", 1)
    # The second process waits while the first one runs the code, and takes over when that one ends.
    await world.with_own_code(store=store, times=quick)
    await asyncio.sleep(0.1)
    assert world.fake.connections("trading") == 1
    await one.relay.stop()
    await world.with_own_code(store=store, times=quick)
    trading = await world.fake.socket("trading", 2)
    await trading.say(order(await trading.subscribed()))
    await until(lambda: world.heard == ["order"], "an order")
    await asyncio.sleep(0.1)
    assert world.fake.connections("trading") == 2
    assert len(world.fake.to("/v1/account")) == 1


async def test_another_process_waits_for_code_that_is_slow_to_stop(world: World) -> None:
    store, go_on = OpenStore(), asyncio.Event()

    async def process(name: str) -> App:
        async def start(who: Person) -> None:
            world.heard.append(name)
            who.subscribe(Subscription.trading())
            while name == "one" and not go_on.is_set():
                try:
                    await go_on.wait()
                except asyncio.CancelledError:
                    world.heard.append("cancelled")

        times = Times(claim_lasts=0.1, claim_every=0.02, check_every=0.05, finish=0.05)

        return await world.with_own_code(store=store, times=times, start=start)

    one = await process("one")
    await one.sign_in()
    await until(lambda: world.heard == ["one"], "the code starts")
    await process("two")
    stopping = asyncio.create_task(one.relay.stop())
    await asyncio.sleep(0.4)
    assert world.heard == ["one", "cancelled"]
    go_on.set()
    await stopping
    await until(lambda: world.heard == ["one", "cancelled", "two"], "the other process goes on")


async def test_own_code_stops_when_the_store_is_gone_for_too_long(world: World) -> None:
    """Another process may have the claim by then."""
    store = OpenStore()
    app = await world.with_own_code(store=store, times=Times(claim_lasts=10.3, claim_every=0.05))
    await app.sign_in()
    trading = await world.fake.socket("trading", 1)
    store.broken = True
    await trading.over()


async def test_a_client_can_use_any_process(world: World) -> None:
    store = OpenStore()
    one, two = await world.app(store=store), await world.app(store=store)
    phone = await two.dial(await one.ticket(await one.sign_in(), "market"), "market")
    assert (await phone.next())["type"] == "hello"
    await phone.subscribe("quotes", symbols=["AAPL"])
    assert world.fake.connections("market") == 1
