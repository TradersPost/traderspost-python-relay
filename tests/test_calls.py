import asyncio

import pytest
from starlette.requests import Request
from starlette.responses import Response
from starlette.types import Receive, Scope, Send

from tests.conftest import World
from tests.web import Web
from traderspost_relay import Allow, Change, Refused
from traderspost_relay._api import Api


async def test_only_allowed_calls_are_passed_on(world: World) -> None:
    app = await world.app(more=[Allow("GET", "/v1/strategies/[^/]+")])
    assert (await app.call("GET", "/v1/account")).status_code == 401
    assert (await app.call("GET", "/hello", "invented")).status_code == 401
    token = await app.sign_in()
    path = "/v1/connection-accounts/abc/positions/BTC%2FUSD?cursor=a%2Fb&limit=5"
    assert (await app.call("GET", path, token)).json() == {"asked": path}

    before = len(world.fake.calls)
    for method, path in (
        ("POST", "/v1/connection-accounts/abc/orders"),
        ("DELETE", "/v1/strategies/abc"),
        ("GET", "/v1/%2e%2e/oauth/token"),
        ("GET", "/v1//evil"),
        ("GET", "/v1/../oauth/token"),
        ("GET", "/v1/a/../account"),
        ("GET", "/v1/strategies/.."),
        ("GET", "/v1/strategies/a%2F.."),
        ("GET", "/v1/strategies/..%2fa"),
        ("GET", "/v1/strategies/a%5C.."),
    ):
        assert (await app.call(method, path, token)).status_code == 403, path
    assert (await app.call("GET", "/oauth/../v1/account", token)).status_code == 404
    assert len(world.fake.calls) == before


async def test_a_call_of_your_own_can_have_a_part_that_changes(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    assert (await app.call("GET", "/notes/a%2Fb", token)).json() == {"id": "a/b"}
    assert (await app.call("GET", "/notes/a/b", token)).status_code == 404


async def test_a_call_is_sent_once_even_without_an_answer(world: World) -> None:
    app = await world.app(more=[Allow("POST", "/v1/orders")])
    token = await app.sign_in()
    world.fake.silent = True
    answer = await app.call("POST", "/v1/orders", token, '{"symbol": "AAPL"}')
    assert (answer.status_code, answer.json()["code"]) == (504, "no_answer")
    assert [(one.key, one.body) for one in world.fake.to("/v1/orders")] == [("one", '{"symbol": "AAPL"}')]


async def test_the_http_client_never_sends_a_call_again() -> None:
    """Some libraries send a call again when the connection was used before."""
    web, count = Web(), 0

    async def hang_up(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal count
        if scope["path"] == "/first":
            return await Response()(scope, receive, send)
        count += 1
        receive.__self__.transport.close()  # type: ignore[attr-defined]
        await asyncio.sleep(0.01)

    await web.start(hang_up)
    for method in ("GET", "POST", "PUT", "DELETE"):
        count = 0
        api = Api(web.address, None)
        assert (await api.send("GET", "/first", {}, b"")).status_code == 200
        with pytest.raises(Refused) as no:
            await api.send(method, "/", {"Idempotency-Key": "one"}, b"")
        assert (no.value.status, count) == (504, 1), method
        await api.http.aclose()
    await web.stop()


async def test_no_cookie_is_remembered(world: World) -> None:
    """All people share the connections to TradersPost."""
    app = await world.app()
    token = await app.sign_in()
    for _ in range(2):
        assert "set-cookie" not in (await app.call("GET", "/v1/account", token)).headers
    assert {one.cookie for one in world.fake.calls} == {None}


async def test_calls_that_come_together_share_one_renewal(world: World) -> None:
    app = await world.app()
    world.fake.lasts = 30
    token = await app.sign_in()
    world.fake.lasts = 3600
    answers = await asyncio.gather(*(app.call("GET", "/v1/account", token) for _ in range(5)))
    assert [one.status_code for one in answers] == [200] * 5
    assert len(world.fake.to("/oauth/token")) == 2
    assert {one.token for one in world.fake.to("/v1/account")} == {"access-2"}


async def test_a_renewal_goes_on_when_the_caller_gives_up(world: World) -> None:
    app = await world.app()
    world.fake.lasts = 30
    token = await app.sign_in()
    world.fake.lasts = 3600
    _, writer = await asyncio.open_connection(*app.web.address.removeprefix("http://").split(":"))
    writer.write(f"GET /v1/account HTTP/1.1\r\nHost: here\r\nAuthorization: Bearer {token}\r\n\r\n".encode())
    await asyncio.sleep(0.005)
    writer.close()
    assert (await app.call("GET", "/v1/account", token)).status_code == 200
    assert len(world.fake.to("/oauth/token")) == 2


async def test_nobody_is_signed_out_while_traderspost_is_down(world: World) -> None:
    app = await world.app()
    world.fake.lasts = 30
    token = await app.sign_in()
    world.fake.silent = True
    for path in ("/v1/account", "/hello"):
        assert (await app.call("GET", path, token)).status_code == 503
    assert world.fake.to("/v1/account") == []
    world.fake.silent = False
    assert (await app.call("GET", "/v1/account", token)).status_code == 200


async def test_a_sign_in_ends_when_the_new_tokens_were_lost(world: World) -> None:
    app = await world.app()
    world.fake.lasts = 30
    token = await app.sign_in()
    world.fake.lost = True
    assert (await app.call("GET", "/v1/account", token)).status_code == 503
    world.fake.lost = False
    for path in ("/v1/account", "/hello"):
        assert (await app.call("GET", path, token)).status_code == 401
    assert len(world.fake.to("/oauth/token")) == 3


async def test_a_call_can_be_too_large(world: World) -> None:
    app = await world.app(more=[Allow("POST", "/v1/orders")])
    token = await app.sign_in()
    assert (await app.call("POST", "/v1/orders", token, "x" * (1 << 20))).status_code == 201
    assert (await app.call("POST", "/v1/orders", token, "x" * ((1 << 20) + 1))).status_code == 413
    assert len(world.fake.to("/v1/orders")) == 1


async def test_a_refused_renewal_is_a_401(world: World) -> None:
    for path in ("/hello", "/v1/account"):
        app = await world.app()
        world.fake.lasts = 30
        token = await app.sign_in()
        world.fake.refresh_tokens.clear()
        assert (await app.call("GET", path, token)).status_code == 401
        assert world.fake.to("/v1/account") == []


async def test_a_refresh_token_that_was_not_spent_is_kept(world: World) -> None:
    app = await world.app()
    world.fake.lasts = 30
    token = await app.sign_in()
    world.fake.busy = True
    assert (await app.call("GET", "/v1/account", token)).status_code == 503
    world.fake.busy = False
    assert (await app.call("GET", "/v1/account", token)).status_code == 200


async def test_what_traderspost_refuses_is_refused_here_too(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    world.fake.closed = True
    for path in ("/hello", "/v1/account"):
        answer = await app.call("GET", path, token)
        assert (answer.status_code, answer.headers["content-type"]) == (401, "application/problem+json")


async def test_your_own_code_can_change_or_refuse_an_order(world: World) -> None:
    heard = []

    async def before(change: Change) -> None:
        if b"GME" in change.body:
            raise Refused(403, "not_this_one", "This app does not trade it.")
        change.body = change.body.replace(b"100", b"10")

    async def after(change: Change) -> None:
        heard.append((change.who.name, change.status, change.answer))
        raise ValueError("your code is wrong")

    path = "/v1/connection-accounts/a/orders"
    allow = Allow("POST", "/v1/connection-accounts/[^/]+/orders")
    app = await world.app(more=[allow], before=before, after=after)
    token = await app.sign_in()
    assert (await app.call("POST", path, token, '{"symbol": "GME"}')).json()["code"] == "not_this_one"
    assert (await app.call("POST", path, token, '{"symbol": "AAPL", "quantity": "100"}')).status_code == 201
    assert [one.body for one in world.fake.to(path)] == ['{"symbol": "AAPL", "quantity": "10"}']
    assert heard == [("Test account", 201, b'{"order": {"id": "o1"}}')]


async def test_an_error_in_a_call_of_your_own_tells_nothing(world: World) -> None:
    app = await world.app()

    async def wrong(request: Request, who: object) -> Response:
        raise ValueError("a secret of yours")

    app.relay.handle("GET /wrong", wrong)
    answer = await app.call("GET", "/wrong", await app.sign_in())
    assert (answer.status_code, answer.json()["detail"]) == (500, "This did not work.")
