from tests.app import CLIENT, told
from tests.conftest import World
from tests.fake import ACCOUNT
from traderspost_relay import _times


async def test_the_client_gets_a_token_of_this_server_and_never_one_of_traderspost(world: World) -> None:
    app = await world.app()
    back = await app.come_back()
    assert back.headers["location"].startswith(f"{CLIENT}?")
    assert (told(back, "state"), told(back, "iss")) == ("mine", app.web.address)
    taken = (await app.take(told(back, "code"))).text
    assert "access-1" not in taken
    assert "refresh" not in taken

    token = await app.sign_in()
    assert (await app.call("GET", "/v1/account", token)).text == ACCOUNT
    assert (await app.call("GET", "/hello", token)).json() == {"hello": "Test account"}
    # Once more to learn who it is.
    assert [one.token for one in world.fake.to("/v1/account")] == ["access-2"] * 3


async def test_a_sign_in_only_goes_back_to_the_client(world: World) -> None:
    app = await world.app()
    evil = ("https://evil.test/", "com.example.app://other", "http://localhost.evil.test/", "http://localhost/x", "")
    for address in evil:
        assert (await app.ask(address)).status_code == 400, address
    assert (await app.ask("http://localhost:8081")).status_code == 302


async def test_it_never_asks_for_real_money(world: World) -> None:
    asked = await (await world.app()).ask(scope="read:account write:trading:live write:trading:paper")
    assert told(asked, "scope") == "read:account write:trading:paper"


async def test_a_code_works_once_and_only_for_who_asked(world: World) -> None:
    app = await world.app()
    assert (await app.take(told(await app.come_back(), "code"), "w" * 43)).json() == {"error": "invalid_grant"}
    code = told(await app.come_back(), "code")
    assert (await app.take(code)).status_code == 200
    assert (await app.take(code)).status_code == 400


async def test_the_person_can_say_no(world: World) -> None:
    app = await world.app()
    assert told(await app.come_back(error="access_denied"), "error") == "access_denied"
    assert (await app.call("GET", "/oauth/back?state=invented&code=x")).status_code == 400


async def test_signing_out_ends_it_at_traderspost_too(world: World) -> None:
    app = await world.app()
    token = await app.sign_in()
    assert (await app.sign_out(token)).status_code == 200
    assert "refresh-1" in world.fake.to("/oauth/revoke")[0].body
    assert (await app.call("GET", "/v1/account", token)).status_code == 401


async def test_it_registers_again_before_traderspost_forgets_it(world: World) -> None:
    app = await world.app()
    await app.sign_in()
    world.fake.lasts = 40 * 24 * 3600
    token = await app.sign_in()
    assert len(world.fake.to("/oauth/register")) == 1
    app.times.ahead = _times.REGISTERED + 1
    await app.sign_in()
    await app.sign_in()
    assert len(world.fake.to("/oauth/register")) == 2
    assert (await app.call("GET", "/v1/account", token)).status_code == 200
    app.times.ahead = _times.SESSION + 1
    assert (await app.call("GET", "/v1/account", token)).status_code == 401


async def test_a_page_of_the_client_may_ask(world: World) -> None:
    app = await world.app()
    for path in ("/.well-known/oauth-authorization-server", "/v1/account"):
        assert (await app.call("GET", path)).headers["access-control-allow-origin"] == "*"
