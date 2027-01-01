"""The sign-in, as the client sees it.

To the client this server looks like TradersPost. But the tokens of TradersPost stay here. The client gets a token of this
server, which opens nothing else. It is sent in a header and never in a cookie, so no other page can use it and there is
nothing to forge.
"""

import hmac
import re
from dataclasses import asdict
from urllib.parse import parse_qsl, urlencode

from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from traderspost import OAuthError, Scope, TradersPostError, code_challenge, parse_callback

from traderspost_relay import _times
from traderspost_relay._api import Api
from traderspost_relay._calls import body_of
from traderspost_relay._people import People
from traderspost_relay._times import Times
from traderspost_relay._together import Together
from traderspost_relay._tokens import Registered, Tokens
from traderspost_relay._vault import Vault, hashed, make_secret
from traderspost_relay.config import Config
from traderspost_relay.refused import Refused

_HERE = re.compile(r"(http://(?:localhost|127\.0\.0\.1))(?::[0-9]+)?/?")


def _without_port(address: str) -> str:
    """On this computer the port can change, so it does not count there."""
    here = _HERE.fullmatch(address)

    return f"{here[1]}/" if here else address


def _query(request: Request) -> str:
    return str(request.scope["query_string"].decode("latin-1"))


class SignIn:
    def __init__(self, config: Config, api: Api, vault: Vault, people: People, times: Times) -> None:
        self._config = config
        self._api = api
        self._vault = vault
        self._people = people
        self._times = times
        self._address = config.address.rstrip("/")
        self._back = f"{self._address}/oauth/back"
        # Where the store has this server as an app. It is another app when its address changes.
        self._registered_at = f"app/{hashed(f'{api.address} {self._address} {config.name}')}"
        self._registered = Together(self._register)

    async def about(self, request: Request) -> Response:
        at = f"{self._address}/oauth"

        return JSONResponse(
            {
                "issuer": self._address,
                "authorization_endpoint": f"{at}/authorize",
                "token_endpoint": f"{at}/token",
                "registration_endpoint": f"{at}/register",
                "revocation_endpoint": f"{at}/revoke",
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code"],
                "code_challenge_methods_supported": ["S256"],
                "token_endpoint_auth_methods_supported": ["none"],
                "authorization_response_iss_parameter_supported": True,
            }
        )

    async def register(self, request: Request) -> Response:
        """There is one client, this app's own."""
        return JSONResponse({"client_id": "client", "token_endpoint_auth_method": "none"}, 201)

    async def authorize(self, request: Request) -> Response:
        """Sends the person on to TradersPost. The client proves with its challenge that it is the one that asked."""
        asked = dict(parse_qsl(_query(request)))
        address, challenge = asked.get("redirect_uri", ""), asked.get("code_challenge", "")
        if _without_port(address) not in map(_without_port, self._config.client_addresses):
            raise Refused(400, "invalid_request", "This address is not one of the client of this app.")
        if asked.get("code_challenge_method") != "S256" or not challenge:
            raise Refused(400, "invalid_request", "A sign-in needs a code challenge.")

        app = await self._registered.run()
        wanted = asked.get("scope", "").split(" ")
        scopes = [scope for scope in self._config.scopes if Scope(scope).value in wanted] or [Scope.READ_ACCOUNT]
        ours = self._api.oauth(app).new_authorization_request(self._back, scopes)
        # In the store, as this server can fall asleep or the person can come back to another process.
        kept = {
            "address": address,
            "state": asked.get("state", ""),
            "challenge": challenge,
            "app": asdict(app),
            "verifier": ours.code_verifier,
        }
        await self._vault.save(f"signin/{hashed(ours.state)}", kept, self._times.now() + _times.SIGN_IN)

        return Response(status_code=302, headers={"Location": ours.url})

    async def come_back(self, request: Request) -> Response:
        """TradersPost sends the person here. The tokens stay, and the client gets a code of this server."""
        state = dict(parse_qsl(_query(request))).get("state", "")
        asked = await self._vault.take(f"signin/{hashed(state)}")
        if asked is None:
            raise Refused(400, "invalid_request", "This sign-in is over. Start it again.")

        app = Registered(**asked["app"])
        answer = {"state": asked["state"], "iss": self._address}
        try:
            code = parse_callback(f"{self._back}?{_query(request)}", state, app.issuer)
            tokens = await self._api.oauth(app).exchange(code, self._back, asked["verifier"])
        except TradersPostError as error:
            said_no = isinstance(error, OAuthError) and error.code == "access_denied"
            answer["error"] = "access_denied" if said_no else "server_error"
        else:
            answer["code"] = make_secret()
            kept = {
                "address": asked["address"],
                "challenge": asked["challenge"],
                "app": asked["app"],
                "tokens": Tokens.of(tokens).kept(),
            }
            now = self._times.now()
            await self._vault.save(f"code/{hashed(answer['code'])}", kept, now + _times.SIGN_IN)
            await self._vault.save(self._registered_at, asked["app"], now + _times.REGISTERED)
        mark = "&" if "?" in asked["address"] else "?"

        return Response(status_code=302, headers={"Location": f"{asked['address']}{mark}{urlencode(answer)}"})

    async def token(self, request: Request) -> Response:
        """Takes the code, once, for a token of this server."""
        sent = await self._form(request)
        code = await self._vault.take(f"code/{hashed(sent.get('code', ''))}")
        if (
            code is None
            or sent.get("redirect_uri") != code["address"]
            or not hmac.compare_digest(
                code["challenge"].encode(), code_challenge(sent.get("code_verifier", "")).encode()
            )
        ):
            return JSONResponse({"error": "invalid_grant"}, 400)

        token = make_secret()
        ends = int(self._times.now()) + _times.SESSION
        scopes = code["tokens"]["scopes"]
        kept = {"app": code["app"], "tokens": code["tokens"], "scopes": scopes, "ends": ends}
        await self._vault.save(f"session/{hashed(token)}", kept, ends)
        who = self._people.sessions.remember(hashed(token), kept)
        if self._config.always_on and not self._people.stopped:
            # Your own code starts at the sign-in, and not only when the client first asks for something.
            self._people.join_soon(who)
        answer = {
            "access_token": token,
            "token_type": "Bearer",
            "expires_in": _times.SESSION,
            "scope": " ".join(scopes),
        }

        return JSONResponse(answer, headers={"Cache-Control": "no-store"})

    async def revoke(self, request: Request) -> Response:
        """Signs out: here, and at TradersPost."""
        who = await self._people.sessions.find(hashed((await self._form(request)).get("token", "")))
        if who is not None:
            # A renewal that is going on ends first, and the tokens are read again, as another process may have renewed
            # them.
            async with self._vault.alone(f"renew/{who.key}", _times.RENEWAL):
                kept = await self._vault.load(who.at)
                await self._people.sessions.forget(who)
                if kept is not None:
                    tokens = Tokens(**kept["tokens"])
                    await self._api.oauth(who.app).revoke(tokens.refresh or tokens.access)

        return Response()

    @staticmethod
    async def _form(request: Request) -> dict[str, str]:
        return dict(parse_qsl((await body_of(request)).decode("utf-8", "replace")))

    async def _register(self) -> Registered:
        """Makes this server known to TradersPost, at the first sign-in."""
        known = await self._vault.load(self._registered_at)
        if known is not None:
            return Registered(**known)
        about = await self._api.oauth().discover()
        made = await self._api.oauth_of("", about).register(self._config.name, [self._back])
        app = Registered.of(made.client_id, about)
        await self._vault.save(self._registered_at, asdict(app), self._times.now() + _times.REGISTERED)

        return app
