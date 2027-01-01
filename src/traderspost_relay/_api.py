"""The way to TradersPost."""

import asyncio
from collections.abc import Awaitable, Callable
from http.cookiejar import CookieJar, DefaultCookiePolicy

import httpx
from traderspost import AsyncClient, AsyncOAuth, OAuthConfig, OAuthMetadata

from traderspost_relay import _times
from traderspost_relay._tokens import Registered
from traderspost_relay.refused import Refused


class Api:
    """Nothing here is sent twice."""

    def __init__(self, address: str, http: httpx.AsyncClient | None) -> None:
        self.address = address.rstrip("/")
        self.http = http or _once()

    def client(self, token: Callable[[], Awaitable[str]]) -> AsyncClient:
        return AsyncClient(token_provider=token, base_url=self.address, http_client=self.http, timeout=_times.CALL)

    def oauth(self, app: Registered | None = None) -> AsyncOAuth:
        config = OAuthConfig(base_url=self.address, http_client=self.http, timeout=_times.CALL)
        if app is None:
            return AsyncOAuth(config)
        about = OAuthMetadata(
            issuer=app.issuer,
            authorization_endpoint=app.authorize,
            token_endpoint=app.token,
            revocation_endpoint=app.revoke,
        )

        return self.oauth_of(app.client_id, about)

    def oauth_of(self, client_id: str, about: OAuthMetadata) -> AsyncOAuth:
        config = OAuthConfig(
            client_id=client_id, base_url=self.address, http_client=self.http, timeout=_times.CALL
        ).with_metadata(about)

        return AsyncOAuth(config)

    async def send(self, method: str, target: str, headers: dict[str, str], body: bytes) -> httpx.Response:
        """Sends a call, once. It is never repeated: an order without an answer may have reached the broker."""
        try:
            request = self.http.build_request(method, self.address + target, headers=headers, content=body or None)
        except (httpx.InvalidURL, ValueError):
            raise Refused(400, "invalid_request", "This is not a call that can be passed on.") from None
        try:
            return await asyncio.wait_for(self.http.send(request), _times.CALL)
        except (httpx.HTTPError, asyncio.TimeoutError):
            # The cause is not kept with it: it holds the call, and so the token.
            raise Refused(
                504, "no_answer", "TradersPost did not answer. The call may have arrived: look before you repeat it."
            ) from None


def _once() -> httpx.AsyncClient:
    """One that never sends a call again, follows no redirect, and remembers no cookie: everybody shares it."""
    return httpx.AsyncClient(
        http2=False,
        follow_redirects=False,
        timeout=_times.CALL,
        # A call waits for no other.
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=100),
        cookies=CookieJar(DefaultCookiePolicy(allowed_domains=[])),
    )
