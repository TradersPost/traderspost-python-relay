"""What TradersPost gave this server."""

from dataclasses import asdict, dataclass, field
from typing import Any

from traderspost import OAuthMetadata, TokenSet

from traderspost_relay import _times


@dataclass(frozen=True)
class Registered:
    """This server, as an app that TradersPost knows. Tokens are only renewed by the app they were given to, so each
    sign-in keeps it."""

    client_id: str
    issuer: str
    authorize: str
    token: str
    revoke: str

    @classmethod
    def of(cls, client_id: str, about: OAuthMetadata) -> "Registered":
        return cls(
            client_id, about.issuer, about.authorization_endpoint, about.token_endpoint, about.revocation_endpoint
        )


@dataclass(frozen=True)
class Tokens:
    """The tokens of TradersPost. They leave this server only to TradersPost, and into the store only encrypted."""

    access: str = field(repr=False)
    refresh: str = field(repr=False)
    scopes: list[str]
    ends: float | None

    @classmethod
    def of(cls, given: TokenSet) -> "Tokens":
        ends = given.expires_at.timestamp() if given.expires_at else None

        return cls(given.access_token, given.refresh_token, given.scopes, ends)

    def expired(self, now: float) -> bool:
        return self.ends is not None and self.ends - now <= _times.RENEW_BEFORE

    def kept(self) -> dict[str, Any]:
        """As it goes into the store, which encrypts it."""
        return asdict(self)
