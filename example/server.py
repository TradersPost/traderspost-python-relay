"""The server of an app: the app signs in and trades through it, and it hears what happens to their orders. Start it with
`uv run python example/server.py`."""

import asyncio

from traderspost import Scope
from traderspost.stream_messages import Message, OrderUpdate
from traderspost.streaming import Subscription

from traderspost_relay import Allow, Config, Person, Relay


# Your own code. It runs while the app is open, or with always_on for as long as somebody is signed in.
async def start(who: Person) -> None:
    who.subscribe(Subscription.trading())


async def happened(who: Person, message: Message) -> None:
    if isinstance(message, OrderUpdate):
        print(f"An order of {who.name}: {message.event}")


relay = Relay(
    Config(
        name="Example app",
        api="https://api.traderspost.io",
        address="http://localhost:8010",
        client_addresses=["http://localhost/"],
        allowed=[
            Allow("GET", "/v1/(account|connections|connection-accounts)"),
            Allow("POST", "/v1/streaming/sessions"),
        ],
        scopes=[Scope.READ_ACCOUNT, Scope.READ_TRADING, Scope.STREAM_TRADING],
        start=start,
        happened=happened,
    )
)

if __name__ == "__main__":
    asyncio.run(relay.serve("127.0.0.1", 8010))
