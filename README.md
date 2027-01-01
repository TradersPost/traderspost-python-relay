# traderspost-python-relay

**A Python package for the server of a trading app on [TradersPost](https://traderspost.io).** It stands between your app and TradersPost. To the app it looks like TradersPost, so the app uses a
[TradersPost SDK](https://docs.traderspost.io) as always, with your address as its base URL. Your server holds the tokens and the live connections, decides
which calls the app may make, and runs your own code. You do not need it for an app that talks to TradersPost by itself.

You need Python 3.10 or newer. The package is not on PyPI yet, so say where it is:

```bash
uv add git+https://github.com/TradersPost/traderspost-python-relay@v0.1.0
```

[`example/server.py`](example/server.py) is a whole server.

**To start an app, copy the template** [traderspost-python-server](https://github.com/TradersPost/traderspost-python-server): `tp new my-app --server python` of the
[TradersPost command line](https://github.com/TradersPost/traderspost-cli) does that.

**The public API is not open to everyone yet.** The [documentation](https://docs.traderspost.io) has the news.

- **It can sleep.** It connects to TradersPost when a device connects, and disconnects half a minute after the last one left. Then it holds nothing open, and
  the next device wakes it. With `always_on` your own code runs for everybody who is signed in, with no device connected and again after a restart. That needs
  a host that never sleeps.
- **You decide where sign-ins are kept.** Without a `Store` they are in memory and end with the process. Write the five functions of
  [`Store`](src/traderspost_relay/store.py) for your database, and set a `secret` of 32 characters or more: what the store gets is encrypted with it.
- **More than one process can run,** behind any load balancer, with the same store and secret. One of them renews a token at a time, and your own code runs for a
  person in one of them. When that process dies, another goes on with it within two minutes.
- **`before` sees every change before it is sent,** and can change it or refuse it. `after` gets the answer. A call is never sent twice.
- **`happened` can hear a thing twice, and miss one.** After an interruption there is a new snapshot: compare it with what you knew, and look at the open orders
  before you send one.
- The devices of a person share one connection for each kind of data in a process, and with it the
  [limits of a connection](https://docs.traderspost.io/docs/developer-resources/public-api-streaming).

Everybody trades only in accounts of their own: never use the sign-in of one person for another.

## It is one program that keeps running

One process with [asyncio](https://docs.python.org/3/library/asyncio.html) serves everybody at the same time. So:

- **Your own code must not block.** While `time.sleep()`, `requests`, psycopg2 or the ORM of Django waits, nobody else is served. Use `asyncio.sleep()` and libraries for
  asyncio, such as httpx, asyncpg and redis.asyncio. `who.client`, the TradersPost SDK for the person, is one. Put what has no such library into
  `await asyncio.to_thread(...)`. When your code blocks for a minute, another process can take it over while it still runs.
- **Do not catch `asyncio.CancelledError` and go on.** It is how your code is told to stop.
- **The system limits how many connections a process has.** `serve()` raises that limit as far as it may. A third of it is for devices, and the next ones are refused
  with a 503 and try again.
- To use it next to Django or Flask, run it as a program of its own, and let the two talk over HTTP, a queue or the database.

`serve()` starts a web server, which is [uvicorn](https://www.uvicorn.org). The relay is an ASGI app, so you can also put it into a server of your own: call `start()`
before and `stop()` after, or turn on the lifespan protocol there. Use one worker for each process, and turn off the access log, as the address of a sign-in has a code in it.

## What it is made with

- [traderspost](https://github.com/TradersPost/traderspost-python-sdk), the SDK. It keeps the live connections to TradersPost.
- [httpx](https://www.python-httpx.org) for the calls. The SDK uses it too, and it does not send a call again by itself.
- [uvicorn](https://www.uvicorn.org) and [Starlette](https://starlette.dev) for the web server: the usual ones, small, and also for WebSockets.
- [cryptography](https://cryptography.io) for the encryption of what is kept.

## Work on it

```bash
uv sync
uv run ruff format --check && uv run ruff check && uv run mypy && uv run pytest
```

The tests need no account and no network: they start a pretend TradersPost on this computer.

| File in `src/traderspost_relay/` | What is in it |
| ---- | ------------- |
| `relay.py`, `config.py`, `refused.py` | What you call |
| `store.py`, `_vault.py` | What is kept, and its encryption |
| `_sign_in.py`, `_sessions.py`, `_tokens.py` | The sign-in, and the renewal of tokens |
| `_calls.py`, `_api.py` | The calls |
| `_people.py`, `_member.py`, `_line.py` | The live data, shared by the devices of a person |
| `_devices.py`, `_device.py` | The connections of the devices |
| `_own_code.py` | Runs your own code, in one process at a time |
| `_server.py`, `_times.py`, `_together.py` | The web server, and small helpers |

What begins with `_` can change at any time.

## License

[Apache 2.0](LICENSE)
