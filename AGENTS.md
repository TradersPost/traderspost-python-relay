# Rules for working on this package

For AI coding agents and for people. To build an app, use the template [traderspost-python-server](https://github.com/TradersPost/traderspost-python-server) instead. It does
the same as [traderspost-go-relay](https://github.com/TradersPost/traderspost-go-relay) and [traderspost-php-relay](https://github.com/TradersPost/traderspost-php-relay): a
change of what it does belongs in all of them.

`uv run ruff format --check && uv run ruff check && uv run mypy && uv run pytest` has to pass before a change is done. The README says what is in which file.

1. **A token or ticket of TradersPost never leaves the server.** Not in an answer, a log or an error, and into the store only encrypted.
2. **A call is sent once.** `tests/test_calls.py` has a test that the HTTP client does not repeat one by itself. Keep it.
3. **One renewal of a token at a time,** in all processes together. A refresh token works once.
4. **An outage signs nobody out.** Neither TradersPost nor the store may be down and cost somebody their sign-in.
5. **Your own code runs for a person in one process at a time.** The claim is given back only when the code has stopped.
6. **Nothing blocks.** Between two `await`s no other code runs, so what is checked there stays true. After an `await`, check it again.
   Before Python 3.12 `asyncio.wait_for()` can lose a cancel, so a loop with one in it also looks whether it is over.
7. **One slow device holds up nobody.** What is written to a device goes into its own queue.
8. **The app is told when data is old.** When the connection to TradersPost is lost, the devices are disconnected.
9. **All people share one HTTP client,** so it remembers nothing: no cookies, no headers.
10. A change of what it does comes with a test, and the tests use no account and no network.
