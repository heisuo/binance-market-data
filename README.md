# Binance market data collector

Independent, read-only BTCUSDT and ETHUSDT Binance **spot** closed one-second
OHLCV collection service. It has no model, account, trading API key or order
execution dependency. B3 and future strategies consume its HTTP/WS API.

## Local use

Use Python 3.12 in a dedicated virtual environment:

```sh
python -m pip install -r requirements-market-data.txt
python -m market_data --help
python -m unittest discover -s tests -v
```

The full schema, closed-bar clock/repair policies, API, data retention and
readiness contract are documented in [market_data/README.md](market_data/README.md).
The service/config templates are in `deploy/binance_b3/`; the directory name is
retained for compatibility, but the collector is independent of B3.

```sh
python -m market_data --config /etc/quant-market-data/config.json
```

The config above must be staged deliberately by an operator. Creating this
repository does **not** install, restart or change a running service. Bind only
to loopback; never expose the API directly to the internet. Keep databases,
logs, environments and private configuration outside the checkout.

## Error reporting boundary

The collector writes rotating logs, health state and sanitized structured
hard-error provenance. It does not send PushPlus itself. The separate B3 ops
service in [the B3 repository](https://github.com/heisuo/btc-eth-3m-lightgbm-v3)
monitors these signals and sends alerts. Short network interruptions and
successful reconnects are silent; persistent connection failure and hard bugs
are handled by that observer. To use alerts without B3, supply an independent
observer consuming the same health/log contract.

## Provenance and validation

Initial source export: B3 development commit
`a15c03e744667859ca3db61cddf85a9ecf697723` (collector source was unchanged in
the following documentation-only commit). No historical candles/features or
credentials are included. See `docs/VALIDATION.md` for this repository's tests.

Known historical limitation: a full local WSL/Linux run had an unresolved
collector warmup/reconnect fixture timeout; a separate combined live-validation
probe also failed a timing assertion. Windows passing does not establish Linux
production acceptance. Do not silently tune timeouts or enable trading based on
repository publication.
