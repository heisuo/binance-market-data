# Same-signal HIBT comparison

This is a shadow experiment, not a second execution strategy. Original Binance spot
features, model, signal direction, 3-second simulated entry delay and 180-second
holding time remain unchanged. Live delivery services are not dependencies of these
new services and never wait on them.

`market_data.hibt` subscribes to the public `btc_usdt.index` and `eth_usdt.index`
topics at `wss://fapi.hibt0.com/v2/ws`. These are contract index observations, **not**
exchange fills, executable bid/ask quotes or the Binance feature input. Official
schema: https://apidoc.hibt.co/hibt-openapi-cn/he-yue-jiao-yi . No credentials.

Quotes are stored with exact decimal prices, exchange time, local receive time
and connection ID. For each target the last observation with exchange time at or
before the target, no older than 2 seconds, and received by target +2 seconds is
eligible. Connection coverage is required. Future observations and disconnected
gaps are excluded. No rounding forward, interpolation, REST backfill or alternative
price channel is used. Quotes expire after seven days; database/WAL capped near
512 MiB. Host clock synchronization must be healthy; future skew over 1 second is
rejected. The API is loopback-only on 8766.

`seconds_reversal.paired_b3` reads the existing B3 order database in SQLite
read-only mode. A persistent initial watermark excludes historical orders. It
freezes eligible observations after their receive window closes, records missing
data separately, and never sends POST requests. Original BN simulation outcomes
are compared with HIBT index outcomes using the same order ID/direction/times.
Decimal equality is a tie, not the removed 0.05 tolerance.

Both valid settled legs are required for paired win rates; each rate excludes its
ties. Report paired counts, win/loss flips, tie changes and missing/pending counts.
These are simulated results, never account fills or realized account PnL.

Optional ops config keys: `paired_db=/var/lib/b3-paired/pairs.db` and
`hibt_url=http://127.0.0.1:8766`. Without them existing behavior is preserved,
except complete zero-signal hourly reports are now silent. Delayed settlements
are retained until a later nonempty hour. Hard faults still alert; transient
network outages/recoveries remain quiet until the existing 120-second timeout.

## Deployment and rollback

Install the two separate systemd units from `deploy/binance_b3`. Their `flock`
writer locks are mandatory; never launch another writer manually. Each runs as
its own unprivileged user, with resource limits, no execution socket and no
trading/notification credentials. Give b3-paired read-only ACLs on paper.db and
its WAL/SHM plus traversal of its directory; give b3-ops read-only ACLs on pairs.db
and its WAL/SHM, including defaults for files recreated by SQLite. Do not grant
write access to source databases. Existing ops virtualenv supplies aiohttp.

Test isolated copies before enabling units. Back up ops config/database, switch
only ops code in an inactive timer interval, and verify paper, outbound and BN
collector PIDs/configuration hashes did not change. Observe natural signals only.
Rollback: restore the previous ops link/config during an inactive timer interval,
then stop/disable only b3-paired and hibt-market-data. Preserve their databases and
all original trading ledgers. Never restore an old paper/outbound database.
