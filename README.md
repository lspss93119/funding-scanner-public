# funding-scanner

`funding-scanner` is a read-only terminal consumer of the public
`trading-core` provider contracts. It compares normalized perpetual funding
observations, applies a top-of-book reference-liquidity admission policy, and
never submits orders, accepts RFQs, transfers funds, or requires API keys.

## Local setup

From this repository, install the sibling package and this package in editable
mode:

```bash
python3 -m pip install -e ../trading-core[ccxt]
python3 -m pip install -e .[dev]
```

Run either packaged entrypoint:

```bash
python3 -m funding_scanner
funding-scanner
```

Both commands use `DRY_RUN`-equivalent read-only behavior by design: the MVP
does not contain execution code or credential loading. Default provider
preflight checks verify that each configured venue exposes catalog, funding,
either bulk top-of-book or order-book capabilities. `--skip-health-check`
bypasses only that preflight; it does not fabricate data.

## Configuration

The application defaults are 10 seconds between scans, 30 minutes between
metadata-universe refreshes, an 8-hour comparison horizon, compact output, a
reference notional of 5000 USD-equivalent, and
`liquidity_policy = "exclude"`. Runtime scheduling always uses the configured
`refresh_interval_seconds` and
`market_refresh_interval_minutes`; those values are not hard-coded into the
loop.

Reference liquidity is an admission gate for each candidate: the long leg's
best ask price multiplied by its best ask base-asset amount and the short
leg's best bid price multiplied by its best bid base-asset amount must each be
at least `reference_notional_usd`. `PASS` candidates are admitted by default;
`FAIL` candidates are excluded and counted as `liquidity_below_reference`,
while `UNKNOWN` candidates are excluded and counted as `liquidity_unknown`.
Set `liquidity_policy = "show"` for diagnostic output that preserves all three
statuses. `reference_notional_usd = 0` is a valid threshold, not a disable
switch. This is a best-level top-of-book check, not a full-depth liquidity
claim.

The MVP freshness window is exactly one configured scan refresh interval:
`FreshnessPolicy(max_age=config.refresh_interval)`. It does not add a second
`max_data_age` setting. A failed current funding, top-of-book, or order-book
request is missing for that scan; the scanner never reuses an older data
snapshot.

Funding freshness is evaluated at completion of the funding collection phase.
Market-enrichment freshness is evaluated at completion of the enrichment phase.
Later enrichment latency does not retroactively stale funding observations.

The scanner pipeline is `catalog → scanner eligibility → common universe →
bulk funding → finder → candidate enrichment → liquidity admission`.
Eligibility keeps perpetual
instruments unless the canonical provider explicitly reports
`is_active=False`; `is_active=True` and unknown `None` remain eligible.
Explicitly inactive instruments are excluded before cross-venue matching, so
they do not enter the common universe, funding requests, finder, or enrichment
requests. Catalogs remain provider metadata; this is scanner product policy.

Each scan first collects the common universe's funding rates once per venue
through the public bulk-funding capability. Providers without that capability
use the existing single-instrument funding path. The finder evaluates those
rates before candidate top-of-book enrichment. Providers with the public bulk
top-of-book capability use one bulk request per venue; other providers use
candidate-only single order-book requests and extract level one. Both paths
feed entry basis and top-level reference liquidity from the same bid/ask
prices and amounts. If the finder returns no candidates, no market enrichment
requests are made.

Rates use decimal-fraction units (`0.001` means `0.10%`). A user may provide a
taker-fee override without credentials:

```toml
[fees.binance]
taker = 0.0005
```

The public-only scanner does not know a user's VIP/account fee automatically.
If no venue taker-fee override is configured, Net Edge may be `N/A`; gross
funding opportunities can still be shown when `show_unknown_fee = true`.
Unknown fees are never converted to zero. Entry basis is also never deducted
from the funding Net Edge.

The six common CLI overrides are:

```text
--config PATH
--refresh SECONDS
--limit INTEGER
--min-net-edge DECIMAL_FRACTION
--display compact|detailed
--skip-health-check
```

CLI values take precedence over TOML, then application defaults. Optional
append-only JSONL history is enabled with:

```toml
[history]
enabled = true
path = "data/funding-history.jsonl"
```

History receives every post-filter, post-ranking opportunity before terminal
display truncation and stores structured Decimal/datetime values as JSON-safe
strings or numbers.

## Raw market recorder

`funding-recorder` is a separate low-frequency, read-only process for building
raw quote history. It refreshes the common eligible Binance/Hyperliquid
perpetual universe and records one canonical level-one observation per
instrument at the default `HH:05 UTC` hourly schedule:

```bash
funding-recorder
funding-recorder --once --database /tmp/market-history-test.duckdb
```

The default DuckDB file is `data/market-history.duckdb`. An optional TOML
section can override recorder-only settings without changing scanner strategy
defaults:

```toml
[recorder]
database_path = "data/market-history.duckdb"
sample_minute_utc = 5
```

The recorder stores only instrument metadata, raw bid/ask observations, and
collection errors. Decimal market values are persisted as exact strings;
derived basis, spread, funding, liquidity, and strategy fields are not stored.
It does not collect funding history, use `HistoryWriter`, or submit any
authenticated or trading request.

## Network-free verification

The default test suite uses deterministic fake public providers and does not
contact Binance or Hyperliquid:

```bash
pytest -q
ruff check .
ruff format --check .
mypy src tests
python3 -m funding_scanner --help
```
