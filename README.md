# Ferris Market Data Backend

Open-source Rust backend with stock CCXT REST snapshots and shared realtime market-data streams.

CCXT migration status and phase approvals live in `FERRIS_V2_PLAN.md`; broader product planning lives in `ROADMAP.md`.

Frontend integration guidance lives in [INTEGRATION_README.md](INTEGRATION_README.md).
For an existing client moving to the rewritten backend, start with
[FRONTEND_MIGRATION_GUIDE.md](FRONTEND_MIGRATION_GUIDE.md): endpoint examples,
response shapes, partial-statistics rendering, chart bootstrap, and current limits.

- unified endpoint shapes (`fetchTrades`, `fetchTickers`, `fetchOHLCV`, `fetchOrderBook`, `fetchMarkets`, `fetchMarketStats`)
- backend websocket fanout for realtime channels (`GET /v1/ws`)
- native `phoenix` adapter: public perpetual market catalog, tickers with shared `allMids` mid-prices and exchange-snapshot open interest, signed fills, candles, order books, bulk market stats, and native websocket trades/candles/order books
- Hyperliquid public trades use the stock recent-trade window; no additional history collector/cache

## Why this exists

Frontend apps (including Electron and web frontends) often cannot directly use server-side exchange SDK behavior the same way backend code does. This service acts as a hostable bridge:

- you can run it for public users (for example on Hetzner)
- users can self-host their own backend
- your frontend uses one clean API contract regardless of exchange
- app clients subscribe to backend websocket topics instead of high-frequency HTTP polling for live updates

## Realtime Architecture

- app client connects once to `GET /v1/ws` and sends `subscribe` / `unsubscribe` commands
- trades/books/candles/liquidations use exchange + channel + symbol (+ params) topics and shared upstream websocket streams; a liquidations topic may be all-market (`symbol` omitted) where the venue has one stream for every market
- statistics share one exchange/scope acquisition across all-market and selected projections
- clients receive topic-specific updates; statistics use ordered snapshots and revisioned deltas
- per-client order-book depth is a borrowed slice of the owned shared book; rendering top-N does not clone or truncate the stock backing state. Each publication is converted only as deep as its deepest current viewer, and each distinct view (depth, amount unit) is serialized once and reused by every client rendering it
- shared topics retain 512 updates; client outgoing queues retain 256 messages, report broadcast lag, and close a full-queue client without blocking acquisition; order books wait outside that queue, and a client that is behind receives only the newest per topic. Client sockets disable Nagle (`TCP_NODELAY`); frames queued for a client leave in one flush, at most one flush per millisecond
- idle topics are closed, and dropped upstream streams reconnect with backoff

## Current scope

- Snapshot endpoints (bootstrap/fallback):
  - `POST /v1/fetchTrades`
  - `POST /v1/fetchTickers`
  - `POST /v1/fetchOHLCV`
  - `POST /v1/fetchOrderBook`
  - `POST /v1/fetchImpact`
  - `POST /v1/fetchMarkets`
  - `POST /v1/fetchMarketStats`
- Capability discovery: `GET /v1/capabilities` (no upstream acquisition)
- Browsers may remember a CORS preflight answer for two hours (`Access-Control-Max-Age: 7200`).
- DefiLlama proxy: `GET /v1/defillama/protocols`, `GET /v1/defillama/protocol/{slug}`, and every chain with its TVL, DEX volume, fees and stablecoins, `GET /v1/defillama/chains`, and what lending, staking and saving pay, `GET /v1/defillama/yields`; see [DefiLlama TVL](#defillama-tvl)
- A coin's largest pools on decentralized exchanges, from GeckoTerminal: `GET /v1/dex/pools/{symbol}`; see [DEX pools](#dex-pools)
- The Ethos accounts behind a coin, its project's and its founders': `GET /v1/ethos/tokens/{symbol}`; see [Ethos accounts of a coin](#ethos-accounts-of-a-coin)
- Ethos' trust markets and users: the other routes under `GET /v1/ethos/`; see [Ethos markets and users](#ethos-markets-and-users)
- Crypto Fear & Greed Index: `GET /v1/fear-greed`; see [Fear & Greed Index](#fear--greed-index)
- Which sector each market of an exchange belongs to: `GET /v1/sectors`; see [Sectors](#sectors)
- How much an exchange's large perpetuals move like one market: `GET /v1/correlations`; see [Recorder](#recorder)
- Options of Deribit, Bybit and Binance in one shape, and DVOL beside realised volatility: `GET /v1/options`, `GET /v1/options/{venue}/{underlying}`, `GET /v1/volatility/{coin}`; see [Options](#options)
- Hyperliquid's traders and vaults ranked, and the names they chose: `GET /v1/hyperliquid/traders`, `GET /v1/hyperliquid/vaults`, `GET /v1/hyperliquid/names`; see [Hyperliquid traders and vaults](#hyperliquid-traders-and-vaults)
- Published figures over time from many sources, one catalog and one shape: `GET /v1/series`, `GET /v1/series/{id}`, `GET /v1/series/latest`; see [Series](#series)
- What an exchange's markets cost at New York's last stock market close: `GET /v1/us-close`; see [Recorder](#recorder)
- The liquidations that were recorded, and those Bitfinex and Nado publish: `GET /v1/liquidations`; see [Recorder](#recorder)
- The recorder's state and every recorded market in dollars with its changes: `GET /v1/recorder`, `GET /v1/recorder/markets`; what is far from a market's own last 30 days: `GET /v1/recorder/unusual`; what was added and removed at each price: `GET /v1/recorder/oi-profile`; the markets added up by exchange and by coin: `GET /v1/market-totals`; the exchanges compared: `GET /v1/exchanges`; see [Recorder](#recorder)
- The past of a market's figures, and the funding every perpetual of an exchange paid: `GET /v1/market-history`, `GET /v1/funding-summary/{exchange}`, `GET /v1/funding-grid/{exchange}`; see [Market history](#market-history)
- The terms of one market, its leverage tiers and index among them: `GET /v1/contract`; see [Market history](#market-history)
- Positions of the largest wallets on a venue, what share of the open interest they are, and what they changed in 24 hours: `GET /v1/census`, `GET /v1/census/{exchange}/positions`, `GET /v1/census/{exchange}/changes`; see [Census](#census)
- Large TWAPs running on Hyperliquid: `GET /v1/hyperliquid/twaps`; see [Census](#census)
- Dated events, and what each exchange says of its own state: `GET /v1/events`, `GET /v1/exchange-status`; see [Events](#events)
- Layouts that Lattice's users share, by code or by name, and ranked by how often they were opened: `/v1/layouts`; see [Shared layouts](#shared-layouts)
- Hyperliquid's buybacks, supply and revenue, and the apps built on it: `GET /v1/hyperliquid/network`, `GET /v1/hyperliquid/apps`; see [Hyperliquid as a business](#hyperliquid-as-a-business)
- Hyperliquid's outcome markets, the Fed's next decision among them: `GET /v1/outcomes`, `GET /v1/outcomes/{id}/history`; see [Outcome markets](#outcome-markets)
- Bitcoin network data from mempool.space (difficulty, hashrate, mining pools, block fees/sizes, fee estimates, mempool history; no price data): `GET /v1/bitcoin/*`, cached and rate-limited like DefiLlama; see [Bitcoin network data](#bitcoin-network-data-mempoolspace)
- Realtime endpoint:
  - `GET /v1/ws` (channels `trades`, `orderbook`, `ohlcv`, `liquidations`, `marketstats`)
- Realtime channel support:
  - `trades`: `hyperliquid`, `binance`, `bybit`, `aster`, `extended`, `lighterxyz`, `apex`, `bitfinex`, `kucoin`, `nado`, `phoenix`, `txflow` (Nado production handshake blocked; see below)
  - `orderbook`: `hyperliquid`, `binance`, `bybit`, `aster`, `extended`, `lighterxyz`, `apex`, `bitfinex`, `kucoin`, `phoenix`, `txflow`
  - `ohlcv`: `hyperliquid`, `binance`, `bybit`, `aster`, `extended`, `apex`, `bitfinex`, `kucoin`, `nado`, `phoenix`, `txflow` (Nado production handshake blocked; see below)
  - `liquidations`: `binance` (one all-market stream, USD-M), `bybit` (per market), `extended` and `lighterxyz` (venue-flagged prints of the shared trades stream); unsupported with a reason everywhere else, including `hyperliquid`. See [Realtime Liquidations Stream](#realtime-liquidations-stream-websocket)
  - `marketstats`: `binance`, `bybit`, `extended`, `aster`, `apex`, `bitfinex` (`sharedPolling`), `hyperliquid`, `lighterxyz` (`sharedPollingAndWebSocket`), `kucoin`, `nado` (`sharedPolling`), `variational` (`sharedPolling`), `phoenix` (`sharedPolling`), `txflow` (`sharedWebSocketCache`, polled locally)
- exchange supported:
  - `hyperliquid` (`fetchTrades`, `fetchOHLCV`, `fetchOrderBook`, `fetchMarkets`, `fetchMarketStats`)
  - `binance` (`fetchTrades`, `fetchOHLCV`, `fetchOrderBook`, `fetchMarkets`, `fetchMarketStats`)
  - `lighterxyz` (`fetchTrades`, `fetchOHLCV`, `fetchOrderBook`, `fetchMarkets`, `fetchMarketStats`)
  - `bybit` (`fetchTrades`, `fetchOHLCV`, `fetchOrderBook`, `fetchMarkets`, `fetchMarketStats`)
  - `aster` (`fetchTrades`, `fetchOHLCV`, `fetchOrderBook`, `fetchMarkets`, `fetchMarketStats`)
  - `extended` perpetual public market data: all five snapshot endpoints plus realtime trades, order books, OHLCV, and marketstats
  - `apex` Omni perpetuals: all five snapshot endpoints and all four realtime channels; see [Apex support](#apex-omni-support)
  - `bitfinex` spot and linear perpetuals: all five snapshot endpoints and all four realtime channels; see [Bitfinex support](#bitfinex-support)
  - `kucoin` spot and perpetuals: all five snapshot endpoints and all four realtime channels; see [KuCoin support](#kucoin-support)
  - `phoenix` Eternal perpetuals: native `fetchMarkets`, `fetchTickers`, `fetchTrades`, `fetchOHLCV`, `fetchOrderBook`, and market stats; ticker prices use a shared `allMids` WebSocket subscription and are explicitly mid-prices, with open interest in coins from the bulk exchange snapshot. Market stats read `/v1/markets/stats/latest`, one call for all markets: mark, oracle (as index), the mark price 24 hours ago, open interest in coins, volume, and funding in percent per hour. Last price and settled funding are not published. Market symbols accept `BASE`, `BASE/USD`, and `BASE/USD:USD` and display as `BASE/USD`.
  - `variational` perpetual and swap listings: `fetchMarkets` and polling-backed `fetchMarketStats`
  - `txflow` perpetuals (spot and outcome markets are out of scope): native `fetchMarkets`, `fetchTickers`, `fetchTrades` (latest 300), `fetchOHLCV`, `fetchOrderBook` (maximum 20 levels), market stats, and shared native realtime trades, books (up to 200 levels), and candles; see [TxFlow native contract](#txflow-native-contract).
  - market-data only (no private trading endpoints yet)
- For Extended RFQ markets (`info.isRfq: true`), the standard REST and websocket books are indicative, not the RFQ real-book stream. Ordinary order-book markets are distinct; this is not an exchange-wide liquidity limitation. Spot, private trading/account, funding history, and account streams are not supported.
- Extended REST and websocket URLs are configurable for testnet deployments.

## CCXT REST snapshot contract

- A single Phoenix cache owns the bulk `/v1/view/exchange/markets` metadata/snapshot and one lazy `allMids` subscription. Stats callers share one answer of `/v1/markets/stats/latest` for 30 seconds.
- The Phoenix and TxFlow catalogs refresh once for all callers. A failed refresh is remembered for 5 seconds and answers everyone without another upstream request. If a refresh fails to get an answer, or takes longer than 1 second, REST calls and subscriptions use the last good catalog, up to 10 minutes old for Phoenix and 1 hour for TxFlow. An invalid catalog response is never covered this way. Phoenix tickers omit open interest older than 90 seconds.
Real HTTP snapshots were exercised for the original six venues and subsequently for Apex. Extended's missing-User-Agent HTTP 403 is fixed by an Extended-only `Ferris/1.0` header on stock HTTP clients; live catalog, statistics, trades, candles, and book snapshots passed. Its stock WebSocket streams connect and deliver: on 2026-12-09 `trades`, `orderbook` and `ohlcv` (trade and mark-price candles) were verified live on BTC-USD over `/v1/ws`, and `/v1/capabilities` advertises all three. The 403 on the WebSocket upgrade recorded earlier as CCXT-004 no longer occurs. There is no native REST fallback.

Deployment note: `/v1/ws` is a required HTTP WebSocket-upgrade route. A plain `GET` without `Connection: Upgrade` should return `400`, not `404`; a real upgrade must reach the Axum process. If production returns `404` while REST routes work, the deployed binary or reverse-proxy route is stale/missing, not a Phoenix upstream failure.

### Selection and response differences

- `exchange` still defaults to `hyperliquid`. Binance defaults to USD-M linear; Bybit data requests default to linear, while its catalog combines linear, inverse, and spot.
- Use `params.type` (`spot`, `perp`/`swap`, `future`, `option`), `category` (`spot`, `linear`, `inverse`, `option`), `subType`, and `settle` for stock-supported products. Carry the same product selectors from catalog discovery into subsequent snapshots, including requests using opaque `marketId` strings; a nondefault identity does not load another acquisition profile automatically. Conflicting or ambiguous identities fail rather than select an arbitrary market.
- `params.coin` overrides `symbol` except on Lighter, which uses `market_id`/`marketId`. Aliases must resolve against metadata. Case, punctuation, Unicode, quote, settlement, expiry, and DEX distinctions are not inferred from ticker spelling.
- Catalog display symbols remain `BASE/QUOTE`; trade/book responses return the resolved CCXT symbol, not an echo of the input alias. Assets, precision, contract size, optional fields, and trade `info` now follow stock output. Catalog identity exists for all retained products; it does not imply statistics support for that product.
- Hyperliquid default and linear catalogs include stock CCXT HIP3 deployed perpetual markets. Their native DEX identity is preserved in `dex`; REST and realtime market-data requests use the opaque catalog `marketId` and native DEX coin handle. Ferris raises stock CCXT's default ten-DEX `fetchMarkets.hip3.limit` to the maximum representable list length, so every deployer returned by Hyperliquid discovery is loaded deterministically; deployers absent from the upstream `perpDexs` response remain unavailable.
- Trades are newest-first; candles are oldest-first. `since` and end bounds are inclusive milliseconds. Recent-only trade APIs filter their returned window; requesting an old time does not create historical coverage.
- Candles remain `[timestamp, open, high, low, close, volume]`; volume is `null` when stock omits it, including Bybit mark/index/premium-index and Extended mark/index candles. Missing/nonfinite required prices or invalid book levels produce `UPSTREAM_DATA_INVALID`, not zero-filled data.
- Book timestamps/nonces retain stock provenance. Extended REST book time is CCXT receipt time, not exchange time; Lighter REST book time/nonce are absent; Bybit full/RPI books have no nonce from the stock parser. Lighter returns individual orders, so multiple rows can share a price; these are not aggregated price levels.
- Book amounts retain venue/product units by default. Set `params.amountUnit: "base"` on REST books or live `orderbook` subscriptions to opt into base-asset amounts. Every book reports `amountUnit`, `amountCurrency`, `sourceAmountUnit`, `amountConversion`, `liquidityKind`, and `liquidityTimestamp`; native and base views share upstream acquisition. Missing/unverified multipliers fail explicitly, not by silently returning contracts as base. A Bybit inverse contract is one US dollar.

### Limits and optional sources

Defaults remain 100 trades and 200 candles. Positive trade/candle limits are capped: Binance/Bybit 1,000; Aster trades 1,000 and candles 1,500; Hyperliquid 5,000 (actual trades limited to the upstream window); Lighter trades 100 and candles 500; Extended trades 1,000 and candles 10,000; Apex trades 1,000 and candles 200 (from `since` on, which Apex itself ignores without an end); Bitfinex trades/candles 10,000; KuCoin trades 100 and candles 1,500 spot / 200 contract. Bybit spot trades are capped at 60. Zero limits are rejected.

Book display depth uses top-level `limit`, then `params.levels`, `depth`, `limit`. Default 100, except Hyperliquid 20 and Bybit options 25. Maxima: Hyperliquid 20, Lighter 100, Apex 200, Bitfinex 250, Binance/Aster/Extended 1,000 (Binance spot 5,000), Bybit 10,000 (options 25). Over-depth requests return 501 instead of silently clamping. Bybit spot above 200 and contracts above 1,000 use stock's full-book endpoint. Binance contract depth is rounded up to a supported source limit before top-N projection.

- Candle timeframe precedence: top-level `timeframe`, then `params.timeframe`, `interval`, then `1m`. Stock-supported native timeframe aliases are accepted. Unsupported intervals and Bybit option candles return 501.
- `params.until` precedes `endTime`, except Extended prefers `endTime`; Lighter also accepts `endTimestamp`/`end_timestamp` after `until`. For Hyperliquid/Lighter/Extended candles, `since` without an end bound requests a window of `limit` intervals from `since`.
- Binance/Bybit accept candle `price: mark | index | premiumIndex`; Aster/Extended accept `mark | index`. These require contracts; Bybit premium-index requires linear. Extended `candleType: trades | mark-prices | index-prices` takes precedence over `price`.
- Lighter retains `set_timestamp_to_end`/`setTimestampToEnd`. Hyperliquid books retain `nSigFigs` and `mantissa`. Binance linear and Bybit contract books expose `rpi: true`; Bybit RPI is capped at 1,000.
- Unknown/unavailable options return 501 / `UNSUPPORTED_FEATURE`; invalid symbols or conflicting selectors return 400 / `BAD_SYMBOL`. Catalog errors retain the nested `{error:{code,message}}` envelope; ordinary snapshot errors remain flat `{code,message}`.
- CCXT catalogs are loaded at start (venues side by side, each within its rate limit, without delaying start-up; one that fails is asked again after a growing pause of 5 seconds to 5 minutes) and shared per acquisition profile by every request. A copy older than 30 seconds is still served at once while one reload runs behind it. After a failed reload the copy is kept (statistics then report `enumerationComplete: false` and the failure in `sourceFailures`) and further reloads wait out the same growing pause. A copy older than one hour is no longer served: requests then wait for the venue and get its error if it is down. A symbol that is unknown to a copy at least 30 seconds old waits for one reload before it is rejected (at most one such extra reload per reuse period), so new listings are found on first request. Nothing reloads without a request, so an idle venue costs no upstream calls. The `timestamp` of a `fetchMarkets` response is when its rows were received from the venue, not when the request was answered; only Variational reports the answer's time, over its own 30-second cache.
- Hyperliquid loads one catalog for every product: `spotMeta`, both context lists, `perpDexs` and one request per deployer DEX, at the default `info` weight against a 1,200-per-minute IP budget. It is reloaded once it is five minutes old (`HYPERLIQUID_CATALOG_TTL_MS`), whether or not somebody watches statistics, which come from [elsewhere](#hyperliquid-market-statistics). The classes of builder markets (`perpCategories`, one more request) are read at most once per `HYPERLIQUID_CATALOG_TTL_MS`; if that fails, the catalog loads all the same with the classes known before, or `null`.
- One process counts the weight of all its Hyperliquid requests over 60 seconds. What a client asks for is always sent. Ferris's own background work is sent only while the total stays within 70% of `HYPERLIQUID_WEIGHT`, so that a catalog load and clients' requests fit beside it. It waits for the first 60 seconds after a start, because the process before may have spent that minute, and for 60 seconds after a rate refusal, doubling to 10 minutes. Candles and trades are spaced by the weight they really cost: after a chart of 5,000 candles the next request waits 5 seconds. The count is per process, the limit per IP address: processes that share an address have to share it out through that setting and `HYPERLIQUID_CONNECTIONS`.
- Trades, candles and books of one CCXT exchange are fetched side by side, at most 16 calls of each kind at a time, within one stock CCXT rate limit. Catalog loads and statistics polls share another, so no request waits for the cost of those, or for a call of another kind that the exchange leaves unanswered. Hyperliquid snapshots and all Lighter, KuCoin and Nado requests are spaced wider than stock CCXT spaces them, to keep the exchange's total within its budget. Lighter allows an address 60 requests a minute for everything: charts and books, market history, the census and the notices share one count of them, a refusal of one stops all, and a snapshot that would have to wait over 20 seconds for its turn fails like a refused one. After an upstream rate refusal the exchange gets one call at a time until it answers one otherwise, or leaves one unanswered for the whole request timeout. A failed call does not reload the exchange's metadata.
- Equal CCXT `fetchTrades`, `fetchOHLCV`, and `fetchOrderBook` requests that are pending at the same time share one upstream call, and every caller receives its result or its error. If the connection to the exchange is lost before a complete answer and at least two callers are still waiting, the call is made once more before the error is returned; timeouts are not retried, and of the exchange's own answers only a Bybit rate-limit refusal is (next item). Equal means the same exchange, `symbol` spelling, `limit`, `since`, `timeframe`, and `params`, where only the key order inside `params` is ignored. This is not a cache: once the answer is delivered, the next request makes its own call. A queued request whose callers have all disconnected is not sent upstream.
- When Bybit refuses a `fetchTrades`, `fetchOHLCV`, or `fetchOrderBook` call for its rate (`retCode` 10006, or HTTP 429 without a JSON body), the call is made again after a pause of half a second, at most four times, only while a caller is still waiting, and not once the request is eight seconds old. That adds at most two seconds plus the time of the repeated calls, and more only if several are refused at once, which then also wait for each other's pauses; if the last one is refused too, its error is returned as `UPSTREAM_REQUEST_FAILED`. No other Bybit trades, candles or book request is sent during a pause, not even one that was waiting for the rate limit already, and the refused one then goes first. Statistics polls, metadata loads and other exchanges are neither delayed nor retried.

## TxFlow native contract

TxFlow's API resembles Hyperliquid's but is not compatible with it, so it has its own native adapter rather than a CCXT path. Every `/info` request sends `x-api-version: 2026-08-16`, and responses must carry the `{success, code, data}` envelope. Requests use the catalog's numeric instrument id; the `coin` names in responses vary by endpoint and are never used as keys.

- Symbols are `BASE/USDC:USDC`. `BASE`, the native `BASE-USDC`, and the numeric id are accepted aliases. Spot-shaped input (`BASE/USDC`) and spot ids (>= 10000) are rejected with `BAD_SYMBOL`, even though upstream serves spot data for them.
- The catalog (`perpMeta`) is cached for 5 minutes and the last good copy is kept for up to 1 hour if a refresh fails. Ticks and size steps stay exact decimals; negative `szDecimals` (e.g. PEPE, size step 100000) are supported. Halted markets that are still listed remain `active`; `info.native.haltTrading` exposes the halt. Only delisted markets are inactive. `info.native` holds the raw `perpMeta` row.
- `info.category` is a display-only asset-class label from `marketTags`: `stock`, `index`, `commodity`, `fx`, `pre-ipo`, or `crypto`. Unknown or conflicting tags give no label, and a `marketTags` failure keeps the last good labels. The label never changes `marketId`, identity, or stats selection.
- Tickers and market stats come from one shared `/ws allAssetCtxs` subscription. It starts lazily and is released after 5 minutes without readers. Nothing makes per-market REST calls. Market stats publish mark, oracle (as index), last, base-unit open interest, and current funding in **percent** per settlement interval. The interval comes from each market's `prevFundingTime`/`nextFundingTime`. 24h volume, 24h price change and last settled funding are `unsupported`, because TxFlow has no bulk volume or change source and no public market funding history. Tickers have no bid/ask (`impactPxs` are impact prices, not top of book) and no volume or 24h change.
- REST trades are the latest 300, sorted oldest first, with no history paging. Neither source flags liquidations, so trades never carry `forced` and the `liquidations` channel is unsupported. **REST and WebSocket trade ids are different id spaces:** the same fill has a different `tid` in each, contrary to TxFlow's docs. Ferris keeps each source's native id; clients that merge the two must dedupe by content (time, price, size, side). Realtime trades publish live fills only, with no snapshot.
- REST books are capped at 20 levels; `limit` 0 or above 20 is rejected, never clamped. Realtime books use `l2BookDepth` (snapshot plus sequenced deltas, 200 levels; `levels` 1–200, default 200). A delta whose `prevSeq` doesn't continue from the last `seq` invalidates the feed and triggers unsubscribe and resubscribe for a fresh snapshot. The server also sends unsolicited snapshots, which replace the book. If no snapshot arrives within 10 seconds of a resubscribe, the socket reconnects.
- OHLCV supports `1m 3m 5m 15m 30m 1h 2h 4h 8h 12h 1d`, checked locally. REST pages are at most 2500 bars, because upstream returns an empty success above 3000. Realtime candles (`/api-ws candle`) publish the bars seen since subscription, replacing the current bar in place; use `fetchOHLCV` for history.
- One multiplexed socket per endpoint (`/ws`, `/api-ws`), capped at 2 per endpoint, because the per-IP budget is 10 and other processes on the host share it. Control frames go out at most every 200 ms, new subscriptions before unsubscribes of released streams (a full socket frees one slot first). A JSON ping every 10 s keeps quiet sockets alive past TxFlow's ~16 s idle close. Any upstream `error` frame, including `RISK_RATE_LIMITED`, rebuilds the session after backoff, because `/ws` has no acknowledgement to show which frame was dropped.
- Identical topics share a feed, and depth is only a downstream projection. When the last viewer leaves, the demand is released; idle connections close. A connection without any inbound frame for 30 seconds is replaced with `UPSTREAM_ERROR` (every JSON ping goes out with a WebSocket ping, whose answer counts); Phoenix's own sockets send a WebSocket ping every 15 seconds and follow the same rule. Reconnects back off from 250 ms to 15 seconds and resubscribe for fresh snapshots.
- Configure with `TXFLOW_API_URL`, `TXFLOW_WS_URL`, `TXFLOW_API_WS_URL`, and `TXFLOW_NETWORK`. The network is derived from known hosts. Startup fails if the URLs belong to different networks. Every cache and topic key includes the network and endpoints.

Protocol tests (`tests/txflow.rs`) replay mainnet captures from 2026-11-17 (`tests/fixtures/txflow/`) against local peers.

## CCXT realtime contract

`GET /v1/ws` uses the same owned catalog identity as REST. Carry product selectors from discovery; Binance defaults to USD-M and Bybit to linear. Acknowledgement and update topics contain the resolved stock symbol. `params.coin` selects metadata aliases except on Lighter, which uses `market_id`/`marketId`. Unknown options and ambiguous symbols fail rather than selecting a different market or returning empty success.

### Channels and book depth

Trades/books are enabled for all eight venues; candles for all except Lighter. Hyperliquid candles are newly enabled. Stock Binance/Bybit product profiles are selectable through `type`, `category`, `subType`, and `settle`; Bybit option candles are unsupported. The focused live checks covered BTC perpetuals, not every spot, option, expiry, settlement, or optional source. A later integrated pass exercised mixed trades/books/candles over `/v1/ws` for the five public venues (Lighter candles intentionally unsupported) and all three channels plus a finite two-burst-then-silence case against a local Extended fixture.

Book display depth uses `params.levels`, then `depth`, then `limit`. Zero is invalid; a request above the supported maximum gets every level up to it, and its acknowledgement and updates repeat the topic as it was sent. TxFlow and REST still reject one. Depth is a view of the owned stock book, not an upstream topic identity:

| Venue | Default / maximum displayed levels per side | Stock backing acquisition |
| --- | --- | --- |
| Binance | 20 / 1,000 contracts; 20 / 5,000 spot | Fixed 1,000-level contract or 5,000-level spot seed/diff profile; no shallow-view truncation of backing state |
| Bybit | 1,000 / 1,000; options 100 / 100 | Fixed stock 1,000-level tier, or 100 for options; the former 10,000-level live full-book path is removed |
| Aster | 20 / 1,000 | Kept by Ferris: a REST book of up to 1,000 levels a side, continued with the changes of `<id>@depth@100ms`, up to ten times a second |
| Hyperliquid | 20 / 20 | Hyperliquid's `l2` feed (a snapshot, then diffs), rebuilt by Ferris into full 20-level books for the stock parser; every `nSigFigs` and `mantissa` has a connection of its own, so groupings of one coin arrive side by side. A changed book arrives about every 0.55 seconds |
| Lighter (`lighterxyz`) | 20 / all retained source levels | Stock full book; nonce is `offset`, not the old native `nonce` |
| Extended | 20 / 1,000 | Stock standard book; indicative for RFQ markets, not their real-book liquidity; depth 1 is a view, not a different endpoint |
| Apex | 25 / 200 | Fixed `orderBook200` topic; all display depths share the same backing book |
| Bitfinex | 25 / 100 | Fixed 100-level `P0` price-aggregated book; stock checksum covers only top 25 |
| KuCoin | 25 / 100 | Fixed incremental topic per symbol; the REST snapshot is seeded on the first delta and replayed; stock owns sequence maintenance |

Binance linear books accept `rpi: true`; Binance trades accept `name: trade | aggTrade`. Candle timeframe precedence is `params.timeframe`, then `interval`, then `1m`; stock timeframe aliases are accepted. Binance contract candles accept `price: mark | index`; Extended accepts `candleType: trades | mark-prices | index-prices`, which takes precedence over `price: mark | index`. REST-only price sources and limits do not imply WS support. Candle volume remains `null` when absent, including Extended mark/index candles; updates replace the candle at the same timestamp.

### Delivery and lifecycle

- One coherent owner drives all result hashes at each actual stock URL. Viewers share maintained feeds; attaching a viewer never waits for metadata once it is loaded (expired metadata is refreshed in the background; only a symbol it does not list waits for that), nor for REST calls or statistics polls, and does not seed a book. A viewer that joins a live order book first receives the last book the feed published, provided the feed is not stalled, and then every later update. It is an ordinary `orderbook` frame: its `timestamp`, where the venue supplies one, is the book's own and tells its age. A silent upstream connection is noticed only after a while (see below), so a feed counts as stalled once it has been silent for twice its longest pause so far, but not before 1 second and always after 10. A book from before an `UPSTREAM_ERROR`, or with fewer levels than the viewer requested, is never replayed; that viewer waits for the next source update. Trades and candles are never replayed on join. The `liquidations` channel replays too, because its events are sparse: a joiner first receives the rows the shared topic still retains (see [Realtime Liquidations Stream](#realtime-liquidations-stream-websocket)).
- Trades use stock incremental cache cursors, not repeated rolling windows. This is not historical storage or a cross-reconnect exactly-once guarantee. Reconnect invalidates the prior ownership epoch; clients must treat `UPSTREAM_ERROR` as loss of trusted continuity until fresh data arrives.
- An upstream connection that goes silent without closing is replaced, with the same `UPSTREAM_ERROR` and fresh snapshots as a dropped one. Every stock CCXT connection sends a WebSocket ping every 15 seconds and is replaced when a whole period passes without any inbound frame, not even the pong: within 30 seconds, whatever it carries. A quiet market never triggers this, because the answer does not depend on trading.
- A connection that answers those pings can still have stopped delivering. On Hyperliquid, Bybit, Lighter, Apex, Nado and KuCoin Ferris also sends the venue's own ping every 15 seconds (KuCoin 5) and reconnects when a whole period passes without any message. Bitfinex sends heartbeats itself: 45 to 60 seconds without a message reconnect. Binance, Aster and Extended have no application ping in stock CCXT: there 75 seconds without any data replace a connection that carries an order book. A book that is really unchanged for that long costs a reconnect; each one that does not help doubles the wait, up to 10 minutes. Trades, candles and liquidations that stop on a Binance, Aster or Extended connection that still answers pings are not detected, because silence there is normal.
- `subscribed` precedes updates. Duplicate requests return `alreadySubscribed`; removing one viewer leaves the others running. Final removal releases the source at once, except for order books: a book whose last viewer leaves (a closed client counts) stays subscribed upstream for a grace period of 30 seconds, so a client that reconnects or switches back finds it live and gets the last book as described above. The grace period ends early when the feed stalls, because only a new subscription recovers it, and when the upstream connection ends: a book nobody watches is never resubscribed. Lingering gives way to demand: at most 32 books linger on one connection; when a connection budget, the feeds of one connection or Bitfinex's 30 channels are used up, a new subscription takes the place of the book that has lingered longest; and shutdown does not wait for it. Trades, candles, liquidations and statistics never linger. Unsubscribe policy is per channel: stock unwatch, native compatibility control, or reconnect-only. Stock CCXT keeps every message hash a connection has awaited and handles each frame more slowly for it, so a shared stream is also restarted, with the same `UPSTREAM_ERROR` and fresh snapshots as reconnect-only, once it retains at least 512 hashes of retired feeds and four times the hashes still in use. Extended uses stock per-channel URLs and closes their owner runtimes rather than inventing an unwatch method.
- Apex supports native unsubscribe, but pinned CCXT omits it. A small control adapter uses CCXT’s existing single-reader driver and stock market-data parsers: removing a feed normally leaves unrelated streams connected. Re-adding a retiring feed waits for its acknowledgment; books require a fresh snapshot. Rejected/unsent unsubscribe or a missing acknowledgment after 10 seconds triggers a shared reconnect and `UPSTREAM_ERROR` for remaining viewers. Pending retirements are bounded; removing all demand closes the connection immediately, or when its last lingering book is released. See [streaming control boundaries](docs/streaming-control-boundaries.md).
- Hyperliquid books come from its `l2` feed, because the default `l2Book` feed that stock subscribes to sends one book every 18 seconds, and its `fast` form only 5 levels. The same adapter applies the diffs. `timestamp` is the exchange time of the book's last change, so an unchanged book keeps its old one; Ferris repeats such a book every 15 seconds, after Hyperliquid answered a ping, so a viewer who joins a quiet market gets it within that time. Messages name only the coin, so Ferris adds `?figures=N` (and `&mantissa=M`) to the address of a grouped book, which Hyperliquid ignores. Re-adding a book waits for the acknowledgment of its unsubscribe and starts from a new snapshot. A message that cannot be decoded or does not fit the book (unknown position, crossed prices, older than the book) is never guessed at: it costs a shared reconnect with `UPSTREAM_ERROR` and fresh snapshots. Trades and candles stay under stock control.
- Aster books are kept by Ferris, because stock takes every change for a complete book. The REST book is read once Aster has accepted the subscription; changes it already contains are skipped, and each later one must name the update before it (`pu`). After a missing one viewers get nothing until a new REST book is in place, and `UPSTREAM_ERROR` when that takes 10 seconds. `nonce` is the update id. A side that REST cut off at 1,000 levels is known only up to its last price: levels beyond are left out, and a new REST book is read in the background, at most every 30 seconds (5 when half are gone), when fewer than a viewer wants are left. A side may therefore hold somewhat fewer than 1,000 levels for a while. The process reads at most 60 of these books a minute (1,200 of the 2,400 weight Aster allows per address); more wait their turn.
- Bitfinex uses native channel-ID unsubscribe in the same driver. Delayed subscription acknowledgments defer retirement; retired-ID data is suppressed and re-added books need a fresh snapshot. **Channel IDs can be reused** by Bitfinex: reuse reconnects the shared URL with `UPSTREAM_ERROR`, even after a successful unsubscribe. The connection limit is 30 distinct acquisitions, not 30 viewers; a subscription that takes the place of a retiring channel waits for its acknowledgment. See [Bitfinex control and limitations](docs/bitfinex.md).
- Book updates are complete top-N views unless a client asks for changes ([delta mode](#delta-mode)); upstream state is the same either way. Forwarders render borrowed slices of the shared owned book and share one serialization per distinct view; they do not copy or re-encode a full deep book for each viewer. A viewer never receives fewer levels than it requested while the source holds them; a published book may hold more. Timestamp/nonce meanings follow stock output and need not match REST; Binance event time is stock `E`, Hyperliquid's is the time of the last change, Bybit book nonce is stock `u`, and Extended WS uses event `ts`/`seq`.
- Each client has a 256-message outgoing queue and at most 200 realtime subscriptions (separate from 16 statistics subscriptions). A duplicate at capacity is still acknowledged; exceeding demand returns `SUBSCRIPTION_LIMIT`. A full outgoing queue closes the client; broadcast lag emits a `CLIENT_LAGGED` warning naming the `channel` and `topic` (see [control frames](#realtime-trades-stream-websocket)). Reconnect/resubscribe after closure.
- Order books do not use that queue. While a client is behind, a newer book replaces the one still waiting for the same topic, without a warning (a topic in [delta mode](#delta-mode) always keeps only its newest); everything else is delivered in order and ahead of waiting books. A client that keeps up receives every book. Ferris measures progress with WebSocket ping frames, sent only to clients that have received a book and answered automatically by browsers and standard libraries: a client is behind while more than 32 KB are unconfirmed and answers take 250 ms longer than its best round trip, and while a ping waits for twice that round trip (one to three seconds). A topic's `UPSTREAM_ERROR` or `unsubscribed` discards its waiting book, so no older book follows either.
- A client that has answered a ping and then answers none for 60 seconds is closed. A client that never answers is not paced: it receives every book (in [delta mode](#delta-mode) the newest), however late, and is closed when 256 are waiting. Answers count also while one of the client's own commands waits for an exchange.
- A dial that is not answered within 10 seconds fails and is retried with backoff. A subscribed order book that delivers nothing within 10 seconds (KuCoin, which sends no snapshot on subscribe, 75) on an otherwise working shared connection is subscribed again in place, without disturbing other feeds; Apex and Bitfinex reconnect instead. Every miss in a row doubles that feed's wait. Trades and candles have no such deadline: a market without prints looks the same.
- Reconnects back off from 0.5 to 15 seconds and start over after a connection that delivered data for 5 seconds or lived for 30. A new subscriber waits for the next attempt with everyone else; it does not trigger one.
- Live ownership is budgeted per venue: each venue may hold a fixed number of upstream connections (actual URLs), and the budgets sum to the global ceiling of 131, so a venue at its limit cannot refuse another venue's subscription. Binance (one connection per feed, stock URL slots) has 64 and Extended (one connection per market and channel) has 42, each worth trades, book and one candle interval of 21 and 14 markets; the shared-socket venues need one connection per product URL and have Bybit 6, Hyperliquid 5 (one for each grouping of its books; `HYPERLIQUID_CONNECTIONS` less 2 where that is fewer), Aster 3, KuCoin 3, and Apex, Bitfinex, Nado and Lighter 2 each. A subscription that needs a connection beyond its venue's budget fails with `SUBSCRIBE_FAILED` and `<venue>: live connection budget reached (<n> upstream connections in use); release a subscription and retry`; joining a feed that is already running never needs one. A shared URL carries at most 200 feeds (Bitfinex 30). `/v1/capabilities` reports each venue's numbers as `realtimeLimits`. Binance workers reserve 8 MiB stacks; other live workers 2 MiB. These are admission limits, not a 400-user or 20,000-topic capacity result. Stock rate limiting stays enabled per core; combined IP quotas across owners/replicas and long-duration stock pool memory are not load-qualified. No throughput/latency SLA is claimed.
- Integrated checks observed a warm Bybit BTC feed continuing to update while another topic was added, removed, and re-added, and an Extended source reconnect resuming all three channels. These are single-run observations, not a capacity or soak qualification.

### Accepted upstream book risks

Known stock order-book defects across exchanges are accepted temporary migration risks, not synchronization passes. In pinned `4.5.85`, Binance can accept a post-bridge delta with the wrong `pu` continuity link; prices/liquidity may therefore be wrong while updates appear live. Ferris excludes the timestamp-less seed publication and never limits backing state to a viewer's depth, but neither measure repairs stock continuity or proves deep-level retention. No native fallback or copied synchronizer is present. One patched dependency exists: `vendor/ccxt-common` is stock `ccxt-common` 4.5.93 with its WS state and client stores behind a mutex instead of owner threads (a per-access cross-thread round trip), and with a WebSocket client that closes a connection whose peer stops answering pings; it changes no parsing or book logic and must be re-derived or dropped on the next ccxt bump (see [vendor/README.md](vendor/README.md)). Extended HTTP access is verified with the User-Agent fix, and its stock WebSocket streams were verified live on 2026-12-09 (the earlier CCXT-004 403 no longer occurs).

Reproduction evidence, current mitigations, fixed Ferris regressions, and closure checks are tracked in [CCXT_KNOWN_ISSUES.md](CCXT_KNOWN_ISSUES.md). Consult that register before treating a new stock release or a successful live stream as resolution of a known issue.


## API

HTTP responses of 1 KB and more are gzipped for clients that send `Accept-Encoding: gzip` (browsers do), and then arrive chunked, without `Content-Length`. Other clients get plain JSON. `/v1/ws` frames are not compressed.

### Fetch Trades (Snapshot)

`POST /v1/fetchTrades`

Use for initial bootstrap or fallback reads. For live trade updates, use `GET /v1/ws`.

Request body:

```json
{
  "exchange": "hyperliquid",
  "symbol": "BTC/USDC:USDC",
  "since": 1771354910000,
  "limit": 10,
  "params": {
    "dex": ""
  }
}
```

Response body (CCXT-like `Trade[]`):

```json
[
  {
    "info": {
      "coin": "BTC",
      "side": "B",
      "px": "68008.0",
      "sz": "0.0231",
      "time": 1771354910961,
      "hash": "0x...",
      "tid": 909337828325218,
      "users": ["0x...", "0x..."]
    },
    "amount": 0.0231,
    "datetime": "2026-02-17T22:35:10.961Z",
    "id": "909337828325218",
    "order": null,
    "price": 68008.0,
    "timestamp": 1771354910961,
    "type": null,
    "side": "buy",
    "symbol": "BTC/USDC:USDC",
    "takerOrMaker": null,
    "cost": 1570.9848,
    "fee": null
  }
]
```

#### Forced prints (`forced`)

A trade the venue itself identifies as forced carries `"forced": "liquidation"` or `"forced": "deleverage"` (auto-deleveraging, where the venue distinguishes it). The key is **omitted** on ordinary prints, in REST and realtime output alike. `type` is unchanged: it stays the stock order type (`null` on most venues, Lighter's native trade type, `"market"` on Phoenix) and is never a liquidation marker.

```json
{"info":{"i":2130785936508719000,"m":"BTC-USD","S":"SELL","tT":"LIQUIDATION","T":1796853930009,"p":"49961","q":"0.00165"},"amount":0.00165,"datetime":"2026-12-09T22:05:30.009Z","id":"2130785936508719000","order":null,"price":49961.0,"timestamp":1796853930009,"type":null,"side":"sell","symbol":"BTC/USDC:USDC","takerOrMaker":null,"cost":82.43565,"fee":null,"forced":"liquidation"}
```

| Venue | Source of the marker | REST | Realtime |
| --- | --- | --- | --- |
| `extended` | native `info.tT`: `LIQUIDATION`, `DELEVERAGE` | yes | yes |
| `lighterxyz` | native `info.type`: `liquidation`, `deleverage` (both observed lower-case on mainnet prints: REST, websocket snapshot and live updates). Stock sets the unified `type` from it on REST only; websocket trades have `type: null` | yes | yes |
| `phoenix` | REST fill `info.instructionType: "LiquidateViaMarketOrder"`; the websocket `trades` stream carries no instruction type | yes | no |
| every other venue | public prints carry no liquidation flag | never | never |

A forced print can carry no price: Lighter reports a deleverage at `0.00` and gives only its size and notional. Such a print is returned with `"price": null` (REST and realtime); `amount`, `cost` (the venue's `usd_amount`) and `info` are unchanged, and the rest of the window is returned normally. Only marked prints are treated this way. An unmarked print is passed through as stock parsed it: a venue zero stays `0` (see the Binance zero-price caveat under the hosted deployment notes) and a price stock cannot parse is `null`.

Lighter answers `{"code":200,"trades":null}` for a market with no print in its recent window; `fetchTrades` returns `[]` for it instead of `UPSTREAM_DATA_INVALID`. A body without the list is still an error.

**Extended publishes each liquidation fill twice.** The venue's own REST endpoint and its `publicTrades` stream list a `tT: "LIQUIDATION"` row and, next to it, a `tT: "TRADE"` row with the same timestamp, price, quantity and side and a different id. Checked against the venue directly on 2026-12-10 (`GET /info/markets/WIF-USD/trades`, fills of 2026-12-04 23:09:29 and 23:09:38 UTC: ids `…423248` `TRADE` / `…423254` `LIQUIDATION` and `…037070` / `…037076`; a raw stream frame for BTC-USD carried the same pair). Ferris passes both rows through unchanged: `trades` and `fetchTrades` contain the marked print and its unmarked twin, the `liquidations` channel only the marked one. Ferris does not pair or drop them, since nothing in the unmarked row says it is a duplicate; a client summing Extended trade volume or counting prints should expect a liquidation fill to appear twice.

Nothing is inferred: Hyperliquid and TxFlow counterparty addresses, order types and sizes are not used to classify a print. Binance and Bybit publish liquidations on separate streams; use the `liquidations` channel for them.

### Fetch OHLCV (Snapshot)

`POST /v1/fetchOHLCV`

Snapshot endpoint for candles.

Request body:

```json
{
  "exchange": "hyperliquid",
  "symbol": "BTC/USDC:USDC",
  "timeframe": "1m",
  "since": 1771357000000,
  "limit": 3,
  "params": {}
}
```

Response body (CCXT-like `OHLCV[]`):

```json
[
  [1771357020000, 67826.0, 67842.0, 67818.0, 67818.0, 15.6008],
  [1771357080000, 67819.0, 67835.0, 67776.0, 67795.0, 11.88073],
  [1771357140000, 67799.0, 67875.0, 67799.0, 67858.0, 3.07521]
]
```

The sixth cell may be `null` when the selected source has no volume. Price cells and the millisecond timestamp remain required.

### Realtime Trades Stream (WebSocket)

`GET /v1/ws`

The websocket endpoint supports `trades`, `orderbook`, `ohlcv`, `liquidations`, and `marketstats`. The first three use shared stock CCXT Pro acquisition; see the [realtime contract](#ccxt-realtime-contract). Statistics use shared stock REST calls plus Lighter Pro `watchTickers`. All statistics use the snapshot/delta contract below.

Subscribe command:

```json
{
  "op": "subscribe",
  "channel": "trades",
  "exchange": "bybit",
  "symbol": "BTC/USDT:USDT",
  "params": {
    "category": "linear"
  }
}
```

Unsubscribe command:

```json
{
  "op": "unsubscribe",
  "channel": "trades",
  "exchange": "bybit",
  "symbol": "BTC/USDT:USDT",
  "params": {
    "category": "linear"
  }
}
```

Control frames. `subscribed`, `alreadySubscribed`, `unsubscribed` and `error` name the channel they answer, because two channels can share a topic (a market's `trades` and `liquidations`). `channel` is the canonical name: `trades`, `orderbook`, `ohlcv`, `liquidations` or `marketstats`, whatever alias the command used.

```jsonl
{"type":"subscribed","op":"subscribe","channel":"trades","topic":{"exchange":"bybit","symbol":"BTC/USDT:USDT","params":{"category":"linear"}}}
{"type":"unsubscribed","op":"unsubscribe","channel":"trades","topic":{"exchange":"bybit","symbol":"BTC/USDT:USDT","params":{"category":"linear"}}}
{"type":"error","code":"INVALID_TOPIC","message":"unsupported feature: hyperliquid: ...","channel":"liquidations","topic":{"exchange":"hyperliquid","symbol":"BTC/USDC:USDC","params":{}}}
```

An `error` carries `channel` and `topic` whenever the command named a channel Ferris knows. `UPSTREAM_ERROR` carries the canonical topic of the running subscription, the one in its `subscribed` frame. An error that refuses a command carries the topic as requested, not a canonical symbol: exchange lower-cased (default `hyperliquid`), symbol trimmed (`*` for an all-market `liquidations` topic) and `params` `{}` when omitted; a `marketstats` error carries `exchange`, `marketIds`, `fields` and `params`, canonicalized when the topic itself was valid. A command the parser refuses (`INVALID_COMMAND`) echoes those members exactly as sent, `null` where omitted. Both members are omitted when no channel can be attributed: unparseable JSON, an unknown `op` or an unknown `channel`. Every member these frames already had (`type`, `op`, `code`, `message`, `topic`) is unchanged.

A `warning` frame reports a gap on one subscription and carries the same `channel` and canonical `topic`:

```json
{"type":"warning","code":"CLIENT_LAGGED","message":"client lagged behind realtime stream","channel":"trades","topic":{"exchange":"bybit","symbol":"BTC/USDT:USDT","params":{"category":"linear"}},"droppedMessages":12}
```

`droppedMessages` counts the updates this client's forwarder skipped because it fell behind the shared feed. On `liquidations` the same frame is also sent when the source outran Ferris: stock keeps at most 1,000 unread liquidation rows per connection, and rows it evicts before they are read are reported with `message` `liquidation rows were dropped before delivery: the source outran its bounded cache` and `droppedMessages` counting rows. The surviving rows follow in order and the connection stays up; on Bybit, whose liquidation topics share one cache per connection, every liquidation topic of that connection receives the warning. Either way the stream continues: treat the frame as a gap, not as a disconnect.

Server trade update:

```json
{
  "type": "trades",
  "topic": {
    "exchange": "bybit",
    "symbol": "BTC/USDT:USDT",
    "params": {
      "category": "linear"
    }
  },
  "data": [
    {
      "info": {
        "T": 1700000000000,
        "S": "Buy",
        "p": "100.5",
        "v": "0.25",
        "i": "abc-123"
      },
      "amount": 0.25,
      "datetime": "2023-11-14T22:13:20.000Z",
      "id": "abc-123",
      "order": null,
      "price": 100.5,
      "timestamp": 1700000000000,
      "type": null,
      "side": "buy",
      "symbol": "BTC/USDT:USDT",
      "takerOrMaker": null,
      "cost": 25.125,
      "fee": null
    }
  ]
}
```

Recommended client flow for trades:

1. Call `POST /v1/fetchTrades` for initial data.
2. Open `GET /v1/ws` and subscribe to the same topic.
3. Render live updates from `type="trades"` push messages.
4. Use snapshot endpoints only for bootstrap/fallback, not high-frequency polling.

### Realtime Liquidations Stream (WebSocket)

One place to read forced executions, whatever the venue's own mechanism. A row exists only where the venue publishes a liquidation event or flags the print itself; nothing is inferred.

Subscribe. `symbol` is omitted on a venue whose source is one stream for every market (Binance) and required everywhere else:

```jsonl
{"op":"subscribe","channel":"liquidations","exchange":"binance"}
{"op":"subscribe","channel":"liquidations","exchange":"bybit","symbol":"BTC/USDT:USDT","params":{"category":"linear"}}
{"op":"subscribe","channel":"liquidations","exchange":"extended","symbol":"[\"extended\",\"perp\",null,null,\"BTC-USD\"]"}
```

The acknowledgement carries the canonical topic; an all-market topic has `"symbol":"*"`. Unsubscribe with the same frame and `op: "unsubscribe"`. Duplicates return `alreadySubscribed`; an unsupported venue or product returns an `error` frame with code `INVALID_TOPIC` and the reason, before any upstream work.

Delivery:

1. `subscribed`.
2. Exactly one `{"type":"liquidations","mode":"snapshot",...}` frame with the rows the shared topic still retains (at most 100, oldest first, possibly `[]`), so a viewer that joins between liquidations is not empty.
3. `{"type":"liquidations","mode":"update",...}` frames with new rows only.

**This channel has no history.** What Binance and Bybit published is at [`GET /v1/liquidations`](#get-v1liquidations), on a server with a recorder. The retained rows live only in the shared topic: they start when its first viewer subscribes and are discarded when its last viewer leaves. A print the venue replays after a reconnect is recognised by its native id and not sent twice; venues without ids (Binance, Bybit) do not replay. `UPSTREAM_ERROR` means rows may have been missed while the source was down; a `CLIENT_LAGGED` warning on this channel means `droppedMessages` updates or rows were missed while it stayed up (see the control frames above).

```json
{
  "type": "liquidations",
  "topic": {"exchange": "bybit", "symbol": "HYPE/USDT:USDT", "params": {}},
  "mode": "update",
  "data": [
    {
      "exchange": "bybit",
      "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"HYPEUSDT\"]",
      "exchangeMarketId": "HYPEUSDT",
      "symbol": "HYPE/USDT",
      "kind": "liquidation",
      "side": "buy",
      "positionSide": "short",
      "price": 64.488,
      "priceType": "bankruptcy",
      "amount": 1.0,
      "amountUnit": "base",
      "amountCurrency": "HYPE",
      "notional": 64.488,
      "notionalCurrency": "USDT",
      "timestamp": 1796856313889,
      "datetime": "2026-12-09T22:45:13.889Z",
      "id": null,
      "info": {"T": 1796856313889, "s": "HYPEUSDT", "S": "Sell", "v": "1.00", "p": "64.488"}
    }
  ]
}
```

| Member | Meaning |
| --- | --- |
| `marketId`, `symbol` | Catalog identity and display symbol, as in `fetchMarkets` and statistics rows. Both are `null` when the venue reports a market the loaded catalog does not contain yet; `exchangeMarketId` is always the venue's own id |
| `kind` | `liquidation`, or `deleverage` where the venue distinguishes auto-deleveraging |
| `side` | Side of the forced order: `buy` or `sell` |
| `positionSide` | The position it closed: a forced `sell` closes a `long`, a forced `buy` a `short`. `null` for `deleverage`, which reduces both counterparties |
| `price`, `priceType` | `fill` (price of the flagged print), `averageFill` (average fill price of the liquidation order) or `bankruptcy` (bankruptcy price of the position, **not** an execution price). `price` is `null` when the venue publishes none: Lighter deleverage prints report `0.00`, and no price is derived from the notional |
| `amount`, `amountUnit`, `amountCurrency` | Native quantity with its unit, qualified exactly like order-book amounts: `base` with the base currency, `contracts` where the venue counts contracts (no currency), `unknown` when the market is not in the catalog. Contracts are never relabelled base coins |
| `notional`, `notionalCurrency` | Quote notional. Venue-supplied where the venue publishes one (Lighter `usd_amount`); otherwise `amount` at `price` only for a base quantity or a verified contract multiplier; `null` otherwise (unknown markets) |
| `timestamp`, `datetime` | Exchange time of the event |
| `id` | Native print id where the venue has one |
| `info` | The venue's raw row |

Per venue:

| Venue | Topic | Upstream source (stock CCXT Pro) | Row semantics and limits |
| --- | --- | --- | --- |
| `binance` | all markets, `symbol` omitted; USD-M only | `watchLiquidationsForSymbols` → `!forceOrder@arr`, **one** subscription on its own stream slot | `price` = `ap` (average fill), `amount` = `z` (filled quantity; stock's `l` is only the last fill), `side` = order side `S`. Binance publishes at most the latest liquidation order per symbol per second, so rows and totals **undercount**. A `symbol` is rejected rather than widened; filter by `marketId` client-side. COIN-M (`category: inverse`) is rejected: its host answered the all-market stream with USDⓈ-M symbols when qualified |
| `bybit` | per market, linear and inverse perpetuals/futures | `watchLiquidations` → `allLiquidation.{symbol}` on the category's shared public connection; retired with stock `unWatchTopics` without restarting other feeds | `price` = `p` (**bankruptcy** price), `amount` = `v` (executed size), `S` is the *position* side so `side` is its opposite. 500 ms batches; every row of a batch is delivered. Inverse `amountUnit` is `contracts`, of one US dollar each |
| `extended` | per market | the market's shared `publicTrades` stream; no second upstream stream | prints flagged `tT: LIQUIDATION` / `DELEVERAGE`; `price`/`amount` of the print, taker `side` |
| `lighterxyz` | per perpetual market | the market's shared `trade/{market}` stream; no second upstream subscription | prints with native `type: liquidation` / `deleverage`; `notional` is the venue's `usd_amount`; a deleverage row has `price: null` |
| `hyperliquid`, `aster`, `apex`, `bitfinex`, `kucoin`, `nado`, `txflow`, `phoenix`, `variational` | — | none | unsupported with a reason in `/v1/capabilities`. Hyperliquid publishes no public liquidation stream and does not flag prints |

Bybit is per market by design. The venue has no all-market stream; `allLiquidation` exists only per symbol, and about 916 linear perpetuals do not fit one connection (the public connection accepts roughly 21,000 characters of subscription arguments; 916 topics of ~26 characters are ~24,000) or Ferris's own bound of 200 feeds per shared URL. A fixed "top N" set would silently omit markets, so the client names the markets it shows, each socket within its 200-subscription limit, and identical topics share one upstream subscription.

On Extended and Lighter a `liquidations` viewer and a `trades` viewer of the same market share one feed: either may open it, and the stream closes when the last of them leaves.

### Realtime Order Book Stream (WebSocket)

Subscribe command:

```json
{
  "op": "subscribe",
  "channel": "orderbook",
  "exchange": "binance",
  "symbol": "BTC/USDT:USDT",
  "params": {
    "levels": 20
  }
}
```
Bybit live books support stock tiers up to 1,000 levels (options 100), not the former 10,000-level full-book stream. See the [depth table](#channels-and-book-depth); REST and WS limits differ.


Server order book update:

```json
{
  "type": "orderbook",
  "topic": {
    "exchange": "binance",
    "symbol": "BTC/USDT:USDT",
    "params": {
      "levels": 20
    }
  },
  "data": {
    "asks": [[100.2, 1.5], [100.3, 0.9]],
    "bids": [[100.1, 2.1], [100.0, 0.4]],
    "datetime": "2026-02-22T00:00:00.000Z",
    "timestamp": 1771718400000,
    "nonce": null,
    "symbol": "BTC/USDT:USDT"
  }
}
```

#### Delta mode

`"mode": "delta"` on the subscribe command, beside `channel` and not in `params`, asks for the whole book once and then only for what changed. `features.realtime.orderbook.updateModes` in `GET /v1/capabilities` is `["snapshot","delta"]` where it can be asked for; without the member, or with any other value, frames are exactly the whole books above. The mode is not part of the topic: acknowledgements and frames name the topic without it, `unsubscribe` does not need it, and asking for a topic already subscribed on the connection returns `alreadySubscribed` and keeps its mode.

```jsonl
{"type":"orderbook","topic":{"exchange":"binance","symbol":"BTC/USDT:USDT","params":{"levels":20}},"mode":"snapshot","revision":1,"data":{"asks":[[100.2,1.5],[100.3,0.9]],"bids":[[100.1,2.1]],"timestamp":1771718400000,"nonce":7,"...":"every member of a whole book"}}
{"type":"orderbook","topic":{"exchange":"binance","symbol":"BTC/USDT:USDT","params":{"levels":20}},"mode":"delta","previousRevision":1,"revision":2,"data":{"asks":[[100.2,0.0],[100.4,3.0]],"bids":[],"timestamp":1771718400100,"nonce":8}}
```

- A `snapshot` replaces the book. The first frame of every subscription is one; so is a frame whose book cannot be told by price (two rows at one price, as Lighter lists orders) or is shorter whole.
- A `delta` applies to the book of `previousRevision`. `asks` and `bids` hold the levels whose amount is another, from the best price outward; an amount of zero removes the level. A level that leaves the requested depth is removed like any other. Every other member is present only if it changed (`null` if it became null), and the amount and liquidity metadata come together.
- Revisions count one subscription's frames from 1, also across an `UPSTREAM_ERROR`: keep the book until the next frame, which is told against it. The connection is ordered, so a client that applies every frame never sees a gap; one that does unsubscribes and subscribes again.
- A frame is made when it is written, against the last one written. While a book waits for a slow client, a newer one takes its place: the client gets fewer books, not older ones. The same pings tell how far a client is as for whole books (see [the CCXT realtime contract](#ccxt-realtime-contract)). `trades` and `ohlcv` are not merged this way.

### Realtime OHLCV Stream (WebSocket)

Supported exchanges: `hyperliquid`, `binance`, `bybit`, `aster`, `extended`, `apex`, `bitfinex`, `kucoin`, `nado`. Lighter has no stock Pro candle watcher. Nado's candle adapter is loopback-tested but its production WebSocket handshake is blocked; see [Nado support](#nado-support).

Aster supports these futures intervals: `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `8h`, `12h`, `1d`, `3d`, `1w`, and `1M`.

Extended stock realtime supports `1m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`, `1d`, `1w`, and `1M`. `params.candleType` accepts `trades` (default), `mark-prices`, or `index-prices`; absent volume is `null`, not `0.0`.

Hyperliquid candles now use stock Pro through the same websocket fanout. Use `POST /v1/fetchOHLCV` for bootstrap history.

Subscribe command:

```json
{
  "op": "subscribe",
  "channel": "ohlcv",
  "exchange": "bybit",
  "symbol": "BTC/USDT:USDT",
  "params": {
    "category": "linear",
    "timeframe": "1m"
  }
}
```

Server OHLCV update:

```json
{
  "type": "ohlcv",
  "topic": {
    "exchange": "bybit",
    "symbol": "BTC/USDT:USDT",
    "params": {
      "category": "linear",
      "timeframe": "1m"
    }
  },
  "data": [[1771718400000, 100.0, 101.0, 99.8, 100.4, 23.5]]
}
```

### Fetch Order Book (Snapshot)

`POST /v1/fetchOrderBook`

Snapshot endpoint for order book reads.

Request body:

```json
{
  "exchange": "hyperliquid",
  "symbol": "BTC/USDC:USDC",
  "limit": 2,
  "params": {
    "nSigFigs": 5,
    "mantissa": 1
  }
}
```
Bybit spot requests above 200 levels and linear/inverse requests above 1,000, up to 10,000, use CCXT's shipped `GET /v5/market/full_orderbook` method and stock book parser. The endpoint has no upstream `limit`; Ferris truncates to display depth. Options remain capped at 25. `params.rpi: true` selects the stock RPI endpoint for contracts up to 1,000 levels.


Response body (CCXT-like `OrderBook`):

```json
{
  "asks": [[67858.0, 9.14079], [67859.0, 0.15966]],
  "bids": [[67857.0, 0.44056], [67856.0, 0.19065]],
  "datetime": "2026-02-17T19:39:46.271Z",
  "timestamp": 1771357186271,
  "nonce": null,
  "symbol": "BTC/USDC:USDC"
}
```

### Fetch Impact

`POST /v1/fetchImpact`

What market orders of $1,000, $5,000, $10,000, $25,000, $50,000 and $100,000 cost against the mid price. `markets` has 1 to 50 entries with `exchange`, `symbol` and `params` as in `/v1/fetchOrderBook`; unknown fields are refused with `400`, an unknown exchange with `422 INVALID_EXCHANGE`.

```bash
curl -X POST http://127.0.0.1:8787/v1/fetchImpact -H 'content-type: application/json' \
  -d '{"markets":[{"exchange":"hyperliquid","symbol":"BTC/USDC:USDC"},{"exchange":"kucoin","symbol":"XBTUSDTM"}]}'
```

```json
{
  "sizesUsd": [1000, 5000, 10000, 25000, 50000, 100000],
  "markets": [
    {
      "exchange": "hyperliquid", "symbol": "BTC/USDC:USDC", "mid": 87500.5,
      "buyBps": [0.0571, 0.0571, 0.0571, 0.1, 0.2, 0.4], "sellBps": [0.0571, 0.0571, 0.0571, 0.1, 0.3, null],
      "source": "Hyperliquid", "sourceUrl": "https://api.hyperliquid.xyz/info",
      "fetchedAt": 1798344600000, "stale": false, "error": null
    }
  ]
}
```

- An order of `usd` dollars is `usd / mid` coins on both sides. `buyBps` and `sellBps` are how far its average price lies from mid, in basis points, before fees and never negative. `null` in a list means that the size does not fit in the levels Ferris can see.
- Answers keep the order of the request, and one failing market does not fail the others: its `mid` and both lists are `null`, and `error` says why. That is also the answer for a book without bids or asks, a crossed one, and a market that is not quoted in a dollar asset.
- Amounts are turned into coins first: KuCoin and Binance COIN-M count contracts, and a Bybit inverse contract is one dollar.
- Levels read per side: Bybit (options 25) and Extended 1,000, Binance and Aster 500, Bitfinex 250, Apex 200, KuCoin, Lighter and Nado 100, TxFlow 20, Phoenix all. `params` that say how a book is shown (`levels`, `depth`, `limit`, `nSigFigs`, `mantissa`, `amountUnit`) are ignored.
- Hyperliquid shows 20 levels. If the largest size does not fit, Ferris reads the book again with `nSigFigs` 4, then 3, and goes on in it where the finer one ends. Those wider levels are named by their worse end, so what reaches into them is an upper limit. If a wider book cannot be read, the finer one's answer stays, with `null` for what does not fit in it.
- Variational has no book. Its quotes for $1k, $100k and, on a few markets, $1M are used, each for orders up to that size; mid is that of its tightest quote.
- Each market is kept for 2 minutes. If it cannot be read again, the old answer is given with `stale: true` until it is 10 minutes old. At most three markets of one exchange are read at a time, and a market that takes longer than 25 seconds is answered with an `error`.

### Fetch Markets

`POST /v1/fetchMarkets`

Snapshot endpoint for exchange symbols/market metadata, acquired from stock CCXT. Display symbols use `BASE/QUOTE` without a settlement suffix; base/quote naming follows CCXT, except Extended preserves its native collateral display name. Symbols are not unique market identities and must not be normalized into IDs.

Every row, here and in market statistics, carries `assetClass`: `crypto`, `stock`, `index`, `commodity`, `fx`, `preIpo`, `rates`, or `null` where the venue does not say. ETFs and tokenized shares are `stock`. The venue's own filing goes first: Binance `underlyingType` (not on spot, and on options only for commodities), Bybit `symbolType` (not on options), KuCoin `assetClass` (contracts only), Extended `category` and `subCategory`, Aster `underlyingSubType`, TxFlow `marketTags`. Hyperliquid's own perpetuals are `crypto`, and its builder markets are filed by `perpCategories`. Where a venue is silent, a market of a coin listed in `src/data/coins.json` is `crypto`, and a perpetual or future of something in `src/data/assets.json` has the class other venues agree on. Everything else stays `null`, and so do nine tickers that are both a coin and a stock (`BB`, `C`, `CAT`, `CVX`, `FORM`, `ON`, `PURR`, `QNT`, `STX`).

Every row also carries `expiry`, the time a dated future or an option settles, in milliseconds since 1970 UTC. It is `null` for what does not expire: spot markets and perpetuals. A perpetual with a delisting date stays a perpetual without an expiry, also on Binance, where stock CCXT turns such a `TRADIFI_PERPETUAL` into a dated future.

Every row, here and not in market statistics, carries `fees`: `{"takerBps": 5.5, "makerBps": 2.0}`, the rates of the basic tier in basis points of the trade's value. `null` is unknown and `0` is free; below 0 the exchange pays. Discounts for volume, tokens and referrals are left out. They are the exchanges' own, read on 2026-12-27 (taker / maker):

| Exchange | Perpetuals and futures | Spot |
| --- | --- | --- |
| Binance | 5 / 2, COIN-M too; stocks, commodities and currencies, and perpetuals in USDC, USD1 and U 4 / 0 | 10 / 10; in USDC 9.5 / 10; USDC, FDUSD and U in USDT and U in USDC 0 / 0; other markets of USD1 or in U, USD1 or FDUSD `null`, because many have a promotion of their own |
| Bybit | 5.5 / 2; stocks, ETFs, commodities and currencies 2.75 / 0; `symbolType` `innovation` 11 / 4; other markets before listing 10 / 4; options `null` | 10 / 10; in government currencies 20 / 15; `adventure` and `xstocks` 20 / 20 |
| Extended | 3.5 / 0; `category` `RWA` 1.5 / 0; the maker rate is the taker's on RFQ markets, where market makers fill every order | 5.5 / 0 |
| KuCoin | from its API, 6 / 2 | 10 / 10 times `feeCategory` (1 to 3) |
| Hyperliquid | 4.5 / 1.5; builder perpetuals times the deployer's scale and growth mode, without the discount for aligned quote assets | 7 / 4; between two quote assets 1.4 / 0.8 |
| Aster | 4 / 0; its group B 10 / 0; stocks, commodities and ETFs 1.25 / 0 | 4 / 0.5 |
| Bitfinex, Lighter | 0 / 0 | 0 / 0 |
| Nado | from its API, 3.5 / 1; currencies 0.7 / 0.2 | from its API, 3.5 / 1 |
| Phoenix | from its API, 3.5 / 0.5; currencies 0.35 / 0.05 | |
| Apex; TxFlow | 5 / 2; 4.5 / 1.5 | |
| Variational | 0 / 0, because its cost is in its quotes | |

Every retained catalog row includes `marketId`, `exchangeMarketId`, `category`, `dex`, `contractType`, `settle`, and `settlementAssetId`. Opaque IDs preserve native market/product identity; do not derive them from display symbols. Hyperliquid primary perps have `dex: ""`, and spot IDs use metadata `@index`. Binance/Aster IDs preserve native symbols with null category/DEX, for example `["binance","perp",null,null,"BTCUSDT"]`; native `marginAsset` supplies contract settlement. Bybit IDs carry product category and native contract settlement. Extended uses native `BTC-USD` and USD collateral identity; `info.isRfq`/`info.isOffHours` retain execution metadata when present. Lighter IDs use numeric native IDs as strings. Statistics still accept only their existing supported products/scopes; catalog identity alone is not a statistics capability.


Request body:

```json
{
  "exchange": "bybit",
  "params": {
    "category": "linear"
  },
  "includeInactive": false
}
```

Response body:

```json
{
  "exchange": "bybit",
  "markets": [
    {
      "exchange": "bybit",
      "symbol": "ADA/USDT",
      "base": "ADA",
      "quote": "USDT",
      "type": "perp",
      "assetClass": "crypto",
      "expiry": null,
      "active": true,
      "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"ADAUSDT\"]",
      "exchangeMarketId": "ADAUSDT",
      "category": "linear",
      "dex": null,
      "contractType": "LinearPerpetual",
      "settle": "USDT",
      "settlementAssetId": "USDT",
      "minOrderSize": 1,
      "tickSize": 0.0001,
      "contractSize": 1,
      "info": {
        "category": "linear",
        "rawSymbol": "ADAUSDT",
        "exchangeSymbol": "ADAUSDT"
      }
    }
  ],
  "timestamp": 1760000000000
}
```

Bybit notes:

- If `params.category` is omitted, backend fetches and combines `linear`, `inverse`, and `spot` categories.
- `info.category` is always included for Bybit rows so frontend can disambiguate contract families while keeping canonical `symbol`.
- `category: "option"` lists every option of the coins CCXT knows (BTC, ETH, SOL, XRP, MNT, DOGE), following Bybit's page cursor. Options that do not trade yet appear only with `includeInactive: true`.
- All retained rows carry identities; only supported perpetual products participate in Bybit statistics. Specify the same category when selecting those IDs; unlike the combined catalog default, statistics default to `linear`.

Error shape for this endpoint:

```json
{
  "error": {
    "code": "INVALID_EXCHANGE",
    "message": "Exchange 'foo' is not supported"
  }
}
```

### Hyperliquid Market Statistics

`fetchMarkets`, `fetchMarketStats`, and `/v1/ws` `marketstats` use the same DEX selection semantics: omit `params.dex` for primary plus discovered HIP3 markets, use `{"dex":""}` for primary only, or `{"dex":"xyz"}` for that deployed DEX only. Default all-market statistics enumerate active perpetuals; `{"type":"spot"}` selects spot statistics. Statistics responses, subscription acknowledgments, and deltas preserve the requested normalized DEX constraint; a mixed scope does not contain a `dex` constraint.

```json
{"exchange":"hyperliquid","params":{},"fields":["funding","markPrice","indexPrice","volume24h","openInterest"]}
```

Values of perpetuals come from one socket of Ferris's own on `allDexsAssetCtxs` (`source` `hyperliquid:ws/allDexsAssetCtxs`), which brings every DEX at once, every 30 seconds, for no request weight. It is open while somebody watches perpetuals' statistics, and always when `RECORDER_PATH` or `CENSUS_STATE_PATH` is set. A lost connection is replaced; only without values for 75 seconds are the fields `stale` and does `sourceFailures` name the socket. A new listing has its values up to 30 seconds after it appears. Open interest is one side: Hyperliquid's own figure counts both and is halved. Spot values come from `spotMetaAndAssetCtxs` (`hyperliquid:info/spotMetaAndAssetCtxs`), asked every 30 seconds while spot markets are watched.

DEX filters are projections of the one source, not separate upstream polls. Coverage counts describe the filtered view. Selected `marketIds` must agree with any explicit DEX constraint. Each row's top-level `dex` identifies its deployed DEX (`""` for primary, `null` for spot); no separate deployer field is supplied. Preserve the full opaque `marketId`, which already includes DEX identity, when joining catalog rows or applying stream deltas/tombstones. HIP3 discovery is complete for every deployer returned by the upstream `perpDexs` response; deployers absent from that response remain outside the loaded catalog.

### Binance Market Statistics

Default statistics enumerate active USDⓈ-M perpetuals. Explicit `category: "inverse"`, `"spot"`, or `"option"` selects another stock catalog; `type: "future"` selects expiry futures within the linear/inverse category. Obtain opaque IDs from `fetchMarkets` with the matching product selectors. Selected known inactive contracts remain selectable with implemented fields `unavailable` / `inactive-market`.

```json
{"exchange":"binance","fields":["funding","lastPrice","volume24h","openInterest"],"params":{}}
```

**Open interest of perpetuals and futures is read one market at a time**, because Binance has no call for all of them. A sweep does it in the background with plain HTTP calls (`/fapi/v1/openInterest`, `/dapi/v1/openInterest`), never because of a single request, and only while somebody watches open interest: a WS subscription keeps it running, an HTTP request for 6 minutes. It asks at most 240 times a minute, the markets with the largest 24h volume first, so the first round of USDⓈ-M takes about 3.5 minutes. After that the 80 largest are read every minute and the others, like all of COIN-M, every 5 minutes. Until its first reading a market is `unavailable` / `not-read-yet`, never 0. Each value has the receipt time of its own request and is stale after 11 minutes (`fieldStaleAfterMs`), not 90 seconds. On a 429 or 418 the sweep stops for as long as `Retry-After` says (60 seconds without one), and `sourceFailures` says so. New values reach viewers with the 30-second poll. COIN-M counts contracts: times the contract size they are the value in USD.

**Open interest of options requires selected `marketIds`** (up to 100 inputs). An all-market request for options containing `openInterest` returns HTTP 400 / `VALIDATION_ERROR`; a WS command returns the corresponding error frame. Overlapping HTTP/WS selections share one per-market stock `fetchOpenInterest` observation and polling deadline. Inactive selections do not issue an OI call.

Stock `fetchTickers`, `fetchFundingRates`, and `fetchFundingIntervals` supply last/volume and perpetual funding/mark/index. Options use `fetchMarkPrices` for mark and stock implicit `eapiPublicGetIndex`, shared once per catalog underlying, for index. Ticker `exercisePrice` becomes a settlement estimate near expiry and is not used as index. Funding retains its raw decimal string, `currentUnclassified` kind, `decimalFraction` unit, and positive native `nextFundingTime`. The interval of a USD-M market comes from the funding-interval endpoint, which lists every perpetual; one it leaves out keeps null intervals/equivalents. COIN-M lists only contracts whose interval was changed, so a perpetual missing there settles every eight hours. If the list cannot be read, intervals and equivalents are null. Last-settled funding and funding history are unsupported.

Bulk acquisition polls every 30 seconds; each observation expires after 90 seconds. Catalog metadata is shared with the other CCXT endpoints. `BINANCE_BASE_URL` defaults to `https://fapi.binance.com`; a custom gateway must serve every requested product's stock path. See the [numeric unit table](#numeric-statistics-units) before interpreting derivative amounts.

### Bybit Market Statistics

Omitted/null/empty params canonicalize to `{"category":"linear"}`. Use `category: "inverse"`, `"spot"`, or `"option"` for those products, and `type: "future"` for expiry-only linear/inverse enumeration. IDs must match the category: for example `["bybit","perp","linear",null,"BTCUSDT"]` encoded as a JSON string. No display-symbol or `baseCoin` shortcut is accepted. Active enumeration excludes prelisting/inactive instruments; known inactive selections report `inactive-market`.

```json
{"exchange":"bybit","fields":["funding","markPrice","indexPrice","lastPrice","volume24h","openInterest"],"params":{"category":"linear"}}
```

Stock bulk `fetchTickers` supplies observations; stock `parseOpenInterest` preserves product-specific OI meanings. For perpetuals and futures it is given the ticker's `singleOpenInterest`: Bybit's `openInterest` counts both sides. A ticker without the single count has no open interest. Option tickers have only `openInterest`, which counts one side. Option tickers are collected by catalog base-coin groups rather than per viewer. Catalog loads/pagination remain stock-owned. HTTP and Ferris WS share acquisition per category.

Funding preserves native `fundingRate` as an exact `decimalFraction` `estimate`. Valid ticker `fundingIntervalHour` wins over instrument `fundingInterval` minutes; absence allows metadata fallback, explicit invalidity leaves intervals/equivalents null, and a valid conflict records `funding-interval-mismatch`. No universal eight-hour interval is assumed. Native `nextFundingTime` drives `funding-payment-passed` expiry without relabeling the estimate settled or expiring sibling prices. Last-settled funding and history are unsupported.

Mark/index/last prices use catalog base/quote assets, independently of settlement. The batch's top-level server time is not retained in stock ticker rows, so `exchangeTimestamp` is null rather than a fabricated per-field timestamp. Shared polling is 30 seconds with 90-second receipt freshness. `BYBIT_BASE_URL` defaults to `https://api.bybit.com`.

### Lighter Market Statistics

Use public exchange ID `lighterxyz`; stock CCXT calls the provider `lighter`. Catalog-issued identities retain numeric native IDs, for example `["lighterxyz","perp",null,null,"1"]`. Default enumeration is perpetuals; `type: "spot"` selects spot. Display symbols are not identities.

Stock `fetchTickers` polls `orderBookDetails` for last price and rolling volume. Stock Pro `watchTickers` maintains `market_stats/all` for perpetual funding, last-settled funding, mark/index, open interest, last and volume. Its live subscription shares the per-URL owner with public feeds; REST calls and statistics polls stay on the venue's separate acquisition owner. Capabilities report `sharedPollingAndWebSocket`. No native Ferris socket/parser remains.

Funding uses exact percentage-valued strings with a one-hour basis: `rateUnit: percent`, `rateIntervalMs: 3600000`, `paymentIntervalMs: 3600000`. `current_funding_rate` is an estimate; `funding_rate` is distinct settled funding. A qualified `funding_timestamp` belongs only to settled `paymentTimestamp`, not to every field's exchange time. Thus `-0.0003` means `-0.0003%`, not `-0.03%`.

Lighter open interest is `market_stats.open_interest` in USDC, which counts one side. Lighter's own site and REST `open_interest_usd` show longs plus shorts, twice as much. `openInterestAmount` stays null: Ferris does not divide by mark or mix in REST `orderBookDetails.open_interest`, which is one side in base coins. For example, WS `118223213` yields `{"openInterestAmount":null,"openInterestValue":118223213}`.

REST polling cannot freshen silent live funding/mark/index/OI observations. Each field expires after 90 seconds from its own receipt. Missing OI keys leave its prior observation untouched; null clears it as missing, invalid/nonfinite/negative values clear it as invalid, and zero remains available. Spot OI is `notApplicable`.

### Extended Market Statistics

Statistics cover stock catalog perpetuals, including RFQ/off-hours metadata; off-hours alone is not inactivity. Spot remains excluded. Use null/empty params and exact catalog IDs such as `["extended","perp",null,null,"BTC-USD"]`.

```json
{"exchange":"extended","fields":["funding","markPrice","indexPrice","lastPrice","volume24h","openInterest"],"params":{}}
```

Stock `loadMarkets` supplies catalog identity and `fetchTickers` supplies bulk observations. These are separate stock acquisitions, not one native response cache. Display/price assets preserve native `assetName`/`collateralAssetName`; settlement preserves the collateral name and `l2Config.collateralId`, never a guessed token address. Stock trading symbols may still use `USDC` while the catalog display uses `USD`.

Funding is an exact hourly `decimalFraction` `estimate`. Payment/next-payment/exchange timestamps stay null: native `nextFundingRate` is a funding update, not a qualified payment time. An RFQ last price of zero is invalid, not permission to substitute mark or BBO. Numeric volume and OI report base/collateral units as documented below. Last-settled funding and history are unsupported.

Shared 30-second polling and 90-second freshness apply. While metadata cannot be refreshed, known membership is retained as incomplete and values from working sources stay current; failures retain observations stale, and explicitly invalid scalars clear only their field. The missing-User-Agent HTTP 403 is fixed and BTC statistics passed with complete coverage; the stock WebSocket 403 once tracked as CCXT-004 no longer occurs (realtime trades, books and candles verified live 2026-12-09). `EXTENDED_REST_BASE_URL` must end in `/api/v1`.

### Aster Market Statistics

Default enumeration is stock V3 perpetuals; `type: "spot"` selects the stock spot catalog. Known inactive contracts remain selectable with implemented fields `unavailable` / `inactive-market`. Exact native IDs, Unicode, punctuation, and quote/settlement variants remain distinct.

```json
{"exchange":"aster","fields":["funding","markPrice","indexPrice","lastPrice","volume24h","openInterest"],"params":{}}
```

Stock `fetchFundingRates` and `fetchFundingIntervals` supply decimal-fraction `estimate` funding and qualified per-market intervals (not a hardcoded eight hours). `nextFundingTime` drives payment-boundary stale expiry, never conversion to settled funding. Missing/failed rates retain their original interval basis and receipt; fresh metadata cannot rescale a missing old observation.

Stock `fetchTickers` adds last price and numeric rolling volume. Perpetual/spot views share bulk acquisition. Mark/index/last values retain native strings and catalog base/quote assets, separately from settlement. Open interest is read one market at a time (`/fapi/v1/openInterest`) by the same kind of sweep as [Binance's](#binance-market-statistics), all markets every 5 minutes, and is stale after 11 minutes. Last-settled funding and history are unsupported. Shared polling/freshness remains 30/90 seconds. `ASTER_BASE_URL` defaults to `https://fapi.asterdex.com`.

### Bitfinex support

`exchange: "bitfinex"` supports spot and linear perpetuals. Use native `tBTCUSD` / `tBTCF0:USTF0`, bare native `BTCUSD` / `BTCF0:USTF0`, unified `BTC/USD` / `BTC/USDT:USDT`, or the catalog's opaque `marketId`. Ambiguous spot/perpetual display aliases fail; carry `params.type: spot | swap` or `category: spot | linear` when necessary. The default catalog contains both products; default all-market statistics select perpetuals.

```json
{"exchange":"bitfinex","symbol":"tBTCF0:USTF0","timeframe":"1D","limit":200}
```

Use with `/v1/fetchOHLCV`. Trade candles only: `1m`, `5m`, `15m`, `30m`, `1h`, `3h`, `4h`, `6h`, `12h`, `1d`/`1D`, `1w`/`7D`, `2w`/`14D`, `1M`. No inverse, dated futures, options, funding-currency markets, or mark/index/premium candles. REST books use aggregated `P0`, maximum 250 levels; live books share 100 levels with a 25-level default display. Book time and nonce are absent, not fabricated from receipt time.

Statistics share bulk `fetchTickers` and `fetchOpenInterests`; funding/mark use the stock funding parser on the same status response. Spot exposes last/base volume; perpetuals additionally expose current-period funding, mark, and OI in base units (contract size one). Funding is an eight-hour decimal fraction (`currentUnclassified`), not next-period accrued funding or last-settled funding. Index price is unsupported because CCXT's field is actually a derivative-book midpoint. Quote volume and OI notional are null. Metadata uses significant-digit price precision (no fixed tick), stock contract size one, and native settlement identity (`USTF0`, unified `USDT`); active means present in current config, not independently verified trading status.

Native unsubscribe keeps unrelated feeds connected when safe. Reused channel IDs or failed/timed-out control cause a shared reconnect; clients must accept continuity errors and fresh snapshots. Stock top-25 checksum validation remains enabled, but no full-depth sequence guarantee is claimed. [Detailed support, upstream decisions, official references, and verification](docs/bitfinex.md).

### Nado support

Use `exchange: "nado"`. Catalog discovery includes spot and linear perpetuals; default all-market statistics select perpetuals, while `params.type: "spot"` selects spot. Resolve symbols with numeric native product IDs (strings, e.g. `"2"`), native ticker IDs (`BTC-PERP_USDT0`), unified symbols (`BTC/USDT0:USDT0`), or the catalog's opaque `marketId`. The quote and settlement token is **USDT0**, not USDT. Display-pair aliases that collide across spot/perpetuals require a product selector or native/unified ID.

```json
{"exchange":"nado","symbol":"BTC-PERP_USDT0","timeframe":"1m","limit":200}
```

Use with `/v1/fetchOHLCV`. REST trades and candles cap at 500 rows. Both apply `since` as a local filter, not an upstream start-time cursor. Candle `params.until` / `params.endTime` sets the upstream end time in milliseconds (stock converts to seconds), allowing backward historical windows. Trade time bounds only filter the recent window; trade-ID pagination is not exposed. REST books support top 1–100 per side (a conservative Ferris cap, not a claimed venue maximum), with millisecond timestamp and null nonce. Supported candle timeframes: `1m`, `5m`, `15m`, `1h`, `2h`, `4h`, `1d`, `1w`, `4w`. Mark/index candles are unsupported. Minimum order size stays null because stock exposes minimum cost instead of minimum amount.

```json
{"exchange":"nado","fields":["funding","markPrice","indexPrice","lastPrice","volume24h","openInterest"]}
```

Use with `/v1/fetchMarketStats`, or add `"op":"subscribe","channel":"marketstats"` for `/v1/ws`. Each shared poll makes **two bulk calls**, not per-market calls: stock `fetchTickers` supplies last/volume, and `fetchFundingRates` supplies the contracts rows, including mark/index and **bulk open interest** from retained `info`. No duplicate `fetchOpenInterests` request is needed. OI is half of native `open_interest` and of `open_interest_usd`, which count both sides; no price multiplication or USDT0 relabeling. The upstream default `edge=true` aggregates volume/OI across chains. Funding is a decimal-fraction **24-hour rate with hourly settlement**, `currentUnclassified`, with the next change timestamp normalized to milliseconds; it is not a settled rate. Last-settled funding is unsupported. Bulk rows have no exchange timestamp: freshness uses receipt time, with shared 30-second polling and 90-second expiry. Spot funding/mark/index/OI are not applicable.

**Realtime limitations:**

- Trade and OHLCV adapters, mixed-channel sharing, numeric-ID JSON heartbeats, reconnects, and downstream envelopes are implemented and tested against loopback using stock Pro. **Production connections currently receive HTTP 403**: Nado requires `Sec-WebSocket-Extensions: permessage-deflate`, which the pinned CCXT Rust WebSocket transport does not negotiate/decode. A header-only workaround would falsely advertise compression. `NADO_WS_URL` can point to a compatible endpoint; no transport fork or native fallback is included. Polling-backed `marketstats` is unaffected.
- **Live order books are explicitly unsupported**, rather than publishing potentially incorrect depth. Stock 4.5.85 fetches the REST snapshot before subscribing and has no snapshot-to-first-delta bridge. The official protocol requires subscribe → buffer → snapshot → replay; its later timestamp gap check cannot repair that initial race. REST books remain available.
- Removing a trade/candle feed rebuilds the shared upstream connection (remaining feeds are resubscribed). Stock unwatch leaves the `subscribe:<stream JSON>` key owned and mishandles settlement-colon candle cleanup, making in-place re-add unsafe. Clients must accept continuity errors/reconnects. WS trades have no native trade IDs.

Configuration: `NADO_GATEWAY_BASE_URL` (default `https://gateway.prod.nado.xyz`) and `NADO_ARCHIVE_BASE_URL` (default `https://archive.prod.nado.xyz`) are **unversioned** roots; Ferris configures both `/v1` and `/v2`. `NADO_WS_URL` defaults to `wss://gateway.prod.nado.xyz/v1/subscribe`.

Verification: `tests/nado.rs` and `tests/nado/` exercise stock catalog/aliases, REST request bounds, x18 and time conversions, bulk units/receipts/partial failures, public WS envelopes, connection sharing, reconnection and fresh re-add. The full offline suite passes. Public-network smoke tests passed catalog, REST trades/books/candles and bulk statistics (77 active perpetuals at verification); the opt-in public WS test reproduces the compression-related 403, not a successful live stream.

Official references: [contracts and funding units](https://docs.nado.xyz/developer-resources/api/v2/contracts), [funding methodology](https://docs.nado.xyz/core/funding-rates), [order-book synchronization](https://docs.nado.xyz/developer-resources/api/subscriptions/events#maintaining-a-local-orderbook), [streams](https://docs.nado.xyz/developer-resources/api/subscriptions/streams), [candlesticks](https://docs.nado.xyz/developer-resources/api/archive-indexer/candlesticks), [REST books](https://docs.nado.xyz/developer-resources/api/v2/orderbook).

### KuCoin support

`exchange: "kucoin"` supports spot and contracts (linear and inverse perpetuals, plus any dated futures the venue returns) through stock `KucoinCore`. Symbols resolve as native spot `BTC-USDT`, native perp `XBTUSDTM`, unified `BTC/USDT` / `BTC/USDT:USDT`, or the catalog's opaque `marketId`. Spot and perpetual display pairs both render `BTC/USDT`, so a bare display pair is ambiguous: use the native id or `params.type`/`category`. The default catalog contains every loaded product; default all-market statistics select perpetuals.

```json
{"exchange":"kucoin","symbol":"XBTUSDTM","timeframe":"1m","limit":200}
```

Use with `/v1/fetchOHLCV`. Timeframes: `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `8h`, `12h`, `1d`, `1w`, `1M`; contract validation rejects stock’s null/unsupported `3m`, `6h`, and `1M` entries after market resolution. Trade candles only. REST trades return the venue's recent window (maximum 100); `since`/`until` filter that window, not historical coverage. REST books accept native depth 20 or 100 (maximum 100) and project the requested top-N. REST candles cap at 1,500 spot / 200 contract. Public endpoints need no credentials.

Live trades, books, and candles use stock Pro. The public WebSocket URL is **not** a static value: every (re)connect mints a tokenized URL from `POST /api/v1/bullet-public` (spot) or the futures equivalent, and Ferris seeds that session URL into stock's `options.urls` so the watches and the driver share one connection. The configured `KUCOIN_WS_URL`/`KUCOIN_FUTURES_WS_URL` are stable owner identities, not the connected URL. Unsubscribe is stock-owned (`unsubscribe:{hash}`). `Controlled` also schedules stock’s required JSON heartbeat on the existing worker/client and reconnects when no frame at all follows a ping; no second reader or heartbeat socket is used.

The existing `Controlled` outer driver retains stock-owned parsing and synchronization. With CCXT 4.5.92 the incremental cache length is measured correctly, before appending the incoming delta, so Ferris sets `options.watchOrderBook.snapshotDelay = 0` to request the REST seed on the first delta (replacing the old 4.5.85 Dict-length workaround of 1). `KucoinControl` calls pinned KuCoin’s `get_cache_index` and replays each cached delta, in order, through its exposed `handle_book_delta(orderbook, delta)` method. Stock still owns transport, subscriptions, parsing, reset, cache clearing, resolution, and book maintenance.

```json
{"exchange":"kucoin","fields":["funding","markPrice","indexPrice","lastPrice","volume24h","openInterest"],"params":{}}
```

Use with `/v1/fetchMarketStats`. Each shared acquisition issues two ticker calls (spot `fetchTickers` + contract `fetchTickers`), one bulk `fetchFundingRates`, and one bulk `fetchOpenInterests`. Funding is the UTA `nextFundingRate` as a decimal-fraction `estimate` with the native `currentGranularity` interval and `fundingTime` as the next payment time. Open interest is the native `openInterest` lot count times the lot's multiplier: an amount in coins for linear contracts, a value in USD for inverse ones. Contract volume is stock's `volumeOf24h`/`turnoverOf24h`; spot volume is `vol`/`volValue`. Prices preserve stock’s unified timestamp when supplied (spot bulk carries the aggregate time); freshness uses receipt time. Last-settled funding and funding history are unsupported. Contract acquisition cannot separate linear/inverse/dated rows, so a linear/inverse statistics scope includes every contract product in the loaded catalog.

Config: `KUCOIN_REST_BASE_URL` (spot REST and UTA paths), `KUCOIN_FUTURES_REST_BASE_URL`, `KUCOIN_WS_URL`, `KUCOIN_FUTURES_WS_URL`. Verification: deterministic `tests/kucoin.rs` exercises the pinned stock methods over loopback HTTP/WS: catalog/aliases, REST trades/books/candles, scalar provenance, unsupported bounds, bulk call shapes, and live trades/candles/books over the negotiated URL with stock unsubscribe. Tests also cover native futures payloads on a separate negotiated endpoint, token renewal/cleanup, fresh reconnect books, JSON heartbeats, inverse/dated metadata, and cancellation during bullet negotiation. This is not a public-network or load qualification. See [KuCoin decisions and limitations](docs/kucoin.md).

### Apex Omni support

Apex (`exchange: "apex"`) supports the stock perpetual catalog, REST trades/books/candles, live trades/books/candles, and bulk statistics through the existing HTTP and WebSocket endpoints. Spot, tokenized-stock, prediction, and prelaunch product catalogs are not included.

```json
{"exchange":"apex","symbol":"BTCUSDT","timeframe":"1m","limit":200}
```

Use that request with `/v1/fetchOHLCV`. Symbols also resolve as `BTC`, `BTC-USDT`, `BTC/USDT`, or `BTC/USDT:USDT`. Native identity is `BTCUSDT` (`id2`), with opaque market ID `["apex","perp",null,null,"BTCUSDT"]`; `info.exchangeSymbol` retains config ID `BTC-USDT`. The incorrect stock `contractSize = minOrderSize` is omitted from the catalog, and the incorrectly derived trade `cost` is null. Amounts are not scaled by the order minimum. Prelaunch rows are inactive; hidden/reduce-only rows remain active if trading is enabled.

- REST trades are newest-N only (maximum 1,000); `since`/`until` filter this recent window, not historical coverage.
- REST candles support historical bounds and up to 200 rows per call. Live candles are available. Timeframes: `1m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `12h`, `1d`, `1w`, `1M` (native alias `M`). Mark/index/premium candles are unsupported.
- REST books default to 100, maximum 200 levels per side. Live books default to 25 displayed levels, maximum 200, from one fixed 200-level topic. Stock WS book nonce is absent; stock does not validate update-sequence continuity. REST nonce is native `u`; REST time is receipt time. Native unsubscribe preserves sibling feeds; failed/timed-out control operations retain the shared reconnect fallback described above.

```json
{"exchange":"apex","fields":["funding","markPrice","indexPrice","lastPrice","volume24h","openInterest"],"params":{}}
```

Use this with `/v1/fetchMarketStats`, or add `"op":"subscribe","channel":"marketstats"` for `/v1/ws`. One bulk `fetchTickers` call supplies all six fields, including **bulk open interest**, with no per-market fanout. Statistics use shared 30-second polling and 90-second freshness, not hundreds of per-symbol ticker subscriptions. Non-catalog ticker rows are ignored. Last-settled funding and funding history are not exposed.

Funding preserves `fundingRate` as an hourly decimal fraction, `currentUnclassified` (not the separate `predictedFundingRate`, and not settled). The [venue's Funding Fee documentation](https://api-docs.omni.apex.exchange/) declares hourly payments and a multiplicative rate. Complete ISO-8601 `nextFundingTime` values are parsed; time-only values remain unknown. OI is half of native `openInterest`, which counts both sides: a base-asset quantity with null notional; volume carries base and quote amounts. Bulk ticker exchange timestamps are absent, so freshness uses receipt time.

Verification: public Apex HTTP snapshots and mixed live trades/books/candles/statistics passed, including statistics snapshot→delta delivery. A subsequent public unsubscribe/re-add check kept sibling feeds live without continuity errors. Deterministic `tests/apex.rs` and `tests/apex/` cover shared depths, finite bursts, reconnects, native feed retirement, acknowledgment races/failures/timeouts, pre-ack snapshots, aliases, limits, and bulk request counts. This is not a long-duration or load qualification. Detailed findings and integration decisions: [docs/pending exchange/apex.md](docs/pending%20exchange/apex.md).

### Market Statistics and Capabilities

`GET /v1/capabilities` enumerates registered adapters without fetching upstream data. `features.realtime` has one entry per channel, including `liquidations`: `state` is `supported`, `partial` (reason `partial_support`: Binance, whose stream undercounts) or `unsupported`, and `message` states the source and its limits or the reason. `orderbook` also has `updateModes`, how its updates can be asked for (see [delta mode](#delta-mode)). `fetchOhlcv` and `realtime.ohlcv` have `timeframes`, the interval names each product accepts, shortest first, as `{"spot":["1s","1m",…],"perp":["1m",…]}` (`1M` is a month); it is `{}` where candles are not supported, and a product without candles (Bybit options) is absent. `marketStats.fields` lists every statistics field per product, including `priceChange24h`. `marketStats.fieldStaleAfterMs` names the fields that may be older than `staleAfterMs` before they are stale, as `{"openInterest":660000}` on Binance and Aster; it is empty elsewhere. Binance options keep to `staleAfterMs`. `realtimeLimits` is `{maxUpstreamConnections, maxFeedsPerConnection, globalMaxUpstreamConnections}` for a venue on the shared CCXT acquisition, counted across all clients: `maxUpstreamConnections` is the venue's own budget, `maxFeedsPerConnection` is `1` where every feed (market and channel) needs its own connection (Binance, Extended), and the budgets of all venues sum to `globalMaxUpstreamConnections`. It is `null` for Phoenix, TxFlow and Variational, which manage their own connections. Hyperliquid, Binance, Bybit, Extended, Aster, Lighter, Apex, and Variational advertise statistics support; funding history remains unsupported everywhere. Runtime failures do not change capabilities.

`POST /v1/fetchMarketStats`:

```json
{"exchange":"hyperliquid","fields":["funding","markPrice","indexPrice"],"params":{"dex":""}}
```

All ten venues use stock CCXT acquisition, except for the values of Hyperliquid perpetuals; the original six-venue integrated HTTP pass exercised `fetchMarketStats` on all six and returned the documented field states, including the numeric volume/open-interest value objects. Hyperliquid's values come from two sources of [its own](#hyperliquid-market-statistics): hourly decimal-fraction `currentUnclassified` funding, mark/oracle prices, quote-only volume and one-sided OI in coins. `lastPrice` is unsupported because stock ticker `last` is a midpoint. A synthetic next-hour timestamp is not published as an exchange payment schedule. Price assets now follow the CCXT catalog rather than the retired oracle-quote special case.

Omitted/null `marketIds` selects active perpetuals by default, or active spot/future/option markets when that product is explicitly selected. Selected requests accept 1–100 exact catalog-issued ID strings; IDs are case-sensitive, sorted and deduplicated. Omitted/null `fields` means `["funding"]`; empty lists are invalid. Supported selectors are `type`, `category`, and `subType`, plus Hyperliquid's primary `dex: ""`; conflicting or unqualified products fail validation. Binance/Bybit support spot, linear/inverse contracts, and options; Aster/Hyperliquid/Lighter/Nado support perpetuals and spot; Extended and Apex support perpetuals; KuCoin supports spot, perpetuals, and dated futures (contract acquisition loads every contract type together). Unknown IDs need a complete matching catalog: incomplete identity proof yields 502, not a fabricated 400. REST rejects unknown top-level keys, including `symbol`.

Response: `{timestamp, scope, markets, coverage}`. Scope contains canonical exchange/product params. Rows flatten catalog identity and add only requested `fields`. Coverage is `{expectedMarkets, returnedMarkets, enumerationComplete, sourceFailures}`. Cold all-market upstream failure returns HTTP 200 with no rows, null expected count, incomplete enumeration and explicit failures. Known membership survives failed/incomplete catalog loads. Variational retries one HTTP 429/5xx response using its bounded retry hint, and retains a last-good catalog/observation when a later refresh is rejected; retained fields preserve their original receipt times and become stale rather than disappearing. Transport failures do not erase an already-proven catalog. An adapter without statistics support returns 501 / `UNSUPPORTED_FEATURE`; ordinary errors use flat `{code,message}`.

Each field is `{state,value,reason,exchangeTimestamp,receivedTimestamp,source}`. The field names are `funding`, `lastSettledFunding`, `markPrice`, `indexPrice`, `lastPrice`, `volume24h`, `openInterest` and `priceChange24h`. Funding/price values remain strings; `volume24h`/`openInterest`/`priceChange24h` use the strict numeric schemas below. Sources identify the actual stock method, for example `bybit:ccxt:fetchTickers`, `binance:fapi/v1/openInterest`, or `lighterxyz:ccxt:watchTickers`; catalog failures use `{exchange}:ccxt:loadMarkets`. Missing exchange timestamps stay null. Funding units and kinds remain venue-specific:

```json
{"rate":"-0.0003","rateUnit":"percent","kind":"estimate","rateIntervalMs":3600000,"paymentIntervalMs":3600000,"paymentTimestamp":null,"nextPaymentTimestamp":null,"equivalents":{"oneHourPercent":"-0.0003","eightHourPercent":"-0.0024","oneDayPercent":"-0.0072","annualizedPercent":"-2.628"}}
```

`equivalents` use decimal-string arithmetic and simple linear scaling. Missing/invalid intervals or arithmetic overflow leave equivalents null without discarding the exact native rate, including zero. Positive means longs pay shorts. Do not treat an equivalent interval as a separate funding event or compound the annualized value.
- Prices are `{amount,baseAsset,quoteAsset}`; quote is not necessarily settlement. Never replace index with midpoint or last price.
- Spot funding/last-settled funding/OI/mark/index are `notApplicable`; supported spot last/volume follow capabilities. Expiry futures/options have no funding. Implemented inactive observations are `unavailable` / `inactive-market`.
- Last-settled funding is supported only for Lighter perpetuals. Lighter OI is a USDC value. Other implemented metric units are listed below. Runtime outages do not change capabilities.
- Bulk sources poll every 30 seconds per exchange/acquisition scope; selected Binance option OI has shared per-market demand, and a sweep reads the OI of Binance and Aster contracts. The catalog they are listed by reloads behind the poll that finds it expired, so a listing or delisting shows up one poll later. While that reload fails, `sourceFailures` names `{exchange}:ccxt:loadMarkets` and `enumerationComplete` is false. Cache reads never manufacture receipts. Failures immediately stale retained values; independent 90-second expiry also runs during pending requests. Aster/Bybit estimates additionally expire at their advertised payment boundary. Explicit invalid values cannot be resurrected by later failures.
- HTTP requests renew a 90-second demand lease; WS subscriptions hold persistent reference-counted demand. Idle workers stop. A viewer who returns within the poll interval gets the current observation. Later, for up to 15 minutes, a new one is awaited for one second; if the source is slower, the last observation is served with its own receipt timestamps and `stale` fields, and the new one follows with the next request or delta. Capabilities disclose these limits and receipt-time freshness.

Statistics socket subscription (no `symbol`; `funding` is not a channel alias):

```json
{"op":"subscribe","channel":"marketstats","exchange":"hyperliquid","params":{"dex":""},"fields":["funding"]}
```

Optional `marketIds` uses the same selection contract. Server canonicalizes topic IDs/fields; duplicate topics return `alreadySubscribed`. Maximum 16 distinct statistics subscriptions per socket. Unsubscribe with the same topic and `op: "unsubscribe"`, even after a selected market disappears.

Delivery contract:

1. `subscribed` is queued before data. First data has `type:"marketstats"`, `mode:"snapshot"`, canonical `topic`, new opaque `generation`, `revision:1`, plus flattened snapshot fields.
2. Deltas have `mode:"delta"`, the same generation/topic, `previousRevision`, incremented `revision`, `timestamp`, `scope`, `updates`, `removedMarketIds`, and current `coverage`.
3. Replace the whole view on snapshot. Accept a delta only when generation matches and `previousRevision` equals the applied revision; otherwise discard it and resubscribe.
4. Each update includes catalog identity/display columns. Present field objects replace prior objects atomically (including null value); absent fields are unchanged. New rows and identity/active changes include all requested fields. Remove only IDs in `removedMarketIds`.
5. Complete source states coalesce before delta construction, at most once per second. Coverage and new receipt timestamps are changes even if rates are unchanged. Slow-client queue failure closes the connection; reconnect/resubscribe starts a new generation/full snapshot. There is no durable replay.

The original integrated pass exercised `marketstats` over `/v1/ws` for all six original venues and observed ordered snapshot→delta delivery, including a zero/null numeric update at revision 2. Phase acceptance and exercised verification are recorded in [FERRIS_V2_PLAN.md](FERRIS_V2_PLAN.md#phase-tracker). No frontend implementation is included.

### Numeric Statistics Units

`fields.volume24h.value` is `{"baseVolume":12.5,"quoteVolume":812500.0}`. `fields.openInterest.value` is `{"openInterestAmount":123.5,"openInterestValue":null}`. Both member names are required, each member is a nullable finite JSON number, and zero is valid. Missing one side remains null; no usable observation means an outer unavailable/stale field, not invented zeroes. Negative/nonfinite/malformed measurements are invalid. Numeric precision follows stock values; funding/price precision remains decimal-string based. Empty, cross-metric, unknown-member and string-number objects are rejected on decoding.

**Open interest counts every contract once**, on every exchange, whatever the exchange publishes: see [the table below](#open-interest-one-side-or-both). Linear markets fill `openInterestAmount` in coins as the market names them, inverse markets fill `openInterestValue` in USD, and the other member is null unless the exchange gives it. Lighter and Variational publish only a value in USDC. No missing side is filled in with a price. Options are the exception: their amount is contracts.

| Venue/product | `baseVolume` / `quoteVolume` | `openInterestAmount` / `openInterestValue` |
| --- | --- | --- |
| Binance linear perpetual/future | Native base `volume` / quote `quoteVolume` | Base amount / null |
| Binance inverse perpetual/future | Native `baseVolume` / null when quote turnover is absent; not contract `volume` | null / USD value, contracts × contract size |
| Binance option | Native contract `volume` only when explicit catalog `unit` is 1 base coin; otherwise null / quote `amount` | Contract count / USD `sumOpenInterestUsd`; selected IDs only, no contract-size conversion |
| Bybit linear perpetual/future | Base `volume24h` / quote `turnover24h` | Base amount `singleOpenInterest` / null |
| Bybit inverse perpetual/future | Base `turnover24h` / USD `volume24h` | null / USD value `singleOpenInterest`, not base quantity |
| Bybit option | Base `volume24h` / quote `turnover24h` | Base amount (contract multiplier 1) / null |
| Hyperliquid perpetual | null / quote `dayNtlVlm` | Half of base `openInterest` / null |
| Extended perpetual | Base `dailyVolumeBase` / collateral `dailyVolume` | Half of base `openInterestBase` / half of collateral `openInterest` (catalog USD naming) |
| Aster perpetual | Base `volume` / quote `quoteVolume` | Base amount / null |
| Phoenix perpetual | Base `day_volume_base` / USD `day_volume_usd` | Base `open_interest` / null |
| Lighter perpetual | Base `daily_base_token_volume` / quote `daily_quote_token_volume` | null / USDC value, WS `open_interest` |
| Nado perpetual | Base `base_volume` / USDT0 `quote_volume` | Half of base `open_interest` / half of USD `open_interest_usd` (upstream default edge aggregate) |
| KuCoin linear perpetual/future | Native `volumeOf24h` / `turnoverOf24h` | Base amount, lots × multiplier / null |
| KuCoin inverse perpetual/future | Native `volumeOf24h` / `turnoverOf24h` | null / USD value, lots × multiplier |
| Apex perpetual | Base `volume24h` / quote `turnover24h` | Half of base `openInterest` / null |
| Bitfinex perpetual | Base `VOLUME` / null | Base `OPEN_INTEREST` / null |
| TxFlow perpetual | Unsupported | Half of base `openInterest` / null |
| Variational perpetual/swap | null / USDC `volume_24h` | null / USDC, the larger of trader longs and shorts |
| Supported spot products | Base / quote from the venue ticker; Hyperliquid preserves quote-only volume | Not applicable |

Primary field references: [Binance OI](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Open-Interest), [Binance option contracts and units](https://developers.binance.com/legacy-docs/derivatives/options-trading/market-data/Exchange-Information), [option volume](https://developers.binance.com/legacy-docs/derivatives/options-trading/market-data/24hr-Ticker-Price-Change-Statistics), [option OI](https://developers.binance.com/legacy-docs/derivatives/options-trading/market-data/Open-Interest), [Bybit OI units](https://bybit-exchange.github.io/docs/v5/market/open-interest), [Bybit option multiplier/quantity](https://www.bybit.com/en/learn/options/bybit-options-lesson-options-parameters-introduction), [Hyperliquid contexts](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals), [Extended market statistics](https://api.docs.extended.exchange/#get-markets). These explain venue fields; the exact pinned stock mappings and unavailable members remain part of Ferris's contract.

#### Open interest: one side or both

Some exchanges add longs and shorts together, which counts every contract twice. Ferris halves those. Few of them document it, so it was tested on 27 December 2026: longs equal shorts, so their sum is an even number of lots (the smallest order step) on every market, while a single count is odd on about half of them. "Even" is the number of markets with an even count of lots, of those with open interest.

| Exchange | Its own figure counts | Known from | Ferris publishes |
| --- | --- | --- | --- |
| Binance USD-M, COIN-M | one side | even on 19 of 40 and 14 of 30 | as it is |
| Binance options | one side | even on 50 of 96 | as it is |
| Bybit perpetuals, futures | both in `openInterest`, one in `singleOpenInterest` | [its documentation](https://bybit-exchange.github.io/docs/v5/market/tickers); the single count is even on 464 of 939 | `singleOpenInterest` |
| Bybit options | one side | even on 319 of 670 | as it is |
| Hyperliquid | both | even on 177 of 177 | half |
| Aster | one side | even on 18 of 39 | as it is |
| Lighter | one side (WS value and REST `open_interest`) | REST coins even on 102 of 213; `open_interest_usd` beside it is twice as much | as it is |
| Extended | both | even on 231 of 284; a trade moves it by up to exactly twice its size, never more; [CoinGecko](https://www.coingecko.com/en/exchanges/extended) says so too | half |
| Apex | both | even on 361 of 361 | half |
| Bitfinex | one side | even on 48 of 85, in units of 10⁻⁸ | as it is |
| KuCoin | **unknown** | even on 460 of 722, which fits neither, and it moves by more than what is traded | as it is |
| Nado | both | even on 77 of 77; a trade moves it by twice its size | half |
| TxFlow | both | even on 238 of 238 | half |
| Phoenix | one side | even on 59 of 124; never moved by more than what was traded | as it is |
| Variational | longs and shorts apart | [its documentation](https://docs.variational.io/technical-documentation/api) | the larger of the two: one pool is the other side of every trade and holds the difference |

#### Volume: as the exchange publishes it

Extended and KuCoin publish volumes that count each trade twice, once as bought and once as sold: Extended in its candles and its 24-hour figure, KuCoin in its 24-hour figure for contracts and spot, but not in its candles. This was measured on 27 December 2026 against the public trades of whole minutes and, for the 24-hour figures, against the candles of the same time: 2.0 times in each case. Ferris shows both as they are published, so they match the exchanges' own sites.

### 24h Price Change

`fields.priceChange24h.value` is one object from one ticker observation:

```json
{"changePercent":5.771,"highPrice":51039.9,"lowPrice":46780.5,"openPrice":47504.6,"previousClosePrice":null}
```

All five member names are required and each is a nullable finite JSON number. `changePercent` is in **percent** (`5.771` means +5.771%), signed, of the last traded price against the price at the start of a rolling 24-hour window. `highPrice`/`lowPrice` are the highest and lowest trade price in that window, `openPrice` the price at its start, `previousClosePrice` the last trade before it. A member the venue does not publish is `null`; Ferris derives none of them (no percentage from open and last, no open from a percentage). A venue fraction is scaled to percent in exact decimal arithmetic. Malformed, nonfinite or negative members invalidate the field (`unavailable` / `invalid-upstream-value`); a zero price means no trade in the window and is published as `null`; a ticker with no qualified member is `unavailable` / `missing-upstream-row`. The field rides the ticker call each venue already makes for `lastPrice`/`volume24h`: **no additional upstream request**, same 30-second poll and 90-second freshness.

| Venue/product | `changePercent` | `highPrice` / `lowPrice` | `openPrice` / `previousClosePrice` | Notes |
| --- | --- | --- | --- | --- |
| Binance spot, linear and inverse perpetual/future | `priceChangePercent` (percent) | `highPrice` / `lowPrice` | `openPrice` / `prevClosePrice` (spot only) | Rolling window; `exchangeTimestamp` is `closeTime` |
| Binance option | — | — | — | `unsupported` / `option-ticker-window-is-not-rolling-24h`: the option ticker's window starts at the first trade it still remembers (days old on illiquid contracts) and its percentage is a fraction |
| Bybit spot, linear and inverse perpetual/future | `price24hPcnt` × 100 | `highPrice24h` / `lowPrice24h` | `prevPrice24h` / null | |
| Bybit option | null | `highPrice24h` / `lowPrice24h` | null / null | `change24h` has no qualified basis and is not published |
| Hyperliquid perpetual and spot | null | null / null | `prevDayPx` / null | The venue publishes no percentage, high or low. Stock `percentage` is measured against a midpoint and is not published (`lastPrice` is unsupported for the same reason). `prevDayPx` was within 0.01% of the trade candle 24 hours earlier; the venue UI computes its change against `markPrice` |
| Aster spot and perpetual | `priceChangePercent` (percent) | `highPrice` / `lowPrice` | `openPrice` / `prevClosePrice` when present | |
| Lighter spot and perpetual | `daily_price_change` (percent) | `daily_price_high` / `daily_price_low`, null on a market with no trade in the window | null / null | From REST `fetchTickers`. The venue's reference was within 0.3% of the trade price exactly 24 hours earlier (bucketed window). On 2026-12-10, 211 of 216 perpetuals had a high and low |
| Extended perpetual | `dailyPriceChangePercentage` × 100 | `dailyHigh` / `dailyLow`, null on a market with no trade in the window | null / null | On 2026-12-10, 167 of 339 perpetuals had a high and low |
| Apex perpetual | `price24hPcnt` × 100 | `highPrice24h` / `lowPrice24h` | null / null | Stock passes this fraction through as `percentage` unscaled; Ferris reads the native member |
| Bitfinex spot and perpetual | `DAILY_CHANGE_RELATIVE` × 100 | `HIGH` / `LOW` | null / null | |
| KuCoin spot | `changeRate` × 100 | `high` / `low` | `open` / null | |
| KuCoin perpetual and future | `priceChgPct` × 100 | `highPrice` / `lowPrice` | null / null | |
| Nado spot and perpetual | `price_change_percent_24h` (percent) | null / null | null / null | |
| Phoenix perpetual | null | null / null | `prev_day_mark_price` / null | The mark price 24 hours ago, not a trade price |
| Variational, TxFlow | — | — | — | `unsupported`: Variational publishes no 24h price statistics; TxFlow's are per-market only, with no bulk source |

Each venue's window was checked on 2026-12-09 against its own candles 24 hours earlier, not taken from the member name.

`highPrice` and `lowPrice` are per market, not per venue. Extended and Lighter report `0` for both on a market that did not trade in the window (with `0` volume), and Ferris publishes a zero price as `null`; the same row still has `changePercent: 0` and state `available`. Treat any member as nullable on any row.

### DefiLlama TVL

Protocol TVL from [DefiLlama](https://defillama.com), served from this backend so the frontend never calls DefiLlama itself. All endpoints are `GET`, return USD amounts and millisecond timestamps, and carry `source`, `sourceUrl` (link back to DefiLlama for attribution), `fetchedAt`, and `stale`.

The upstream is the free API (`https://api.llama.fi`, no key). Responses are cut down to chart and table fields and cached in memory for 30 minutes (`DEFILLAMA_CACHE_TTL_SECONDS`), so a value can be up to 30 minutes older than DefiLlama's, which itself recomputes TVL hourly. `fetchedAt` says when the served value was read. After that the next request starts a refresh and waits up to 250 ms for it; if DefiLlama is slower, the cached value is served with `stale: true` while the refresh continues, as long as it is less than 5 hours old (10 cache periods, at most 6 hours). Older values are not served without waiting for the refresh. When a refresh fails, the last good value is served with `stale: true` for up to 6 hours. Upstream use is capped at 60 requests per minute; past that, uncached requests get `503 UPSTREAM_RATE_LIMITED` with `Retry-After`.

Browsers may reuse responses for 5 minutes (`Cache-Control: public, max-age=300`). A `stale: true` response carries `Cache-Control: no-cache` instead: request it again after a few seconds to get the refreshed value.

#### `GET /v1/defillama/protocols`

Protocols sorted by TVL, largest first.

| Query | Meaning |
| --- | --- |
| `category` | DefiLlama category, e.g. `Derivatives`, `Dexs`, `Bridge`, `CEX`, `Lending` |
| `chain` | Chain the protocol is deployed on, e.g. `Arbitrum` |
| `parent` | Parent protocol slug, e.g. `hyperliquid`; returns its products |
| `slugs` | Comma-separated protocol slugs |
| `search` | Text contained in the name, slug or token symbol |
| `limit` | Rows returned, 1 to 10000, default 500 |

Filters are case-insensitive and combine with AND. `total` counts the matches before `limit`.

Every protocol DefiLlama lists is available, about 9,100 rows. `limit=10000` returns them all: 3.1 MB of JSON, about 0.7 MB gzipped.

```bash
curl 'http://127.0.0.1:8787/v1/defillama/protocols?parent=hyperliquid&limit=1'
```

```json
{
  "source": "defillama",
  "sourceUrl": "https://defillama.com",
  "fetchedAt": 1795230809767,
  "stale": false,
  "total": 6,
  "protocols": [
    {
      "slug": "hyperliquid-bridge",
      "name": "Hyperliquid Bridge",
      "symbol": "HYPE",
      "category": "Bridge",
      "chains": ["Hyperliquid L1", "Arbitrum"],
      "logo": "https://icons.llamao.fi/icons/protocols/hyperliquid",
      "url": "https://app.hyperliquid.xyz",
      "tvl": 5632453075.521534,
      "change1h": -0.2615418034313848,
      "change1d": -1.4817852917619234,
      "change7d": -5.991061973208716,
      "mcap": null,
      "parentSlug": "hyperliquid",
      "listedAt": 1713225288000
    }
  ]
}
```

`tvl` is `null` for a protocol DefiLlama lists without tracking its TVL (for example `hyperliquid-perps`, which only has volume data). `change*` are percent changes of `tvl`. `mcap` is the token's market cap.

The rows are DefiLlama's individual products. A parent such as `hyperliquid` is not a row, and its TVL is not the sum of its products' rows; read it from the protocol endpoint.

#### `GET /v1/defillama/protocol/{slug}`

Current TVL and the full daily history of one protocol. `{slug}` is a `slug` or `parentSlug` from the list, case-insensitive. Any other slug gets `404 PROTOCOL_NOT_FOUND` without a request to DefiLlama.

`?chains=true` adds `chainTvlHistory`, one series per chain.

```bash
curl 'http://127.0.0.1:8787/v1/defillama/protocol/decibel'
```

```json
{
  "source": "defillama",
  "sourceUrl": "https://defillama.com/protocol/decibel",
  "fetchedAt": 1798352100000,
  "stale": false,
  "protocol": {
    "slug": "decibel",
    "name": "Decibel",
    "symbol": null,
    "category": "Derivatives",
    "chains": ["Aptos"],
    "logo": "https://icons.llamao.fi/icons/protocols/decibel",
    "url": "https://app.decibel.trade/trade",
    "description": "Decibel is a composable, onchain trading engine for spot, perps, and yield opportunities.",
    "twitter": "DecibelTrade",
    "geckoId": null,
    "methodology": "TVL is the total USDC collateral in the Decibel perp engine plus USDC in the predeposit vault.",
    "mcap": null,
    "parentSlug": null,
    "isParent": false,
    "relatedProtocols": []
  },
  "tvl": 19335113.0,
  "chainTvls": { "Aptos": 19335113.09335 },
  "extraTvls": {},
  "tvlHistory": [
    [1798329600000, 19358184.0],
    [1798351823000, 19335113.0]
  ]
}
```

- `tvlHistory` points are `[timestampMs, usd]`, one per UTC day, oldest first. The last point is the latest hourly reading, so its timestamp is not on a day boundary. `tvl` is that last value.
- `chainTvls` is the current TVL per chain and adds up to `tvl`.
- `extraTvls` holds amounts DefiLlama reports beside TVL and does not count in it: `borrowed`, `staking`, `pool2`, `vesting` and similar, alone or per chain (`Ethereum-borrowed`).

#### `GET /v1/defillama/chains`

Every chain, largest TVL first, with its DEX volume, fees and dollar stablecoins. Query: `limit` (1 to 500, default 200); `total` counts the chains before it.

```json
{
  "source": "defillama", "sourceUrl": "https://defillama.com/chains",
  "fetchedAt": 1798360000000, "stale": false, "total": 424, "failed": [],
  "chains": [
    { "name": "Solana", "symbol": "SOL", "geckoId": "solana", "tvl": 4094905632.66,
      "dexVolume24h": 997566966.4, "dexVolume30d": 36230775604.96,
      "appFees24h": 5174711.92, "chainFees24h": 273881.0,
      "stablecoins": 12511154188.72, "stablecoinsChange7d": -2.81 }
  ]
}
```

- `dexVolume24h` and `dexVolume30d` are everything DefiLlama files under DEX volume, launchpads included, so they match its page of the chain. What it marks as counted twice is left out.
- `chainFees24h` was paid to the chain for its transactions, `appFees24h` to the protocols on it.
- `stablecoins` counts dollar stablecoins, bridged ones included. `stablecoinsChange7d` is in percent, over the coins with a figure at both times.
- `null` means DefiLlama has no figure for that chain.
- The figures come from four replies, each cached for itself. One that could not be read is named in `failed` (`dexVolume`, `fees`, `stablecoins`) and its columns are `null`; `fetchedAt` is the oldest of them.

#### `GET /v1/defillama/yields`

About ninety rates to hold against a perpetual's funding: staked ETH, SOL and HYPE, the large lending markets, dollars that pay their holder, and Morpho's large vaults. The highest first, cached for an hour. Query: `asset` (`ETH`, `BTC`, `SOL`, `HYPE` or `USD`; all of them when left out).

```json
{
  "source": "defillama", "sourceUrl": "https://defillama.com/yields",
  "fetchedAt": 1798360000000, "stale": false, "failed": [],
  "yields": [
    { "id": "aa70268e-4b52-42bf-a116-608b370f9501", "asset": "USD", "kind": "lending",
      "project": "aave-v3", "chain": "Ethereum", "symbol": "USDC", "poolMeta": null,
      "apy": 3.58941, "apyReward": null, "apr": 3.5265, "apyMean30d": 3.33251,
      "borrowApy": 4.57996, "borrowApr": 4.4782, "sizeUsd": 2721624488 }
  ]
}
```

- Rates are percent a year. `apy` is compounded and includes `apyReward`, the part paid in the protocol's own token. `apr` is the same rate without compounding, as funding is.
- `kind` is `staking`, `lending`, `savings` or `vault`. `poolMeta` tells several markets of one protocol apart.
- `borrowApy` and `borrowApr` are what borrowing the same coin costs, `null` where that is not possible or DefiLlama does not say. Rewards for borrowing are not taken off.
- `sizeUsd` is everything supplied, `null` where DefiLlama only knows what is left to borrow.
- The borrow rates come from an endpoint DefiLlama does not document. Without it `failed` is `["borrow"]`, and the supply rates stand alone.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, `404 PROTOCOL_NOT_FOUND`, `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED`, and `503 SOURCE_OFF` when `SOURCES_OFF` names `defillama`.

### Hyperliquid as a business

#### `GET /v1/hyperliquid/network`

The Assistance Fund that buys HYPE with the trading fees, HYPE's supply and staking, the listing auctions, and the revenue as DefiLlama counts it. No parameters.

```json
{
  "source": "hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz",
  "fetchedAt": 1798344000000, "stale": false, "failed": [],
  "assistanceFund": { "hype": 50569664.85, "costUsd": 1543516155.47, "bought24hUsd": 659250.59 },
  "supply": { "circulating": 300393728.56, "total": 998509215.84 },
  "staking": { "hype": 438290873.46, "aprPercent": 2.15, "validators": 35, "active": 27, "jailed": 6 },
  "revenue": { "source": "defillama", "day": 1798243200000, "dayUsd": 1320612, "days30Usd": 84930006 },
  "auctions": [
    { "kind": "perp", "startedAt": 1798322400000, "durationMs": 111600000,
      "startHype": 1205.95568, "currentHype": 1064.587005 },
    { "kind": "spot", "startedAt": 1798322400000, "durationMs": 111600000,
      "startHype": 500, "currentHype": 500 }
  ]
}
```

- `costUsd` is what Hyperliquid counts the fund's HYPE to have cost. `bought24hUsd` adds up what it paid in the last 24 hours.
- More HYPE is staked than circulates, because holders of coins that do not circulate stake too: a share must be one of `total`. `staking.hype` counts every validator, `aprPercent` is the active ones' daily figure weighted by stake, in percent.
- `revenue.day` is the start of the last full UTC day. `days30Usd` ends with it, and is `null` if DefiLlama lacks one of the days.
- An auction's price falls evenly to 500 HYPE until somebody pays it. `currentHype` is the price when it was asked.
- Each figure is a request of its own. The auctions are kept for 2 minutes, the revenue for `DEFILLAMA_CACHE_TTL_SECONDS`, the others for 10 minutes. After a failure the last copy is served with `stale: true`, an auction for 10 minutes and the rest for 6 hours; after that the member is `null` and named in `failed`. `fetchedAt` is the oldest part's. Only when nothing at all could be read is the answer an error: `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED`; `503 SOURCE_OFF` when `SOURCES_OFF` names `hyperliquid`.

The recorder's job `network` stores the fund's balance and the staked HYPE once a day, soon after midnight UTC, as `asset.hype.assistance-fund` and `asset.hype.staked` of `/v1/series`. Hyperliquid has no past of either.

#### `GET /v1/hyperliquid/apps`

What was traded through the apps built on Hyperliquid, told by the builder code each puts on its orders. Answered from the [recorder](#recorder)'s database: without one, `503 RECORDER_OFF`. Query: `days` (1, 7 or 30, default 7).

```json
{
  "source": "hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz",
  "fetchedAt": 1798344000000, "stale": false,
  "days": 1, "from": 1798070400000, "to": 1798156800000, "daysStored": 30,
  "exchangeVolumeUsd": 5196960000.0,
  "apps": [
    { "id": "phantom", "name": "Phantom", "url": "https://phantom.com",
      "volumeUsd": 117014891.66, "previousVolumeUsd": null, "sharePercent": 1.13,
      "feesUsd": 56682.43, "feeBps": 4.84, "walletsPerDay": 5337,
      "builderDexVolumeUsd": 15788281.6 }
  ]
}
```

- Hyperliquid publishes a day's fills about two days later. The recorder's job `apps` reads them at 08:00 UTC, one file per app address, and the first time also those of the 30 days before, which takes some hours. The days end with the newest one that is stored; `from` is the start of the first and `to` the end of the last. While `daysStored` is below `days`, the sums are over the days there are.
- Only apps whose address Ferris knows are in it (`src/data/hyperliquid_apps.json`; Hyperliquid has no list of them). One that nobody traded through in the period, nor in the one before, is left out.
- `sharePercent` is the app's volume over twice `exchangeVolumeUsd`, because a fill is one side of a trade. Both are `null` until the exchange's volume is known for every day asked for: when the job begins, Hyperliquid tells it for the 15 days before.
- `previousVolumeUsd` is of as many days before, and `null` until all of them are stored. An app's figures are `null` when a file of the period could not be read yet; it is asked for again every hour.
- `walletsPerDay` is the average over the days, `builderDexVolumeUsd` the part of the volume on the exchanges others built on Hyperliquid. `feesUsd` are the app's own, on top of Hyperliquid's.
- `stale` is true when the newest day ended more than three days ago.

An app's daily volume is also a series, `hyperliquid.app.{id}.volume`, which `/v1/series` finds by a search for the app's name.

### Outcome markets

Hyperliquid's outcome markets: shares that pay a dollar if something happens, such as the Fed's next decision or a coin that touches a price. Sports and the five-minute rounds are left out. Few people trade most of them: show the prices as what they are, and name Hyperliquid beside them.

#### `GET /v1/outcomes`

Query: `group` (`rates`, `price`, `other`; default all), `asset` (a coin, as in the reply).

```json
{
  "source": "Hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz/",
  "fetchedAt": 1798366330273, "stale": false,
  "markets": [
    { "id": "q816", "group": "rates", "type": "decision",
      "title": "Federal Open Market Committee January 2027 rate decision",
      "asset": null, "perp": null, "level": null, "low": null, "high": null, "impliedPrice": null,
      "expiresAt": 1801076400000,
      "outcomes": [
        { "id": "660630", "name": "Increase", "probability": 0.896014, "mid": 0.88993,
          "change24h": 0.0042, "volume24h": 1623501, "shares": 8566 },
        { "id": "660610", "name": "No change", "probability": 0.096203, "mid": 0.09555,
          "change24h": -0.00966, "volume24h": 135291, "shares": 10655 },
        { "id": "660620", "name": "Decrease", "probability": 0.007783, "mid": 0.00773,
          "change24h": -0.00277, "volume24h": 832, "shares": 7446 }
      ] }
  ]
}
```

- `type` is `decision`, `touch` (the price reaches `level` at any time before `expiresAt`), `above` (it is above `level` then), `bucket`, `range` (pays the more, the higher the price is between `low` and `high`) or `other`.
- `perp` is Hyperliquid's own name of the perpetual a market settles on (`BTC`, `xyz:GOLD`), `null` where it names none. `asset` is the coin's name on every other route (`XAU`).
- `probability` and `change24h` are fractions: `change24h` 0.0042 is 0.42 points. In a question the probabilities are the mids divided by their sum, and all `null` when one has no mid. A `range` has none, but an `impliedPrice`.
- `mid` is `null` where nobody quotes both sides, and also where it is exactly 0.5, nobody has ever traded and Hyperliquid's own mark is its placeholder of 0.5: somebody bids nothing and asks a dollar there.
- `volume24h` is in USDC over both sides, `shares` are those of the side that says it happens.
- A market on a price leaves the list at its expiry, some minutes before it settles.
- Sorted by group, expiry, coin and level.

#### `GET /v1/outcomes/{id}/history`

What a share of an outcome closed at. `id` is an outcome's, such as `660630`; any that is not in the list above answers `404 OUTCOME_NOT_FOUND`. Query: `interval` (`1h`, `1d`; default `1h`).

`history` holds `[start of the hour or day in ms, price]`, oldest first: prices, not divided by a sum. An hour without a trade has no point. Hyperliquid drops the history when the market settles.

Both are kept for a minute, the list of markets for five and its texts for a day, which takes at most 24 of Hyperliquid's 1,200 weight a minute, plus one request a minute for each history somebody looks at. After a failure the last copy is served with `stale: true` for up to an hour. Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED`, and `503 SOURCE_OFF` when `SOURCES_OFF` names `hyperliquid`.

### Bitcoin network data (mempool.space)

Bitcoin network statistics from the free [mempool.space REST API](https://mempool.space/docs/api/rest), served from this backend so the frontend never calls mempool.space itself: difficulty and its adjustments, hashrate, mining pools, miner revenue, block fee/reward/fee-rate/size history, fee estimates, the mempool and its history, and the latest blocks. Price data is deliberately not proxied (no `/prices`, and the `USD` field on block series is dropped).

Live data (fees, mempool, latest blocks, the current difficulty epoch, `2h`/`24h` series) is cached for 30 seconds (`MEMPOOL_LIVE_TTL_SECONDS`), charts for 10 minutes (`MEMPOOL_CHART_TTL_SECONDS`). Concurrent callers share one refresh, which normally completes even if they disconnect. A request that finds an expired value waits up to 250 ms for the refresh; if mempool.space is slower, the expired value is served with `stale: true` while the refresh continues, as long as it is less than 10 cache periods old (5 minutes for live data, 100 minutes for charts). Older values are not served without waiting for the refresh. When a refresh fails, the last good value is served with `stale: true` for up to 2 hours. Upstream use is capped at 60 requests per minute (`MEMPOOL_REQUESTS_PER_MINUTE`); past that, uncached requests get `503 UPSTREAM_RATE_LIMITED` with `Retry-After`. Only fixed period values and known pool slugs reach mempool.space.

#### Quick start

```bash
BASE=https://api.latticeterminal.com      # or http://127.0.0.1:8787 locally

curl "$BASE/v1/bitcoin/overview"                              # one call for a status widget
curl "$BASE/v1/bitcoin/difficulty-adjustments?period=2y"      # retarget history
curl "$BASE/v1/bitcoin/hashrate?period=1y"                    # daily hashrate + retargets
curl "$BASE/v1/bitcoin/mining/pools?period=1w"                # pool ranking
curl "$BASE/v1/bitcoin/fees"                                  # fee estimates + projected blocks
curl "$BASE/v1/bitcoin/mempool/history?period=1w"             # mempool size chart
```

```ts
const res = await fetch(`${BASE}/v1/bitcoin/hashrate?period=1y`);
if (!res.ok) {
  const { code, message } = await res.json();      // see "Errors"
  throw new Error(`${code}: ${message}`);
}
const data = await res.json();
// data.hashrates: [timestampMs, hashesPerSecond][] -> line series directly
// data.difficulty: { timestamp, height, difficulty, changePercent }[] -> step series or markers
```

#### Conventions (every route)

- Method `GET`, no body, no auth. CORS is open (`*`), same as the rest of Ferris.
- Every response is a JSON object that starts with:

  | Field | Meaning |
  | --- | --- |
  | `source` | Always `"mempool.space"`. Show it as the data credit. |
  | `sourceUrl` | Link to the matching mempool.space page, for attribution. |
  | `fetchedAt` | When Ferris read the value from mempool.space, ms since epoch. For combined routes, the oldest part. |
  | `stale` | `true` when an expired cached value is being served because its refresh is still running (at most 10 cache periods old) or failed (at most 2 h old). Show a hint, not an error, and request it again after a few seconds. |
  | `period` | Present on period-based routes; the period actually served (lowercase). |

- All timestamps are **milliseconds** since the Unix epoch (mempool.space uses seconds; we convert).
- Field names are camelCase.
- Units: hashrate in hashes per second (H/s; divide by 1e18 for EH/s). Fees and rewards in **satoshis** (÷ 1e8 for BTC). Fee rates in **sat/vB**. Sizes in bytes, weight in weight units (WU, block limit 4,000,000), vsize in vbytes (block limit 1,000,000).
- Series are **oldest first**, except `blocks` (newest first) and `projectedBlocks` (next block first).
- Any numeric field may be `null` if mempool.space omits it. Unknown query parameters are rejected with `400`.

##### Periods

Case-insensitive `period` query parameter. Only these values are accepted; anything else is `400 VALIDATION_ERROR` and costs no upstream call.

| Routes | Allowed | Default |
| --- | --- | --- |
| `difficulty-adjustments` | `24h 3d 1w 1m 3m 6m 1y 2y 3y all` | `all` |
| `hashrate`, `mining/dominance` | `1m 3m 6m 1y 2y 3y all` | `1y` |
| `mining/pools` | `24h 3d 1w 1m 3m 6m 1y 2y 3y all` | `1w` |
| `blocks/fees`, `blocks/rewards`, `blocks/revenue`, `blocks/fee-rates`, `blocks/sizes` | `24h 3d 1w 1m 3m 6m 1y 2y 3y all` | `1y` |
| `mempool/history` | `2h 24h 1w 1m 3m 6m 1y 2y 3y 4y all` | `24h` |

`hashrate` and `mining/dominance` do not take shorter periods because the upstream series are daily and weekly averages; mempool.space returns one point or none for `24h`/`3d`/`1w`.

##### Freshness and caching

| Kind | Ferris cache (TTL) | `Cache-Control` to clients |
| --- | --- | --- |
| Live: `overview`, `difficulty-adjustment`, `fees`, `mempool`, `blocks`, and any `2h`/`24h` period | 30 s | `public, max-age=15` |
| Charts: every other period, plus `mining/rewards` and `mining/pool/{slug}` | 10 min | `public, max-age=120` |
| Any response with `stale: true` | - | `no-cache` |

A new block arrives about every 10 minutes, so polling live routes more often than every 15 to 30 seconds returns the same data. Chart routes can be fetched once when the chart opens. Every client shares the same cache, so concurrent users do not multiply upstream calls.

#### Errors

Body: `{"code": "...", "message": "..."}`.

| Status | `code` | When | What to do |
| --- | --- | --- | --- |
| 400 | `VALIDATION_ERROR` | Bad `period`, `buckets`, or an unknown parameter | Fix the request; `message` lists valid periods |
| 404 | `POOL_NOT_FOUND` | `mining/pool/{slug}` with a slug that has never mined a block | Use a `slug` from `mining/pools` |
| 503 | `UPSTREAM_RATE_LIMITED` | Our 60/min budget or mempool.space's limit is exhausted and nothing is cached | Retry after the `Retry-After` header (seconds) |
| 502 | `UPSTREAM_REQUEST_FAILED` | mempool.space is down or returned non-2xx, nothing cached | Retry later; show an empty state |
| 502 | `UPSTREAM_DATA_INVALID` | mempool.space returned unparseable JSON | Retry later; report if persistent |

When anything is cached (up to 2 h), failures are served as `200` with `stale: true` instead.

#### Routes

| Route | Use it for | Upstream |
| --- | --- | --- |
| [`/v1/bitcoin/overview`](#get-v1bitcoinoverview) | Network status card | 5 routes below combined |
| [`/v1/bitcoin/difficulty-adjustment`](#get-v1bitcoindifficulty-adjustment) | Current epoch progress, next retarget estimate | `/v1/difficulty-adjustment` |
| [`/v1/bitcoin/difficulty-adjustments`](#get-v1bitcoindifficulty-adjustments) | Historical retarget table/chart | `/v1/mining/difficulty-adjustments` |
| [`/v1/bitcoin/hashrate`](#get-v1bitcoinhashrate) | Hashrate + difficulty chart | `/v1/mining/hashrate/{period}` |
| [`/v1/bitcoin/mining/pools`](#get-v1bitcoinminingpools) | Pool ranking, pie chart | `/v1/mining/pools/{period}` |
| [`/v1/bitcoin/mining/dominance`](#get-v1bitcoinminingdominance) | Pool share over time (stacked area) | `/v1/mining/hashrate/pools/{period}` |
| [`/v1/bitcoin/mining/pool/{slug}`](#get-v1bitcoinminingpoolslug) | One pool's page: blocks, share, hashrate history | `/v1/mining/pool/{slug}`, `/v1/mining/pool/{slug}/hashrate` |
| [`/v1/bitcoin/mining/rewards`](#get-v1bitcoinminingrewards) | Miner revenue totals for 24h / 1w / 1m / 1y | `/v1/mining/reward-stats/{blocks}` ×4 |
| [`/v1/bitcoin/blocks/revenue`](#get-v1bitcoinblocksrevenue) | Fees vs. subsidy over time, fee share % | `rewards` + `fees` series joined |
| [`/v1/bitcoin/blocks/fees`](#block-series) | Fees per block over time | `/v1/mining/blocks/fees/{period}` |
| [`/v1/bitcoin/blocks/rewards`](#block-series) | Miner revenue per block over time | `/v1/mining/blocks/rewards/{period}` |
| [`/v1/bitcoin/blocks/fee-rates`](#block-series) | Fee-rate percentile bands over time | `/v1/mining/blocks/fee-rates/{period}` |
| [`/v1/bitcoin/blocks/sizes`](#block-series) | Block size and weight over time | `/v1/mining/blocks/sizes-weights/{period}` |
| [`/v1/bitcoin/blocks`](#get-v1bitcoinblocks) | Latest 15 blocks ticker | `/v1/blocks` |
| [`/v1/bitcoin/fees`](#get-v1bitcoinfees) | Fee estimates, projected next blocks | `/v1/fees/precise`, `/v1/fees/mempool-blocks` |
| [`/v1/bitcoin/mempool`](#get-v1bitcoinmempool) | Current backlog and fee histogram | `/mempool` |
| [`/v1/bitcoin/mempool/history`](#get-v1bitcoinmempoolhistory) | Mempool size / tx count / inflow chart | `/v1/statistics/{period}` |

##### `GET /v1/bitcoin/overview`

Everything a "Bitcoin network" card needs in one request. Reuses the cache slots of `blocks`, `difficulty-adjustment`, `hashrate?period=1m`, `fees`, and `mempool`, so it costs no extra upstream calls when those are warm. No parameters.

```json
{
  "source": "mempool.space",
  "sourceUrl": "https://mempool.space",
  "fetchedAt": 1797757710913,
  "stale": false,
  "tipHeight": 980906,
  "latestBlock": { "height": 980906, "hash": "0000…774b", "timestamp": 1797757565000, "txCount": 8024,
                   "size": 1566651, "weight": 3994059, "difficulty": 134676186573113.9,
                   "pool": { "slug": "antpool", "name": "AntPool" }, "totalFees": 649766.0,
                   "reward": 313149766.0, "medianFee": 0.2434, "avgFeeRate": 0.0,
                   "feeRange": [0.23, 0.243, 0.243, 0.243, 0.243, 0.243, 46.0], "matchRate": 99.87 },
  "hashrate": 9.211388475854022e20,
  "difficulty": 134676186573113.9,
  "difficultyAdjustment": { "progressPercent": 56.05, "estimatedChangePercent": -2.77, "…": "same as /difficulty-adjustment" },
  "fees": { "fastest": 1.0, "halfHour": 0.5, "hour": 0.234, "economy": 0.2, "minimum": 0.1 },
  "mempool": { "count": 102540, "vsize": 38886503, "totalFee": 5545717.0 }
}
```

- `hashrate` is mempool.space's current estimate from recent blocks (H/s). `latestBlock` has the same shape as one item of `/blocks`.
- Example render: "Block 980,906 · 921 EH/s · Difficulty 134.68 T · Next adjustment −2.77% in 886 blocks (~6 days) · Fees 1.0 / 0.5 / 0.23 sat/vB · Mempool 102,540 tx (38.9 MvB)".

##### `GET /v1/bitcoin/difficulty-adjustment`

The epoch in progress (a retarget happens every 2,016 blocks). No parameters.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/mining", "fetchedAt": 1797757712196, "stale": false,
  "progressPercent": 56.05,
  "estimatedChangePercent": -2.77,
  "estimatedRetargetAt": 1798304924206,
  "remainingBlocks": 886,
  "remainingTimeMs": 547212206,
  "previousChangePercent": -7.18,
  "previousRetargetAt": 1797059800000,
  "nextRetargetHeight": 981792,
  "avgBlockTimeMs": 617621,
  "adjustedAvgBlockTimeMs": 617621,
  "expectedBlocks": 1163.19
}
```

| Field | Meaning |
| --- | --- |
| `progressPercent` | Share of the 2,016 blocks already mined, 0–100. Progress bar. |
| `estimatedChangePercent` | Projected difficulty change at the next retarget, percent (`-2.77` = −2.77%). |
| `estimatedRetargetAt` / `remainingTimeMs` | Projected time of the next retarget, and time until it. |
| `remainingBlocks`, `nextRetargetHeight` | Blocks left, and the height at which it happens. |
| `previousChangePercent`, `previousRetargetAt` | The last retarget. |
| `avgBlockTimeMs` | Mean block interval this epoch (target 600,000 ms). |
| `expectedBlocks` | Blocks that would exist by now at exactly 10 min each; compare with blocks mined (`2016 − remainingBlocks`) for "ahead/behind schedule". |

##### `GET /v1/bitcoin/difficulty-adjustments`

Every retarget since genesis (about 470 rows), cut to `period`. Query: `period` (default `all`).

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/hashrate-difficulty",
  "fetchedAt": 1797757712268, "stale": false, "period": "3m",
  "adjustments": [
    { "timestamp": 1791011796000, "height": 969696, "difficulty": 132716002350731.3, "changePercent": -0.0309 },
    { "timestamp": 1792154251000, "height": 971712, "difficulty": 140577680051919.6, "changePercent": 5.924 }
  ]
}
```

- Oldest first. `changePercent` is the change applied at that height, percent; `null` for genesis (height 0).
- All periods are served from one cached upstream record, so switching period tabs is free.
- Chart: step line of `difficulty` against `timestamp`; bar chart of `changePercent` coloured by sign. Table: newest first (`adjustments.slice().reverse()`).

##### `GET /v1/bitcoin/hashrate`

Daily average network hashrate, plus the retargets inside the period. Query: `period` (default `1y`).

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/hashrate-difficulty",
  "fetchedAt": 1797757710913, "stale": false, "period": "1m",
  "currentHashrate": 9.211388475854022e20,
  "currentDifficulty": 134676186573113.9,
  "hashrates": [[1795219200000, 9.761081345311187e20], [1795305600000, 1.100847828949546e21]],
  "difficulty": [
    { "timestamp": 1795756640000, "height": 977760, "difficulty": 145088938867954.3, "changePercent": 7.61 },
    { "timestamp": 1797059800000, "height": 979776, "difficulty": 134676186573113.9, "changePercent": -7.18 }
  ]
}
```

- `hashrates` is `[timestampMs, H/s]`, one point per UTC day, same tuple layout as OHLCV candles and DefiLlama TVL history. `all` is ~6,500 points (290 KB, about 100 KB gzipped).
- Typical chart (as on mempool.space): hashrate as a line on the left axis, `difficulty` as a step line on the right axis.

##### `GET /v1/bitcoin/mining/pools`

Pools ranked by blocks found in `period`. Query: `period` (default `1w`).

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/pools",
  "fetchedAt": 1797757719060, "stale": false, "period": "1w",
  "blockCount": 950,
  "estimatedHashrate": 8.866e20, "estimatedHashrate3d": 8.319e20, "estimatedHashrate1w": 9.077e20,
  "pools": [
    { "slug": "foundryusa", "name": "Foundry USA", "link": "https://foundrydigital.com", "rank": 1,
      "blockCount": 236, "share": 0.2484, "emptyBlocks": 0, "avgMatchRate": 99.98, "avgFeeDelta": -0.0224 }
  ]
}
```

- `share` is computed by Ferris: `blockCount / blockCount(total)`, 0–1. Use it for the pie chart.
- `emptyBlocks`: blocks with only the coinbase transaction.
- `avgMatchRate`: percent similarity of the pool's blocks to mempool.space's projected template (block "health").
- `avgFeeDelta`: mean fee difference to the template as a fraction (`-0.02` = 2% fewer fees than expected).
- Pool `slug` matches `pool.slug` on `/blocks`, so a block can be linked to its pool row.

##### `GET /v1/bitcoin/mining/dominance`

Each pool's weekly share of hashrate over time. Query: `period` (default `1y`).

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/pools-dominance",
  "fetchedAt": 1797757719125, "stale": false, "period": "1y",
  "pools": [
    { "name": "Foundry USA", "points": [[1766361600000, 2.7378e20, 0.2618], [1766966400000, 3.1578e20, 0.2918]] },
    { "name": "AntPool",     "points": [[1766361600000, 1.9270e20, 0.1843], [1766966400000, 1.9052e20, 0.1761]] }
  ]
}
```

- `points` is `[timestampMs, H/s, share 0–1]`, one per week. Ferris regroups mempool.space's flat rows per pool.
- `pools` is ordered by share at the latest week, largest first, so `pools.slice(0, 8)` plus "Other" makes a clean stacked area chart. A pool may be missing on some weeks; treat that as 0.
- Pools are keyed by `name` here (upstream gives no slug on this series).

##### `GET /v1/bitcoin/mining/pool/{slug}`

One pool's detail and full weekly hashrate history. `{slug}` is a `slug` from `mining/pools` (case-insensitive). The slug is checked against the cached all-time pool ranking first, so an unknown slug gets `404 POOL_NOT_FOUND` without an upstream call.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/mining/pool", "fetchedAt": 1797758410117, "stale": false,
  "pool": {
    "slug": "foundryusa", "name": "Foundry USA", "link": "https://foundrydigital.com",
    "addresses": ["12KKDt4Mj7N5UAkQMN7LtPZMayenXHa8KL", "bc1qxhmdufsvnuaaaer4ynz88fspdsxq2h9e9cetdj"],
    "blockCount": { "1w": 236, "24h": 32, "all": 77759 },
    "blockShare": { "1w": 0.2484, "24h": 0.2406, "all": 0.0793 },
    "estimatedHashrate": 2.1332e20, "reportedHashrate": null,
    "avgBlockHealth": 99.43, "totalReward": 37207348739731.0
  },
  "hashrateHistory": [[1796601600000, 2.0695e20, 0.2100], [1797206400000, 2.4388e20, 0.2492]]
}
```

- `hashrateHistory` is `[timestampMs, H/s, share 0–1]`, one per week, oldest first, since the pool's first block.
- `addresses` are the payout addresses mempool.space uses to attribute blocks to the pool. `totalReward` is lifetime sats.
- Link out with `https://mempool.space/mining/pool/{slug}`.

##### `GET /v1/bitcoin/mining/rewards`

Miner revenue totals over four trailing windows, with the fee/subsidy split computed by Ferris. No parameters.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/block-rewards",
  "fetchedAt": 1797758409447, "stale": false,
  "windows": [
    { "window": "24h", "startHeight": 980763, "endHeight": 980906, "blockCount": 144,
      "totalReward": 45238503587.0, "totalFees": 238503587.0, "totalSubsidy": 45000000000.0,
      "feeSharePercent": 0.527, "txCount": 612960,
      "avgFeesPerBlock": 1656274.9, "avgFeePerTx": 389.1, "avgTxPerBlock": 4256.7 },
    { "window": "1w", "…": "…" }, { "window": "1m", "…": "…" }, { "window": "1y", "…": "…" }
  ]
}
```

- Windows are block counts, not clock time: 144 (`24h`), 1,008 (`1w`), 4,320 (`1m`), 52,560 (`1y`).
- All amounts are sats. `feeSharePercent` = fees / total reward × 100. `avgFeePerTx` is sats per transaction.
- Use for stat tiles: "Fees last 24h: 2.39 BTC (0.53% of miner revenue) · 612,960 txs · 389 sat avg fee".

##### `GET /v1/bitcoin/blocks/revenue`

Miner revenue over time split into fees and subsidy: the `blocks/rewards` and `blocks/fees` series joined on block height. Query: `period` (default `1y`). Shares cache slots with those two routes.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/block-rewards",
  "fetchedAt": 1797758409519, "stale": false, "period": "1y",
  "points": [
    { "timestamp": 1797756253000, "avgHeight": 980904, "avgRewards": 313787269.0,
      "avgFees": 1287269.0, "avgSubsidy": 312500000.0, "feeSharePercent": 0.41 }
  ]
}
```

- Sats per block. Chart as a stacked area (`avgSubsidy` + `avgFees`) or a line of `feeSharePercent`. Halvings show up as steps in `avgSubsidy` on `all`.
- mempool.space buckets the two series separately; Ferris matches each rewards point to the fees point with the nearest height (within 6 blocks). For bucketed periods `avgSubsidy` can be off the exact schedule by a few thousand sats because of that averaging.
- `all` is 1.0 MB (about 190 KB gzipped).

##### Block series

`GET /v1/bitcoin/blocks/fees`, `/blocks/rewards`, `/blocks/fee-rates`, `/blocks/sizes`. Query: `period` (default `1y`).

For `24h` and `3d` every block is one point; for longer periods mempool.space averages blocks into buckets (`avgHeight` is the bucket's mean height). All share the envelope and `points` array, oldest first:

```json
{ "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mining/block-fees",
  "fetchedAt": 1797757719232, "stale": false, "period": "1m",
  "points": [ { "timestamp": 1795165879000, "avgHeight": 976715, "avgFees": 1075111.0 } ] }
```

| Route | Point fields |
| --- | --- |
| `blocks/fees` | `avgFees`: total fees per block, sats |
| `blocks/rewards` | `avgRewards`: subsidy + fees per block, sats (subsidy is 312,500,000 since the 2024 halving) |
| `blocks/fee-rates` | `p0 p10 p25 p50 p75 p90 p100`: fee-rate percentiles inside the block, sat/vB |
| `blocks/sizes` | `avgSize` bytes, `avgWeight` WU (joined from mempool's two parallel series) |

Ideas: fee share of miner revenue is already joined in [`blocks/revenue`](#get-v1bitcoinblocksrevenue); fee-rate bands as a percentile ribbon (`p10`–`p90`, `p50` line; `p100` is usually an outlier, keep it off the default view); block fullness = `avgWeight / 4e6`.

Sizes at `all`: fees 440 KB (92 KB gz), sizes 570 KB (114 KB gz). Prefer `1y` or shorter by default.

##### `GET /v1/bitcoin/blocks`

The 15 most recent blocks, newest first. No parameters.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/blocks", "fetchedAt": 1797757710913, "stale": false,
  "blocks": [
    { "height": 980906, "hash": "000000000000000000006839fce5e11d1009b7bf1dbdde7a183c778e5b12774b",
      "timestamp": 1797757565000, "txCount": 8024, "size": 1566651, "weight": 3994059,
      "difficulty": 134676186573113.9, "pool": { "slug": "antpool", "name": "AntPool" },
      "totalFees": 649766.0, "reward": 313149766.0, "medianFee": 0.2434, "avgFeeRate": 0.0,
      "feeRange": [0.2302, 0.2434, 0.2434, 0.2434, 0.2434, 0.2434, 46.0], "matchRate": 99.87 }
  ]
}
```

- `feeRange` is 7 values: min, p10, p25, p50, p75, p90, max (sat/vB).
- `pool` may be `null`. Link a block with `https://mempool.space/block/{hash}`.
- Coinbase data, merkle roots and nonces are dropped.

##### `GET /v1/bitcoin/fees`

Fee estimates and the mempool as projected blocks. No parameters.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space", "fetchedAt": 1797757712196, "stale": false,
  "recommended": { "fastest": 1.0, "halfHour": 0.5, "hour": 0.234, "economy": 0.2, "minimum": 0.1 },
  "projectedBlocks": [
    { "blockSize": 1890119.0, "blockVsize": 997887.5, "txCount": 6366, "totalFees": 492952.0,
      "medianFee": 0.236, "feeRange": [0.234, 0.236, 0.236, 0.236, 0.2363, 0.2363, 16.09] }
  ]
}
```

- `recommended` is sat/vB with up to 3 decimals (sub-1 sat/vB rates are common now). `fastest` = next block, `halfHour` ≈ 3 blocks, `hour` ≈ 6 blocks.
- `projectedBlocks` (up to 8) is how the current mempool would be mined; the last entry aggregates everything beyond. `blockVsize` near 1,000,000 means full.

##### `GET /v1/bitcoin/mempool`

Current backlog. No parameters.

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space", "fetchedAt": 1797757710967, "stale": false,
  "count": 102540, "vsize": 38886503, "totalFee": 5545717.0,
  "feeHistogram": [[2.677966, 50020.0], [1.7083057, 54118.0]]
}
```

- `feeHistogram` is `[sat/vB, vbytes]`, highest fee rate first. Bands are ~50 kvB each, not fixed fee levels. Cumulative vsize down the list gives "how many MvB are ahead of fee rate X"; ÷ 1,000,000 ≈ blocks of backlog.

##### `GET /v1/bitcoin/mempool/history`

Mempool over time. Query: `period` (default `24h`), `buckets` (`true`/`false`, default `false`).

```json
{
  "source": "mempool.space", "sourceUrl": "https://mempool.space/graphs/mempool",
  "fetchedAt": 1797757721920, "stale": false, "period": "2h",
  "feeLevels": [0, 1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 30, "…", 2000],
  "points": [
    { "timestamp": 1797750507000, "count": 112873.0, "vsize": 40295550.0, "vbytesPerSecond": 1015.0,
      "minFee": 0.1, "totalFee": 6047633.0,
      "vsizes": [40053787.0, 178647.0, 28636.0, "… 39 values"] }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `count` | Unconfirmed transactions (averaged for long periods, hence decimals) |
| `vsize` | Total mempool size, vB (computed by Ferris as the sum of the buckets) |
| `vbytesPerSecond` | Inflow rate, vB/s ("Transactions per second" chart on mempool.space) |
| `minFee` | Minimum fee rate the node accepts, sat/vB |
| `totalFee` | Sum of fees in the mempool, sats. Only on `2h` and `24h`. |
| `vsizes` | Only with `buckets=true`: vB per fee bucket, 39 entries aligned with `feeLevels` |
| `feeLevels` | Only with `buckets=true`: lower bound (sat/vB) of each bucket; bucket `i` covers `[feeLevels[i], feeLevels[i+1])`, the last one is open-ended |

- Without `buckets`, one line chart per field. With `buckets`, a stacked area by fee level like mempool.space's mempool graph. Older rows that lacked the lowest buckets are zero-padded at the front, as mempool.space's own frontend does.
- Point spacing: `2h` and `24h` are one per minute (≈ 140 / ≈ 1,440 points); longer periods are averaged.
- `buckets=true` roughly triples the size: `24h` is 200 KB (33 KB gz) plain, 550 KB (95 KB gz) with buckets; `all` with buckets is 2.7 MB (750 KB gz). Use buckets only for the stacked chart.

#### Choosing routes for common widgets

| Widget | Calls | Refresh |
| --- | --- | --- |
| Network status card / header strip | `overview` | every 30 s |
| Next difficulty adjustment gauge | `difficulty-adjustment` (or `overview.difficultyAdjustment`) | every 60 s |
| Difficulty history | `difficulty-adjustments?period=…` | on open |
| Hashrate & difficulty chart | `hashrate?period=…` | on open / every 10 min |
| Mining pool pie + table | `mining/pools?period=1w` | every 10 min |
| Pool detail page | `mining/pool/{slug}` | on open |
| Miner revenue tiles | `mining/rewards` | every 10 min |
| Fees vs. subsidy chart | `blocks/revenue?period=…` | on open |
| Pool dominance over time | `mining/dominance?period=1y` | on open |
| Fee market panel | `fees` + `mempool` | every 30 s |
| Recent blocks ticker | `blocks` | every 30 s (new block ≈ 10 min) |
| Mempool graph | `mempool/history?period=24h&buckets=true` | every 60 s for 2h/24h, on open otherwise |
| Fee pressure | `blocks/fee-rates`, `blocks/fees` | on open |

Pause polling when the tab is hidden (`document.visibilityState`).

#### For backend consumers

- Same routes, same JSON; no auth. Respect `Cache-Control` and `Retry-After`.
- Do not hammer: all callers share one budget of 60 upstream calls per minute. A cold sweep of every route at every period is about 80 upstream calls, so a warm-up script should pace itself (one request per second is safe).
- Rely on `fetchedAt`, not your receive time, for "as of" labels.

### Ethos accounts of a coin

`GET /v1/ethos/tokens/{symbol}` has the accounts behind a coin with their score and reviews at [Ethos](https://app.ethos.network): the project's first, then its founders'. `symbol` ignores case and units (`hype`, `1000PEPE`, `kPEPE`). Query: `marketId`, a market of the catalog; the coin it is of wins over `symbol`, so a stock never finds the people of a coin with its ticker.

```json
{
  "source": "ethos", "sourceUrl": "https://app.ethos.network",
  "fetchedAt": 1798344000000, "stale": false,
  "symbol": "HYPE", "geckoId": "hyperliquid",
  "accounts": [
    { "role": "founder", "roleName": "Co-founder", "name": "Jeff Yan", "checkedOn": "2026-12-27", "marketId": 13,
      "user": { "userkey": "service:x.com:1622260212798291972", "username": "chameleon_jeff", "score": 1997,
                "level": "reputable", "reviews": { "positive": 109, "neutral": 1, "negative": 0 } } }
  ]
}
```

- Which accounts a coin has is written in `src/data/coins.json`, by numeric X id. `checkedOn` is the day somebody confirmed it. A new one needs a page of the project's own that names the person and links the account.
- `user` has the members of `/v1/ethos/users`, and is `null` when Ethos did not answer for that account. A score alone says little: look at the reviews.
- `marketId` in an account is the trust market about it.
- Errors: `404 TOKEN_NOT_MAPPED` for a coin without accounts here, also for a ticker that is both a coin and a stock when no `marketId` says which.

### Ethos markets and users

[Ethos](https://app.ethos.network) scores people by the reviews and vouches others give them, and has markets on whether someone is trusted. Every reply has `source`, `sourceUrl`, `fetchedAt` and `stale`; amounts and prices are in WHUF, and a field Ethos does not send is `null`. `{id}` is a market's number, `{userkey}` one of Ethos' keys, such as `profileId:13` or `service:x.com:username:<name>`.

| Route | Answers | Query |
|---|---|---|
| `GET /v1/ethos/overview` | `prices` of WHUF and ETH in dollars, all `markets` added up, `users` and `scoreDistribution` by level | – |
| `GET /v1/ethos/markets` | `whufUsd`, `summary`, `total` and `markets` with `subject`, both prices, `backing`, `volume24h`, `priceChange24h` | `sort` (`volume24h`, `volumeTotal`, `backing`, `priceChange24h`, `trustPrice`, `createdAt`, `score`), `order`, `search`, `limit` (1 to 1,000, default 100) |
| `GET /v1/ethos/markets/{id}` | one `market`, also with `holderCount` | – |
| `GET /v1/ethos/markets/{id}/candles` | `candles`, laid out as in `fetchOHLCV` with the volume `null` | `interval` (`1m`, `5m`, `15m`, `1h`, `1d`, `1w`, `1mo`, `1y`; default `1h`), `side` (`trust`, `distrust`), `since`, `until` |
| `GET /v1/ethos/markets/{id}/trades` | `trades` and `nextCursor` | `trader` (an address), `cursor`, `limit` (1 to 100, default 50) |
| `GET /v1/ethos/markets/{id}/holders` | `holders` with their `side` and `shares`, and `nextCursor` | `side`, `cursor`, `limit` (as above) |
| `GET /v1/ethos/trades` | the `trades` of all markets, and `nextCursor` | `minScore` (of the trader), `cursor`, `limit` (as above) |
| `GET /v1/ethos/leaderboard` | `rows` with `rank`, `user`, `pnl`, `pnlPercent` and `trades` | `direction` (`winners`, `losers`), `metric` (`realized`, `unrealized`), `window` (`1d`, `1w`, `1m`, `all`), `limit` (1 to 20, default 10) |
| `GET /v1/ethos/users` | `total` and `users` with `score`, `level`, `reviews` and `marketId` | `search` (2 to 100 characters, required), `limit` (1 to 50, default 20) |
| `GET /v1/ethos/users/{userkey}` | one `user` in full, and the `market` about it or `null` | – |
| `GET /v1/ethos/users/{userkey}/score-history` | `points` of `[ms, score]` | `duration` (`1d`, `7d`, `30d`, `90d`, `6m`, `1y`, `all`; default `30d`) |
| `GET /v1/ethos/raw/{path}` | Ethos' own JSON for its public read endpoints, unchanged; its age is in the headers `x-ethos-fetched-at` and `x-ethos-stale` | passed on |

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, `404 NOT_FOUND`, `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED`, `503 SOURCE_OFF`.

### Fear & Greed Index

The [alternative.me Crypto Fear & Greed Index](https://alternative.me/crypto/fear-and-greed-index/): one value per UTC day from 0 (extreme fear) to 100 (extreme greed), with full daily history since 2018-02-01 (about 3,200 points). The frontend calls Ferris, never alternative.me.

The upstream is the free API (`https://api.alternative.me/fng/?limit=0`, no key). The whole history is fetched in one request and cached in memory for 1 hour (`FEAR_GREED_CACHE_TTL_SECONDS`), or until shortly after the next daily value upstream announces, whichever comes first. Concurrent callers share one refresh, which normally completes even if they disconnect. A request that finds the cached history expired waits up to 250 ms for the refresh; if alternative.me is slower, that history is served with `stale: true` while the refresh continues, as long as it is less than 10 hours old (10 cache periods). When a refresh fails, the last good value is served with `stale: true` for up to 48 hours; a failed refresh is not retried for 30 seconds (or the upstream `Retry-After`, capped at 10 minutes). Responses carry `Cache-Control: public, max-age=300`, or `no-cache` when `stale` is `true`.

**Attribution is required.** alternative.me allows commercial use only when the source is credited right next to the displayed data. Render `source` and link `sourceUrl` beside the gauge or chart.

#### `GET /v1/fear-greed`

| Parameter | Meaning |
|---|---|
| `days` | Newest daily points to return in `history`. `0` returns no history (gauge only). Absent returns all. |
| `since` | Earliest point to return, milliseconds since the epoch, inclusive. Combines with `days`. |

```bash
curl 'http://127.0.0.1:8787/v1/fear-greed?days=3'
```

```json
{
  "source": "alternative.me",
  "sourceUrl": "https://alternative.me/crypto/fear-and-greed-index/",
  "fetchedAt": 1797757000000,
  "stale": false,
  "current": { "timestamp": 1797724800000, "value": 13, "classification": "Extreme Fear" },
  "yesterday": { "timestamp": 1797638400000, "value": 12, "classification": "Extreme Fear" },
  "lastWeek": { "timestamp": 1797120000000, "value": 7, "classification": "Extreme Fear" },
  "lastMonth": { "timestamp": 1795132800000, "value": 12, "classification": "Extreme Fear" },
  "nextUpdateAt": 1797811200000,
  "total": 3241,
  "history": [[1797552000000, 10], [1797638400000, 12], [1797724800000, 13]]
}
```

- `history` points are `[timestampMs, value]`, UTC midnights, oldest first. Upstream has a few skipped days (2018-04-14..16, 2024-10-26); they are not filled.
- `total` is the full history length before `days` or `since` cut it.
- `yesterday`, `lastWeek`, `lastMonth` are the readings 1, 7 and 30 days before `current` (or the nearest older one across a gap); `null` when the history does not reach back that far.
- `classification` is upstream's label: `Extreme Fear` (0–25), `Fear` (26–46), `Neutral` (47–54), `Greed` (55–75), `Extreme Greed` (76–100).
- `nextUpdateAt` is when alternative.me says the next daily value will be published; `null` if it did not say.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR` (unknown or malformed parameter), `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED`.

### Hyperliquid traders and vaults

Who earns on [Hyperliquid](https://app.hyperliquid.xyz/leaderboard): about 49,000 wallets of its leaderboard and 9,500 vaults, from the two files behind its own pages (40 MB and 14 MB). Ferris downloads a file when somebody asks and its rows are older than 30 minutes, one file at a time, and keeps the served fields in memory. Hyperliquid rewrites the files about once an hour. An expired table is served with `stale: true` while a new one downloads, and for up to 6 hours if that fails. The files cost nothing of Hyperliquid's request weight.

Ratios are fractions: `0.0127` is 1.27%. Amounts are US dollars, addresses lower case, and `null` is unknown. Names are chosen by the wallets and vaults themselves and prove nothing; characters that are invisible or turn text around are removed.

#### `GET /v1/hyperliquid/traders`

| Parameter | Meaning |
|---|---|
| `period` | `day`, `week`, `month` (default) or `allTime`, for `pnl`, `roi` and `volume` |
| `sort` | `pnl` (default), `roi`, `volume` or `accountValue`. Unknown values come last in either order |
| `order` | `desc` (default) or `asc` |
| `minAccountValue` | Least account value |
| `search` | Text contained in the name or address. Case-insensitive |
| `holders` | `1` adds wallets that only hold; default `0` |
| `limit` | 1 to 1,000, default 500 |

```bash
curl 'http://127.0.0.1:8787/v1/hyperliquid/traders?limit=5'
```

```json
{
  "source": "hyperliquid",
  "sourceUrl": "https://app.hyperliquid.xyz/leaderboard",
  "fetchedAt": 1798364400000,
  "stale": false,
  "period": "month",
  "total": 18134,
  "holdersLeftOut": 30736,
  "traders": [
    {
      "address": "0x87f9cd15f5050a9283b8896300f7c8cf69ece2cf", "name": null,
      "accountValue": 98384898.97, "pnl": 21180928.26, "roi": 0.1321210519, "volume": 21396021233.29
    }
  ]
}
```

`total` counts the matches before `limit`. A wallet that traded nothing in the period, or whose profit or loss is larger than everything it traded in it, did not make it by trading but by holding coins. Such wallets are left out, and `holdersLeftOut` says how many would have matched. With `holders=1` they are in the list and the count is 0. A search for a whole address finds the wallet in any case.

#### `GET /v1/hyperliquid/vaults`

`period`, `order`, `search` and `limit` as above, `sort` by `tvl` (default), `apr`, `pnl` or `createdAt`, `minTvl`, and `closed=true` to add closed vaults. Rows have `address`, `name`, `leader`, `relationship` (`normal`, `parent` or `child`), `tvl`, `apr`, `pnl`, `createdAt` and `closed`. Children, such as the strategies of HLP, appear only when `search` finds them, because their money is part of the parent's `tvl`.

#### `GET /v1/hyperliquid/names`

Every name of an open vault or a wallet, about 4,500, as rows of `[address, name, kind]` with the kind `vault` or `wallet`. Names are cut at 40 characters. `fetchedAt` is the older of the two files'. If one of them cannot be had, the names of the other are the answer, with `stale: true`. No parameters.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, and `503 SOURCE_OFF` if `SOURCES_OFF` names `hyperliquid`.

### Series

Published figures over time, from many sources in one shape. Nothing is asked before somebody looks; a reply of a source (a dataset, which can hold many series) is then kept for as long as the source needs to change, and served with `stale: true` for up to 48 hours (weekly figures 8 days) while the source fails.

| Series | Source | Kept |
|---|---|---|
| `protocol.{slug}.tvl`, any DefiLlama slug | DefiLlama | as [`/v1/defillama/protocol/{slug}`](#get-v1defillamaprotocolslug) |
| `fees`, `revenue`, `holders-revenue` as `asset.{coin}.…` and `protocol.{slug}.…`, dollars a day | DefiLlama | 1 h |
| `perp-dex.open-interest`; `perp-dex.{slug}.` with `open-interest`, `open-interest-share`, the 20 largest venues listed, any other by its slug; `asset.{coin}.perp-dex-share` over all venues of the coin. Perpetuals only, each contract counted once | DefiLlama | 1 h |
| `dex.volume`, `launchpad.volume`, `launchpad.fees`: all of a kind together, dollars a day; `protocol.{slug}.volume` | DefiLlama | 6 h; one protocol 1 h |
| `asset.{coin}.market-cap`, one year | CoinGecko, a request every 15 s | 12 h |
| `asset.{coin}.exchange-spot-volume`, `….exchange-futures-volume` for BNB, OKB, BGB, GT, KCS and CRO: dollars a day on the token's exchange, one year | CoinGecko, as above | 12 h |
| `asset.{coin}.exchange-volume-share` for the same six: spot and futures of six exchanges together. The first request after a start answers 503 for about three minutes, until all twelve volumes are there | computed | 1 min |
| `asset.{coin}.cap-to-fees`, `asset.{coin}.cap-to-revenue`: market cap by a year's fees or revenue at the pace of the 30 full days before | computed | 1 min |
| `stablecoins.supply`, `stablecoins.` with `usdt.supply`, `usdc.supply`, `chain.{name}.supply` for `ethereum`, `tron`, `solana`, `bsc`, `base`, `arbitrum`, `hyperliquid`. Dollar coins only | DefiLlama | 1 h |
| `market.fear-greed` | alternative.me | as [`/v1/fear-greed`](#fear--greed-index) |
| `asset.btc.` with `hashrate`, `difficulty`, `block-reward`, `block-fees` | mempool.space | 1 h |
| `asset.btc.coinbase-premium`, and of `eth` and `sol`: how far Coinbase's dollar price is above Binance's in USDT, at Coinbase's price of USDT, in basis points; since 2021-05-04, today with the prices of now | Coinbase, Binance | 5 min; days before the last 300 for 24 h |
| `asset.btc.korea-premium`, and of `eth` and `xrp`: how far Upbit's price in won is above Binance's in USDT at the exchange rate, since 2017; `asset.usdt.korea-premium`: the same of a USDT against the dollar, since 2024-06-07. `facts` has the rate and its day: there is none at weekends | Upbit, Binance, Frankfurter | 5 min; days before the last 200 for 24 h |
| `asset.btc.` with `realized-price` (what all holders paid on average), `short-term-cost` (those of the last 155 days), `mvrv`; daily since 2011. `asset.eth.mvrv` is from Coin Metrics | Explore21 | 6 h |
| `market.open-interest`, `exchange.{id}.open-interest`; for coins that had $10M open since the start `asset.{coin}.` with `open-interest`, `open-interest-share`, `funding`. Hourly | the [recorder](#recorder); without it they are not listed | 1 min |
| `market.breadth-above-50d.{exchange}`, `market.breadth-above-200d.{exchange}`, `market.breadth-up.{exchange}` for `binance`, `bybit` and `hyperliquid`: the share of its coins that closed above the average of their last 50 or 200 daily closes, or higher than the day before. A coin counts once, on days with every close it needs; a day with fewer than 30 coins has no point, nor has the newest one until nine tenths of the coins are in. No stocks, indexes or commodities. Coins delisted before recording began are missing. `503` with `Retry-After` until the first closes are loaded | the [recorder](#recorder)'s daily closes; without it they are not listed | 5 min |

A source named in `SOURCES_OFF` is left out, and so is every figure computed from it.

#### `GET /v1/series`

The catalog. No request leaves for it, except for DefiLlama's lists when `search` is set: of all protocols (30 minutes) and of those with fees or revenue (6 hours).

| Parameter | Meaning |
|---|---|
| `search` | Words that each have to be in the name, the id or the group. The only way to find `protocol.…`: there are thousands. |
| `marketId` | A market of a catalog: only series of the coin it is of. Wins over `asset`. Tells a coin from a stock of the same ticker. |
| `asset` | The same for a typed symbol: `HYPE`, `KPEPE`, `XYZ-MSTR`. |
| `group` | One heading, such as `Sentiment`. |
| `limit` | 1 to 1,000, default 500. `total` counts all that match. |

`asset` in the reply is the coin that was understood, else `null`. `pattern` is the id with `*` for its coin. `unit` is `price`, `usd`, `coins`, `percent` (a fraction: 0.58 is 58%), `yield` (percent as published), `bp`, `ratio`, `index`, `count` or `hashrate`.

#### `GET /v1/series/{id}`

One series, oldest point first, `[ms, value]` at the start of its UTC period. `since` (ms, inclusive) cuts it; `total` counts the points before the cut. A missing period is left out, never 0. The day that is still running is left out of a flow (`shape`), such as revenue; a level has it and says `partial: true`. `parts` is what the latest value is made of, largest first. Show `credit`, linked to `sourceUrl`. A coin may be spelled any way: `asset.KPEPE.fees` answers as `asset.pepe.fees`.

```bash
curl 'http://127.0.0.1:8787/v1/series/market.fear-greed?since=1797638400000'
```

#### `GET /v1/series/latest`

The newest values of `ids` (1 to 40, comma-separated), each with the one before (`previous`) and the last one at or before `ago` days earlier (up to 5 numbers from 1 to 3,650). One that fails has `null` values and the code in `error`; the reply is a 200 all the same.

Errors: `404 SERIES_NOT_FOUND`, also for a series that has never been anything but zero; `400 VALIDATION_ERROR`; `422 INVALID_EXCHANGE`; `503 UPSTREAM_RATE_LIMITED` with `Retry-After`, also when a source takes longer than 30 seconds (it goes on, ask again); `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`.

### Options

Options of [Deribit](https://docs.deribit.com/), [Bybit](https://bybit-exchange.github.io/docs/v5/market/tickers) and [Binance](https://developers.binance.com/docs/derivatives/option/market-data) in one shape, over their public HTTP APIs without a key. Nothing is asked before somebody looks. A chain is then kept for 30 seconds, Binance's open interest for 5 minutes, the lists and volatility for an hour. While a venue fails, the last chain is served with `stale: true` for up to 10 minutes, a list or volatility for up to 48 hours. A venue that answers 429 or 418 is not asked for anything here until the time it names, or a minute, has passed; after a 403, Bybit's ban of the address, for at least 10 minutes. No answer waits longer than 5 seconds for a venue's list, or for Binance's index or open interest: it has the last one then, or `null`, and the reading goes on for the next request.

The same on every venue: volatility in percent (58.44), prices in dollars per coin (USDT and USDC count as dollars, `quote` says which), open interest and volume in coins, greeks per coin with gamma for $1, vega for a point of volatility and theta for a day. What a venue does not say, and a quote nobody makes, is `null`.

- **Deribit** sends no greeks and no volatility of bid and ask. Both are computed with Black-76 on its mark volatility and forward, rate 0, a year of 365 days. Its open interest is 8 hours old by its own documentation. `BTC` settles in coins, `BTC_USDC` is a chain of its own.
- **Bybit** also has options on stocks. They expire when New York closes, the others at 08:00 UTC.
- **Binance** quotes a contract, which can be 100 XRP or 1,000 DOGE; prices and volume are converted. Its volume is that of the 24 hours before a contract's last trade: with no trade for 24 hours it is 0 here, and `null` where it reaches back further than 24 hours from now. It has no forward, so that is the median over the five strikes nearest the index of what call and put say.

#### `GET /v1/options`

What each venue has options on. `underlyings` is `null` for a venue whose list could not be read, or not within 5 seconds; the others still answer.

#### `GET /v1/options/{venue}/{underlying}`

`venue` is `deribit`, `bybit` or `binance`, `underlying` an `id` from the list. `contracts=false` leaves out `columns` and `contracts`.

```bash
curl 'http://127.0.0.1:8787/v1/options/deribit/BTC?contracts=false'
```

```json
{
  "source": "Deribit",
  "sourceUrl": "https://www.deribit.com",
  "fetchedAt": 1798367474471,
  "stale": false,
  "venue": "deribit",
  "underlying": "BTC",
  "coin": "BTC",
  "settle": "BTC",
  "quote": "USD",
  "indexPrice": 49827.36,
  "openInterestAt": 1798338674471,
  "expiries": [
    {
      "expiry": 1801209600000,
      "days": 32.89,
      "forward": 49964.19,
      "atmIv": 57.79,
      "call25Iv": 54.85,
      "put25Iv": 62.64,
      "riskReversal25": -7.79,
      "butterfly25": 0.96,
      "range1Sd": [42007, 59429],
      "maxPain": 52000,
      "callOpenInterest": 46151.2,
      "putOpenInterest": 38160.8,
      "volume24h": 273.6
    }
  ]
}
```

- `atmIv` is the volatility at the forward, `call25Iv` and `put25Iv` that of the options with a delta of 0.25 and -0.25, each on a line between the nearest strikes, from options out of the money. `null` where the strikes don't reach. `riskReversal25` is call minus put, `butterfly25` their mean minus `atmIv`, `range1Sd` one standard deviation around the forward.
- `maxPain` is the listed strike at which all open options of the expiry together pay the least, the lowest if several do; `null` if nothing is open.
- `contracts` are arrays in the order of `columns`, sorted by expiry, strike, then calls before puts. `bidIv` and `askIv` are `null` where no volatility gives the price, as below what exercising would pay.
- `volume24h` of an expiry is `null` when that of one of its contracts is not known.
- `stale` is also true when only Binance's index is an old one.
- `openInterestAt` is `null` when the open interest could not be read, and so are the figures made from it.

#### `GET /v1/volatility/{coin}`

For `BTC` and `ETH`: `history` has `[time, dvol, realized]` for each UTC day since 2021-03-24, oldest first, in yearly percent. `dvol` is the close of Deribit's volatility index, which looks 30 days ahead; the last day is still running. `realized` looks back: `√(365 / 30 × Σ r²) × 100` over the 30 daily log returns of the perpetual that end with the last closed day, `null` where one is missing. `days` (1 to 3,650) returns only the newest.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, also for an unknown venue; `404 UNDERLYING_NOT_FOUND`, also for a venue named in `SOURCES_OFF`; `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED` with `Retry-After`; volatility answers `503 SOURCE_OFF` when `SOURCES_OFF` names `deribit`.

### DEX pools

A coin's largest pools on decentralized exchanges, from [GeckoTerminal](https://www.geckoterminal.com), with the coin's contracts from CoinGecko. **Show the source with a link beside the data**; both ask for it.

#### `GET /v1/dex/pools/{symbol}`

| Parameter | Meaning |
|---|---|
| `marketId` | A market's id from `fetchMarkets`. It wins over the symbol, and a stock never finds the pools of a coin that is called the same. |
| `minLiquidity` | US dollars, default 10000. `0` also returns pools whose liquidity is unknown. |
| `limit` | 1 to 100, default 50. |

```json
{
  "source": "geckoterminal", "sourceUrl": "https://www.geckoterminal.com",
  "fetchedAt": 1798365253926, "stale": false,
  "symbol": "HYPE", "geckoId": "hyperliquid", "multiplier": 1.0,
  "chainsPending": [], "chainsFailed": [],
  "pools": [
    { "chain": "hyperevm", "address": "0x6c9a33e3b592c0d65b3ba59355d5be0d38259285", "dex": "project-x",
      "pair": "WHYPE/USDC", "feePercent": 0.05, "priceUsd": 69.03,
      "liquidityUsd": 13729302.1959, "volume24h": 10967591.2859759, "createdAt": 1758026880000,
      "url": "https://www.geckoterminal.com/hyperevm/pools/0x6c9a33e3b592c0d65b3ba59355d5be0d38259285" }
  ]
}
```

- Sorted by `liquidityUsd`, largest first: what both sides of the pool are worth, not what can be traded at the price. These are top pools from the 20 busiest of each chain, never all of them, so they have no total.
- `priceUsd` is what one coin costs, whichever side of the pool it is on. `multiplier` is how many coins one unit of the market is: 1000 for `kPEPE` and `1000PEPE`.
- A pool counts only if its other token is a known dollar coin, or a wrapped or staked major (`src/dex_pools/contracts.rs`). GeckoTerminal's busiest SOL pools include some that claim a billion dollars of a token somebody made up. Pools of three tokens are left out, because the third is not named.
- A coin is read on at most five chains, its home first. GeckoTerminal allows few requests, so they wait in one queue: four go at once, then one every 15 seconds. A reply waits 5 seconds and names the chains still queued in `chainsPending`; what was read of them before is among the pools. Ask again after 10 seconds. `chainsFailed` names chains that could not be read. `fetchedAt` is the oldest chain's, and `null` before the first is in.
- A chain's pools are kept for 5 minutes, or an hour where none holds $10,000. When a refresh fails, the last pools are served with `stale: true` for up to an hour.
- `null` means GeckoTerminal does not say: most often `feePercent`, where the pool's name has none.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, `404 TOKEN_NOT_MAPPED` (no contract is known, or the market is no coin's), `422 INVALID_EXCHANGE`, `502 UPSTREAM_REQUEST_FAILED`, `502 UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED`, and `503 SOURCE_OFF` when `SOURCES_OFF` names `geckoterminal` or `coingecko`.

### Market history

#### `GET /v1/market-history`

The past of one figure of one market. An exchange's own past is asked in pages that everybody shares; what it lacks comes from the [recorder](#recorder), where that is on. Without a recorder the exchanges' own past is served all the same.

| Parameter | Meaning |
|---|---|
| `exchange`, `marketId` | As `fetchMarkets` gives them. |
| `metric` | `funding`, `openInterest`, `premium`, `longShortAccounts`, `longShortTopAccounts`, `longShortTopPositions`, `marginPositions`, `liquidations`. |
| `interval` | `5m`, `15m`, `1h`, `4h` or `1d`. Required, except for `funding`, which refuses it. |
| `until` | ms, exclusive. Default: now. |
| `limit` | 1 to 1,500, default 500. |

```json
{
  "source": "bybit", "sourceUrl": "https://www.bybit.com", "fetchedAt": 1798359733810, "stale": false,
  "exchange": "bybit", "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"BTCUSDT\"]",
  "metric": "openInterest", "interval": "1h", "method": null,
  "availableFrom": 1596412800000, "partial": false, "note": null,
  "segments": [{"from": 1798351200000, "until": 1798358400000, "by": "venue"},
               {"from": 1798358400000, "until": 1798362000000, "by": "recorder"}],
  "columns": ["time", "amount", "value"],
  "points": [[1798351200000, 35870.902, null], [1798354800000, 35682.767, null], [1798358400000, 35625.8, null]],
  "older": 1798351200000
}
```

- Points are oldest first, one per time. **`time` is the start of a bucket and the value the last one in it,** as the close of a candle. A snapshot an exchange takes at 13:00 is therefore the point of 12:00 at `1h`. A bucket nothing is known of is left out.
- `older` is the `until` of the next page back, `null` at the beginning. A page can hold fewer points than `limit`, or none, and still have an `older`: one request reads at most four pages of the exchange.
- `segments` say where each stretch comes from: `venue` or `recorder`. A bucket never mixes the two, and the exchange's own value wins.
- `availableFrom` is the earliest known time, `null` if it is not known. `stale` is true when an exchange did not answer and an older page is served.

| `metric` | `columns` after `time` | Meaning |
|---|---|---|
| `funding` | `ratePercent`, `intervalMs`, `annualizedPercent` | What was settled at that time, percent of the position, positive when longs pay. The interval is the time since the settlement before, `null` for the first one; the rate a year is simple. |
| `openInterest` | `amount`, `value` | One side, in the base, and in the quote. An exchange that gives only one of them leaves the other `null`. |
| `premium` | `premiumPercent` | `method` says over what: `mark` is the mark price over the index, as in the statistics; `markOverSpot` the mark over the spot price (Bitfinex, Phoenix); `impact` the price of a larger order over the oracle's, averaged over the hour (Hyperliquid). |
| `longShortAccounts`, `longShortTopAccounts`, `longShortTopPositions` | `longPercent` | The share that is long; short is 100 less it. Of all accounts, of the exchange's top accounts, and of the positions of those. |
| `marginPositions` | `long`, `short` | Open on margin in a spot pair, in the base. |
| `liquidations` | `long`, `short`, `total`, `count` | What was closed by force in the bucket, in the quote: longs, shorts, both. Read from what [`GET /v1/liquidations`](#get-v1liquidations) stores: Binance USD-M and Bybit since the recorder's first day, Bitfinex since 2019-07-28, Nado since 2025-11-17 (at `5m` and `15m` since the recorder's first day). A bucket without liquidations is 0. One in which the recorder was not reading is `null`, or has what was seen in the rest of it and makes `partial` true. `partial` is always true for Binance, which leaves some out. `long`, `short` and `count` are `null` on Nado. |

| Exchange | Funding since | Open interest | Premium |
|---|---|---|---|
| Binance | 2019-09-10 | 30 days, then the recorder; COIN-M: the recorder only | candles since 2019-12-23 |
| Bybit | 2018-11-14 | since 2020-08-03 | candles since 2018-11-14; a dated future over its perpetual's index |
| Hyperliquid | 2023-05-12 | the recorder | since 2023-05-12, `1h` and longer |
| Lighter | 2025-01-17 | the recorder | the recorder |
| Aster | 2021-08-27 | the recorder | candles since 2021-08-27; the running bucket from the recorder |
| Extended | 2025-07-18 | since 2025-07-30 at `1h`, `4h`, `1d`; finer: the recorder | candles since 2024-07-26 |
| Apex | 2024-07-22 | the recorder | the recorder |
| Bitfinex | 2019-08-22 | since 2019-08-22, 12 days a request | the same |
| KuCoin | 2020-03-30 | 7 days, `1d` 88 days, then the recorder | the recorder |
| Nado | the recorder | since 2025-11-17 | the recorder |
| Phoenix | 2025-11-18 | since 2025-11-18 | since 2025-11-18 |
| TxFlow | the recorder | the recorder | the recorder |
| Variational | the recorder | the recorder | none |

| Exchange | Long/short ratios | Margin positions |
|---|---|---|
| Binance | all three: 30 days, then what the recorder's job `ratios` kept. COIN-M counts all contracts of a pair together | none |
| Bybit | all accounts, since 2020-08-04; none for its contracts in USDC | none |
| Bitfinex | none | spot pairs: `1h` and longer since 2021-02-22, `5m` and `15m` since 2016-11-06, 20 days a request |

The others publish neither and answer `501`. A market begins later where it was listed later. Nado, Variational and TxFlow publish no settled rates: theirs are the rates the recorder saw in the ten minutes before each settlement, and `note` says so. Those of Variational and TxFlow are read from the table the job `funding` of the [recorder](#recorder) fills, each with the interval the market had then; without that job they are empty and `stale`. Variational's swaps (`…-SWAP`) answer `501`: they pay at 17:00 New York time from Monday to Friday, and Ferris stores no payments of them. Bybit's `singleOpenInterest` is exactly half of its `openInterest` in the whole past since August 2020, so there is no jump in it. Binance's own history of COIN-M counts 4 to 13% more contracts than its live figure of the same market, which is why it is not used.

A page whose last bucket has ended is kept for 24 hours, the newest one until its next bucket, 60 seconds at least, and only 60 seconds if it holds the running bucket; at most 2,000 pages in all. Each exchange gets at most a fifth of its published limit from this route. Binance's `/futures/data` shares the budget of the recorder, and Hyperliquid's requests are refused only while all of `HYPERLIQUID_WEIGHT` is spent. A refusal by Ferris's own limits is not kept: the next request tries again.

Errors are `{code, message}`: `400 VALIDATION_ERROR` and `BAD_SYMBOL`, `422 INVALID_EXCHANGE`, `501 UNSUPPORTED_FEATURE` with one sentence when neither the exchange nor the recorder will have it (also for an exchange named in `SOURCES_OFF`), `502 UPSTREAM_REQUEST_FAILED` and `UPSTREAM_DATA_INVALID`, `503 UPSTREAM_RATE_LIMITED` with `Retry-After`, and `503 RECORDER_OFF` where only the recorder has it.

`GET /v1/capabilities` lists the same for each exchange under `history`, by metric: `{state, reason, from, intervals, products}`. `from` is the earliest time of the exchange or the recorder, not of a market. `intervals` has only those that are really filled and is empty for `funding`.

#### `GET /v1/contract`

The terms of one market: smallest order, funding, leverage tiers with their maintenance margin, what its index is made of, the insurance fund. Query: `exchange` and `marketId`, both required, as `fetchMarkets` gives them. Kept for 10 minutes per market, for one minute when a part failed or is an old one. At most three requests to the exchange per market.

```json
{
  "source": "hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz/trade/BTC", "fetchedAt": 1798368305171, "stale": false,
  "exchange": "hyperliquid", "marketId": "[\"hyperliquid\",\"perp\",null,\"\",\"BTC\"]", "assetClass": "crypto",
  "tickSize": null, "minOrderSize": null, "contractSize": 1.0, "contractUnit": "base",
  "fundingIntervalMs": 3600000, "fundingCap": 0.005, "listedAt": null, "delistsAt": null,
  "tiers": [
    {"from": 0.0, "to": 150000000.0, "maxLeverage": 40.0, "initialRate": 0.025, "maintenanceRate": 0.0125, "deduction": 0.0},
    {"from": 150000000.0, "to": null, "maxLeverage": 20.0, "initialRate": 0.05, "maintenanceRate": 0.025, "deduction": 1875000.0}
  ],
  "tierUnit": "quote", "tierBy": "value", "liquidationFeeRate": null,
  "index": null, "insuranceFund": null, "failed": [], "reasons": {}
}
```

- **Rates are fractions here:** `0.0125` is 1.25%. `fundingCap` is a fraction per funding interval.
- `contractUnit` is what `contractSize` counts: `base`, or `quote` where the margin is in the coin (Bybit's BTCUSD is 1 USD). `minOrderSize` is in contracts. Hyperliquid's `tickSize` is `null`, because its prices have five significant digits.
- `from` and `to` are position values in the quote (`tierUnit` `quote`) or sizes in the base (`base`: inverse contracts, Bitfinex, Phoenix). `to` is `null` when a tier has no end. A last tier with an end is where the exchange's table stops: beyond it nothing is known.
- The maintenance margin of a position of value `N` is `N × maintenanceRate − deduction`. On Hyperliquid and Bybit each part of a position pays the rate of its own tier, which the deduction accounts for. The others charge the whole position the rate of the tier it is in, and the deduction is 0.
- `tierBy` says which value of a position picks its tier: `value` at the price asked about, `entry` when it was opened (KuCoin). `null` without `tiers`. `liquidationFeeRate` is what the exchange adds to the maintenance rate in its own formula of the liquidation price: 0.0006 on KuCoin, `null` where it adds none or does not say.
- `fetchedAt` is the time of the oldest thing in the answer: the market's row in the catalog, a list all markets share, or a part from before. `stale` is true when one of them is older than it should be. A part that cannot be read keeps its last value for up to 6 hours; only then, or if there is none, is it `null` and named in `failed`.
- `index` is a list of `{exchange, symbol, weight}`; KuCoin only names the exchanges. `insuranceFund` covers the exchange or a pool of markets, not this one.
- `null` means nobody publishes it, unless the part is named in `failed`: then a request failed. `reasons` says more about some of them, by the name of the part, and why the `tiers` of Bitfinex and Extended end where they do. Spot markets have only what the catalog has.

| Exchange | Tiers | Index | Insurance fund | Funding cap |
|---|---|---|---|---|
| Hyperliquid | from `meta`; maintenance is half the initial rate | | | 0.5% an hour, not on builders' exchanges |
| Binance | only for an account's key | with weights | USD-M | where Binance changed it |
| Bybit | yes | with weights | yes | yes |
| KuCoin | for isolated margin; `null` for coin-margined contracts, whose limits have no documented unit | names | yes | yes |
| Aster | only for an account's key | with weights | | yes |
| Extended | yes; maintenance is half the initial rate | | | yes |
| Lighter, Nado | one tier | | Nado | yes |
| Apex | yes | | | yes |
| Bitfinex | the first; how the rates rise after it is not documented | | | yes |
| Phoenix | yes | | | yes |
| TxFlow | `null`: it does not say what the limits are measured in | | | |
| Variational | only as a page of text | | | 2% an hour |

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR`, `404 BAD_SYMBOL` for a market the exchange does not have, `422 INVALID_EXCHANGE`, `503 SOURCE_OFF`, and `502` or `503` when the exchange's list of markets cannot be read.

#### `GET /v1/funding-summary/{exchange}`

What every perpetual of an exchange paid, read from the table the job `funding` of the [recorder](#recorder) fills. No parameters. Kept for 5 minutes; no exchange is asked.

```json
{
  "source": "hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz", "fetchedAt": 1798344600000, "stale": false,
  "by": "venue", "complete": true, "since": 1790481600033,
  "columns": ["marketId", "firstTime", "lastTime", "lastRatePercent", "intervalMs",
              "paid7dPercent", "paid30dPercent", "paid90dPercent", "percentile90d"],
  "rows": [["[\"hyperliquid\",\"perp\",null,\"\",\"BTC\"]", 1790568000033, 1798344000017, 0.00125, 3600000, 0.142, 0.655, 1.93, 41.7]]
}
```

- One row for each perpetual the recorder saw in the last 24 hours. A market without a settlement yet has `null` in every column.
- `paid…Percent` is the sum of the settled rates of the 7, 30 and 90 days up to the last settlement, in percent of the position. It is `null` when the market has less than the window, when settlements are missing in it, and when the last one is overdue.
- A dividend, which Binance settles a second after the regular rate of its stock perpetuals, counts as paid here and in the grid, and not as a settlement of its own: `lastRatePercent`, `intervalMs` and `percentile90d` are those of the last regular one.
- `percentile90d` is the share of the last 90 days' settlements at or below the last one, each restated per year first, because intervals change. `null` with less than 14 days.
- `by` is `venue` where the exchange publishes what was settled. Hyperliquid and Lighter settle every hour and are asked once a day: the hours since then are the rate the recorder saw just before each full hour, until the exchange's own take their place. `by` is `recorder` for Bitfinex, Nado, Variational and TxFlow, whose settlements are all such rates.
- `note` says what is left out, or is `null`: Variational's swaps pay by a calendar, and their rows are `null`.
- `since` is the oldest settlement held of any market: for `recorder`, the first one after recording began. `complete` is false until every market's 90 days have been fetched; one that failed five times in a row is tried again a day later. `fetchedAt` is when the exchange, or the recorder, was last read. `stale` is true when every market's last settlement is overdue.

#### `GET /v1/funding-grid/{exchange}`

What every perpetual paid per day or per 8 hours, in percent a year: the sum of the settled rates over the sum of the times they were for, so an hour's settlement weighs an eighth of one for eight hours. Kept for 5 minutes; no exchange is asked.

| Parameter | Meaning |
|---|---|
| `bucket` | `1d` (default) or `8h`. |
| `count` | 1 to 90 buckets, default 30. The last one is running. |

```json
{
  "source": "bybit", "sourceUrl": "https://www.bybit.com", "fetchedAt": 1798344600000, "stale": false,
  "by": "venue", "complete": true, "since": 1790481600000, "bucket": "1d",
  "times": [1798156800000, 1798243200000, 1798329600000],
  "markets": [{"marketId": "[\"bybit\",\"perp\",\"linear\",null,\"BTCUSDT\"]", "annualizedPercent": [10.95, 8.2, null]}]
}
```

A bucket holds the settlements from its start until the next one's, so the settlement of 00:00 belongs to the day that begins then. `null` where there was none. Both routes answer `422 INVALID_EXCHANGE`, `400 VALIDATION_ERROR`, `503 RECORDER_OFF` and `503 SOURCE_OFF`.

### Sectors

`GET /v1/sectors?exchange=bybit`

```json
{
  "exchange": "bybit", "listVersion": 2873410125, "fetchedAt": 1798344466107, "stale": false,
  "sectors": [{"id": "layer1", "name": "Layer 1"}, {"id": "defi", "name": "DeFi"},
    {"id": "ai", "name": "AI"}, {"id": "stocks", "name": "Stocks"}],
  "markets": {"[\"bybit\",\"perp\",\"linear\",null,\"CVXSTOCKUSDT\"]": "stocks"}
}
```

- `assetClass` decides first: `stock` and `preIpo` are in `stocks`, and only a `crypto` market is looked up by its coin in `src/data/coins.json`, where `sector` is kept by hand. Every other market is absent.
- The markets are the active ones of the catalog without `params`, on Binance also those of COIN-M and spot. Kept for 6 hours, Hyperliquid's for one.
- `listVersion` is a number that changes with every edit of the table.
- While Hyperliquid's categories cannot be read and none are known, its builder markets are absent, `stale` is `true`, and the next try is a minute later.
- Errors: `400 VALIDATION_ERROR`, `422 INVALID_EXCHANGE`, `502` when the catalog cannot be read.

### Recorder

Ferris can keep the past of every perpetual and dated future: open interest, mark price, index price, funding and 24h volume, one value a minute, in one SQLite file. It is off unless a setting names a folder; `GET /v1/recorder…` then answers `503 RECORDER_OFF`. Neither route asks an exchange for anything.

| Setting | Effect |
|---|---|
| `RECORDER_PATH=<folder>` | Records into this folder, which is made if it is missing. One process at a time: a second one logs an error and runs with the recorder off, and so does one that cannot write there. |
| `RECORDER_READ=<folder>` | Follows the recorder of another process on this machine. Writes nothing there, takes no lock and records no rounds. |
| both | Rounds, totals and markets come from `RECORDER_READ`. The jobs named in `RECORDER_JOBS` write their own tables to `RECORDER_PATH`. |
| `RECORDER_JOBS=<names>` | The jobs that may run, comma-separated (default: all): `rounds`, `past`, `funding`, `ratios`, `books`, `closes`, `liquidations`, `apps`, `network`. An unknown name stops the start. |

Each exchange has its place in the first 40 seconds of every minute. Its round takes what a viewer's statistics poll brought in the 45 seconds before, or else asks the exchange itself, as one poll does; it never counts as a viewer. Lighter and Hyperliquid send their values over a socket that stays open, so they cost no requests. Open interest on Binance and Aster comes from the sweep described under `/v1/fetchMarketStats`, which then runs all the time: 60 seconds apart for Binance's 80 largest markets, 5 minutes for the others. Binance COIN-M is asked every 5 minutes. A value is stored once, in the minute of the first round after it was received, so a figure that has not been read again leaves its minute empty. An exchange that refuses a request for its rate is asked half as often for an hour. A failed round leaves only that exchange's minute empty.

The folder holds `recorder.sqlite`, `recorder.lock`, one log for each day that is not packed yet (`2026-12-28.log`) and `backup/2026-12-28.sqlite`, a copy of each day. Ten minutes after midnight UTC the day before is packed into the database and copied, and its log is deleted. A kill loses at most the round that was being written. What a start cuts off a damaged log is kept beside it as `2026-12-28.log.torn`. On Sundays SQLite checks the whole file; the result is in the log.

A day's file also holds what other modules keep of that day and cannot fetch again: the liquidations, their markets and the times they were read. [Shared layouts](#shared-layouts) are in the file of the day they were shared; how often each was opened, and which were removed, is in every file, and a restore goes by the newest. Rows that are added to a day after its file was written, such as Bitfinex's past, are not in it; they are fetched again.

**The exchanges' own past** (job `past`). Seven exchanges publish the open interest of the time before. A background task per exchange fetches it once, after that whatever the rounds missed for more than 10 minutes, a time the server was down included. It goes back from now, the most traded markets first, and writes only into minutes that have no value: on 5-minute marks, or on full hours where the exchange has nothing finer. A restart goes on where it stopped. What it fetched shows in `openInterestSince`.

| Exchange | How far, how fine | Also | Requests a minute |
|---|---|---|---|
| Binance USD-M | 30 days, 5 min | mark price (value ÷ amount) | 40 |
| Bybit | 30 days at 5 min, a year at 1 h | – | 300 |
| KuCoin | 7 days, 5 min | – | 300 |
| Extended | since July 2025, 1 h | – | 120 |
| Phoenix | since November 2025, 1 h | mark and index price | 60 |
| Nado | since 17 November 2025, 5 min | index price | 60, for 4 markets each |
| Bitfinex | 30 days, 5 min | mark price | 20 |

Each value stands at the time it was true. When a longer interval than a minute is read, one from before recording is the end of the bucket before its mark, as it is in the exchange's own history. Extended names an hour by its start and gives the value of its end, so that one is stored an hour later than its row says. Every figure counts one side, as the live one does: Bybit's is `singleOpenInterest`, Nado's and Extended's are halved, and KuCoin's is kept as it comes, because which sides it counts is not known. On a `429`, `418` or `403` an exchange is left alone for its `Retry-After`, or for a minute and twice as long each time. A `418`, or an answer that says the address is banned, stops the rounds, the open interest sweep and the fetched past of that exchange together, for as long as it says, or for two minutes and twice as long each time up to an hour. Viewers' requests go on, and what they bring is recorded. All of Binance's `/futures/data` addresses share one limit of 1,000 requests in 5 minutes, and in Ferris one budget (`src/exchanges/budget.rs`), in which a user's request goes before background work.

**Binance's long/short ratios** (job `ratios`). Binance drops them after 30 days, so each of the three series of every contract is fetched once a day, at 5 minutes, into the table `long_short`. The first start takes the 30 days there are: about 45,000 requests at 40 a minute, 19 hours, the oldest days of all markets first. It waits while the job `past` fetches from Binance, because both have the same limit. What an answer lacks is asked for once more a day later. A server that was down for less than 30 days misses nothing.

**Daily closes** (job `closes`). 1,000 daily closes of every dollar perpetual of a coin on Binance USD-M, Bybit and Hyperliquid itself, for the series `market.breadth-…`; and for each exchange somebody asked `GET /v1/correlations` about in the last 7 days, 366 of its 150 most traded perpetuals, which go first. All fetched through `fetchOHLCV`: once, and from then on the new day at 00:10 UTC. New listings are looked for every hour. One request at a time and at most 5 a second: Binance 96 a minute for 1,000 closes each (a fifth of its limit, about 9 minutes for all), Bitfinex 6 a minute, Lighter 12, Nado and Phoenix 24, TxFlow 60, Apex 120, Extended 200. Hyperliquid's come out of what its weight leaves for one-time loads, about 19 minutes for 150 markets of 366 closes and 90 for all of 1,000. A backup has those fetched on its day.

**Settled funding** (job `funding`). Nine exchanges publish what perpetuals paid. A task for each fetches 90 days of every one, the most traded first and the last weeks of all before anything older, and then each settlement a few minutes after it, Hyperliquid's and Lighter's once a day. Binance USD-M and Aster answer for all markets at once. The requests share the budgets of `/v1/market-history` and go after its users', Hyperliquid's first fill within 240 weight a minute: it takes about 6 hours for 391 markets, the others up to two. A restart goes on where it stopped. A few minutes after every full hour the job also notes the rate the rounds saw in the ten minutes before, for Hyperliquid, Lighter, Bitfinex, Nado, Variational and TxFlow. How often markets of the last two settle changes, so they are asked five minutes before the hour. A settlement whose interval was not known within the hour before it, nor the same before and after it, is left out.

To rebuild the database from the day files, name an empty folder and run the program once. It restores and exits:

```bash
RECORDER_PATH=/var/lib/latticeterminal/recorder ferris-market-data-backend --restore /path/to/backup
```

Values are stored to six significant digits as the exchange gave them, in coins or in dollars, and converted when they are read. Open interest counts one side. A missing value is never filled in: an exchange that updates a figure every 5 minutes has one value every 5 minutes. Markets of one coin share a key (`1000PEPE` and `kPEPE` are both `PEPE`), unless the price of one, per coin and in dollars, was more than 10% from the median for an hour: it then has a key of its own, such as `PRL@lighterxyz`, and the log says so; six hours within 10% on end make it that coin again. When a market changes its key, the hourly totals of both coins are added up again for the last 7 days, within minutes. Markets quoted in test currencies are left out.

#### `GET /v1/recorder`

No parameters. Worked out once a minute.

```json
{
  "source": "ferris", "recordedAt": 1798340820000, "stale": false,
  "since": 1798329600000, "intervalMs": 60000, "coins": 1156,
  "databaseBytes": 41230336, "lastBackupAt": 1798330260000,
  "exchanges": [
    {"exchange": "binance", "markets": 867, "since": 1798329600000, "lastAt": 1798340820000,
     "minutes24h": 186, "openInterestSince": 1795737600000, "error": null}
  ]
}
```

- `recordedAt` is the last round, `null` before the first. `stale` is true once it is 3 minutes old.
- `markets` and `coins` count those with a value in the last 24 hours, `minutes24h` how many of the last 1,440 minutes have one.
- `openInterestSince` is earlier than `since` where the exchange's own past was fetched.
- `error` says why the exchange's last round failed. A server that follows with `RECORDER_READ` does not know, and says `null`.

#### `GET /v1/recorder/markets`

| Parameter | Meaning |
|---|---|
| `exchange` | Exchange ids, comma-separated. Absent: all. |
| `minOiUsd` | Only markets with at least this much open interest, in dollars. Default 0: also those without any. |

```json
{
  "source": "ferris", "recordedAt": 1798340820000, "stale": false,
  "readyAt": {"1h": 1798333200000, "4h": 1798344000000, "24h": 1798416000000, "7d": 1798934400000},
  "columns": ["exchange", "marketId", "symbol", "coin", "coinUnits", "oiCoins", "oiUsd", "priceUsd",
    "volume24hUsd", "fundingApr", "oi1h", "oi4h", "oi24h", "oi7d",
    "price1h", "price4h", "price24h", "price7d", "bids1pctUsd", "asks1pctUsd", "depthComplete"],
  "rows": [
    ["bybit", "[\"bybit\",\"perp\",\"linear\",null,\"1000PEPEUSDT\"]", "1000PEPE/USDT", "PEPE", 1000,
     4100000000000, 15424200, 0.000003762, 61200000, 10.95, 1.21, null, null, null,
     -0.35, null, null, null, 402000, 388000, true]
  ]
}
```

- A row per market with a value in the last 10 minutes. Older values are `null`, never repeated.
- `oiCoins` counts coins (PEPE, not 1000PEPE). `priceUsd` is the market's own mark price per coin; amounts in dollars use the coin's median price over its markets in USD, USDT, USDC and USDT0.
- `fundingApr` is percent a year. Changes are percent: of coins for open interest, of the mark price for `price…`. The 7-day change compares with the nearest full hour.
- `readyAt` is when the recording covers a window.
- `bids1pctUsd` and `asks1pctUsd` rest within 1% of mid: the median of the books read in the last 24 hours, `null` under $5M of open interest. `depthComplete: false` means at least this much.

#### `GET /v1/recorder/unusual`

What is far from a market's own last 30 days now. Worked out once a minute.

| Parameter | Meaning |
|---|---|
| `minTimes` | Only what is at least this many times the usual large move away, 2 to 100. Default 2. |
| `limit` | 1 to 500 rows, the furthest first. Default 200. |

```json
{
  "source": "ferris", "recordedAt": 1798340820000, "stale": false,
  "historyDays": 9, "neededDays": 7, "learning": 212,
  "rows": [
    {"exchange": "bybit", "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"WETUSDT\"]", "symbol": "WET/USDT", "coin": "WET",
     "measure": "openInterest1h", "value": 18.4, "usual": 0.1, "usualLarge": 2.1, "times": 8.71429,
     "since": 1798338600000, "oiUsd": 6400000}
  ]
}
```

- `measure` is `openInterest1h` (percent in an hour, of coins), `price1h` (percent in an hour, of the mark price), `funding` (percent a year) or `volume24h` (percent above its median). Exchanges publish volume over a rolling day only, so a burst shows after hours.
- `usual` is the median of the last 720 full hours, `usualLarge` how far from it 95 of 100 of them stay: at least 1%, 0.5%, 5 points a year and 25%. `times` is |`value` − `usual`| ÷ `usualLarge`.
- `since` stands until the measure falls under 1.5 times, or has had no value for an hour. A restart finds it again in the recorded minutes.
- Only markets with over $1M of open interest are looked at. A measure counts once 168 hours of it are known, those from the exchange's own past included, so open interest can be there days before price. `learning` counts the markets that have no such measure yet, `historyDays` is the most any market has of one, at most 30.

#### `GET /v1/recorder/oi-profile`

How much of a market's open interest was added and removed at each price. Worked out from the stored minutes, at most once a minute for the same question.

| Parameter | Meaning |
|---|---|
| `marketId` | Required. |
| `from` | ms, required. |
| `to` | ms, exclusive, at most 366 days after `from`. Absent: now, and then an older `from` becomes 366 days ago. |
| `rows` | How many price ranges, 20 to 120, default 60. |

```json
{
  "source": "ferris", "recordedAt": 1798340820000, "stale": false,
  "marketId": "[\"binance\",\"perp\",\"linear\",null,\"BTCUSDT\"]", "coin": "BTC",
  "from": 1797735600000, "to": 1798340400000, "coveredFrom": 1797735600000,
  "skippedSteps": 3, "net": 1240.5,
  "columns": ["low", "high", "added", "removed"],
  "rows": [[49100, 49150, 310.2, 122.9], [49150, 49200, 95.0, 401.7]]
}
```

- The change over each five minutes counts at their mean mark price. A new position that replaces a closed one leaves no trace.
- `low` and `high` are prices as the market is quoted, `added` and `removed` coins (PEPE, not 1000PEPE), neither below 0. If the price never moved there is one row.
- `net` is what was added less what was removed: the last open interest less the first, without the steps in `skippedSteps`, which are over more than 10 minutes without a value or have no price. Contracts margined in the coin are worth dollars: only a change of the dollars counts, at the price of its step.
- `coveredFrom` is the first open interest with a price. It is `null`, and `rows` empty, where there is none in the stretch. `net` is `null` without a step.
- `404 NOT_RECORDED` for a market the recorder does not know.

#### `GET /v1/us-close`

`exchange` is required. Kept until the next close; no exchange is asked.

```json
{
  "timestamp": 1798345000000, "exchange": "hyperliquid", "closedAt": 1798135200000, "nextCloseAt": 1798491600000,
  "columns": ["marketId", "price"],
  "prices": [["[\"hyperliquid\",\"perp\",null,\"xyz\",\"xyz:GOLD\"]", 3643.7]]
}
```

- `closedAt` is the last regular close of the New York Stock Exchange: 16:00 there, 13:00 on short days. Closed and short days are a table in `src/us_close.rs`, copied from the [NYSE's calendar](https://www.nyse.com/markets/hours-calendars). It covers 2026 to 2029: add a year before its January.
- `price` is the market's mark price of the recorded minute nearest to the close, at most 10 minutes away. Markets without one are left out.
- `closedAt` is `null`, and `prices` empty, when nothing was recorded around the close or the table does not cover the year. `nextCloseAt` is `null` where the table ends.

#### `GET /v1/correlations`

How much an exchange's 150 most traded perpetuals moved like one of its markets. A request asks no exchange and waits for none; it makes the job `closes` load what is missing, the asked market first.

| Parameter | Meaning |
|---|---|
| `exchange` | Required. |
| `market` | Required: the `marketId` of a recorded perpetual or dated future. |
| `days` | 30 to 365, default 90. |

```json
{
  "exchange": "bybit", "days": 90, "through": 1798243200000, "loaded": 150, "of": 150,
  "market": {"marketId": "[\"bybit\",\"perp\",\"linear\",null,\"BTCUSDT\"]", "symbol": "BTC/USDT", "base": "BTC"},
  "rows": [
    {"marketId": "[\"bybit\",\"perp\",\"linear\",null,\"ETHUSDT\"]", "symbol": "ETH/USDT", "base": "ETH",
     "correlation": 0.87, "beta": 1.31, "samples": 90}
  ]
}
```

- `correlation` is Pearson's, of the daily returns ln(close / close the day before), matched by day. `beta` says how many percent the row's market moved when the asked one moved 1%. Both are `null` with fewer than 20 shared days, which `samples` counts.
- `through` is the start of the newest day used, never the running one; `null` until the asked market has a close.
- Of the `of` markets, the asked one included, `loaded` have all their days or were refused by the exchange, which is asked again an hour later. While `loaded` is smaller, ask again after 15 seconds. The 150 are chosen once a day.
- Errors: `400 VALIDATION_ERROR` and `BAD_SYMBOL` (a market never recorded), `422 INVALID_EXCHANGE`, `501 UNSUPPORTED_FEATURE` for an exchange without candles or switched off, `503 RECORDER_OFF`.

#### `GET /v1/liquidations`

What the job `liquidations` stored, read from the database for each request. Query: `exchange`; `marketId` (default: all markets); `since` (ms, default 24 hours ago, at most 7 days ago); `until` (ms, exclusive, default now); `limit` (1 to 5,000, default 1,000, the newest).

```json
{
  "source": "bybit", "sourceUrl": "https://www.bybit.com",
  "fetchedAt": 1798344600000, "stale": false,
  "recordedSince": 1798700000000, "partial": false, "more": false,
  "rows": [{
    "exchange": "bybit", "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"HYPEUSDT\"]",
    "exchangeMarketId": "HYPEUSDT", "symbol": "HYPE/USDT", "kind": "liquidation",
    "side": "buy", "positionSide": "short", "price": 64.488, "priceType": "bankruptcy",
    "amount": 1.0, "amountUnit": "base", "amountCurrency": "HYPE",
    "notional": 64.488, "notionalCurrency": "USDT", "timestamp": 1798344313889, "id": null
  }]
}
```

| Exchange | Since | How |
| --- | --- | --- |
| `binance` | the recorder's first day | One subscription to the all-market topic of USD-M. At most one order per symbol and second, so `partial` is always true |
| `bybit` | the recorder's first day | `allLiquidation` of every linear and inverse contract, on three sockets of the recorder's own. New listings are added within five minutes |
| `bitfinex` | 2019-07-28 | `/v2/liquidations/hist`, asked every minute, futures and margin positions. A position is one row, with the time it began to be closed, its size then and the average price it was closed at (`null` before September 2019). `id` is the position's |
| `nado` | 2025-11-17 | The difference between two snapshots of `cumulative_liquidation_amounts`, five minutes apart (an hour in the past before the first start). A row has a value and the time of the later snapshot; side, price, `priceType` and amount are `null` |

- Rows are the `liquidations` channel's, oldest first, without `info` and `datetime`. Two equal rows are two liquidations.
- `more` says that `limit` cut older rows. To page back, ask with `until` = the time of the oldest row plus 1 and drop the rows you have.
- `recordedSince` is where the record begins, `null` before it does. On Bitfinex and Nado it moves back while their past is fetched: about 2 hours for Nado, about a day for Bitfinex, at 3 requests a minute.
- `partial` says that some of the time asked for, after `recordedSince`, was not read: the server or the connection was down. Nothing is known of it. `stale` is true while nothing is being read, and `fetchedAt` is when it last was.
- Other exchanges answer `501 UNSUPPORTED_FEATURE`; a `marketId` of another exchange `400 BAD_SYMBOL`; one the operator switched off `503 SOURCE_OFF`.

#### `GET /v1/market-totals`

Open interest, 24h volume and funding of all recorded markets, added up by exchange or by coin. Worked out once a minute.

| Parameter | Meaning |
|---|---|
| `by` | `exchange` (default) or `coin`. |
| `limit` | 1 to 2000 rows, default 500, largest open interest first. |
| `marketIds` | With `by=coin` only: a URL-encoded JSON array of up to 100 `marketId` strings. Answers just the coins of these markets and ignores `limit`. |

```json
{
  "source": "ferris", "recordedAt": 1798340820000, "stale": false, "by": "coin",
  "total": {"oiUsd": 31200000000, "oi24h": 1.9, "volume24hUsd": 88400000000, "exchanges": 13, "keys": 1156},
  "silent": [],
  "rows": [
    {"key": "BTC", "oiUsd": 9360000000, "oiShare": 30.0, "oi24h": 0.7,
     "volume24hUsd": 30900000000, "volumeShare": 35.0, "fundingApr": 6.12,
     "fundingLow": {"exchange": "hyperliquid", "apr": 2.1}, "fundingHigh": {"exchange": "kucoin", "apr": 10.95},
     "markets": 31, "exchanges": 13, "marketIds": [],
     "members": [["binance", 41.2, 7.3], ["bybit", 18.9, 6.6], ["hyperliquid", 13.1, 2.1]],
     "largest": {"exchange": "binance", "marketId": "[\"binance\",\"perp\",null,null,\"BTCUSDT\"]"}}
  ]
}
```

- These are the recorded exchanges, one side counted, not the whole market. Shares are percent of `total`.
- `oi24h` is percent and compares dollars, so it includes the price. It compares only exchanges that were recorded 24 hours ago and have values now; `null` if there is none.
- `fundingApr` is percent a year, weighted by open interest over the perpetuals that have both; dated futures don't count. `members` are the exchanges behind it: id, weight in percent, rate. `fundingLow` and `fundingHigh` are the lowest and highest of those rates.
- `markets` and `exchanges` count those with open interest or volume. A figure no market has is `null`, such as TxFlow's volume.
- `marketIds` in a row are those of the query that are this coin. An id that was never recorded has no row.
- `silent` names exchanges without a value for 10 minutes. No sum has them.

#### `GET /v1/exchanges`

The exchanges side by side: volume, open interest, and how BTC, ETH or SOL trades there. Worked out once a minute.

`coin` is `BTC` (default), `ETH` or `SOL`.

```json
{
  "source": "ferris", "sourceUrl": null, "fetchedAt": 1798344000000, "stale": false, "coin": "BTC",
  "exchanges": [
    {"exchange": "bybit", "perpVolume24hUsd": 9100000000, "openInterestUsd": 7200000000,
     "openInterestMissing": 0, "markets": 640, "spreadBps": 0.02, "depth10BpsUsd": 14200000,
     "depthIsFloor": false, "volumeTiming": 0.55, "volumeTimingAgainst": "binance"}
  ]
}
```

- Volume, open interest and `markets` are sums over all perpetuals. `openInterestMissing` counts those without a figure.
- `spreadBps` and `depth10BpsUsd` are of the coin's perpetual with the most open interest there: the median of 24 hours, a book every 5 minutes. The depth is what rests within 10 basis points of mid, in dollars, on the thinner side. `depthIsFloor`: at least this much, because the books an exchange gives end sooner. `null` where there is no order book (Variational).
- `volumeTiming` says how closely the exchange's BTC volume rises and falls, minute by minute, with that of `volumeTimingAgainst`: a rank correlation over the last 200 minutes, -1 to 1, made once an hour. The largest exchange is compared with the next one. A low value is unusual and proves nothing. `null` without one-minute candles.

The books are read by the recorder's job `books`: every market with at least $5M of open interest once an hour, spread over the hour, and BTC, ETH and SOL every 5 minutes on every exchange. Markets that an exchange only quotes on request are left out. Hyperliquid's 20 levels end early, so wider ones (`nSigFigs` 4, then 3) are added until 1% is reached. Of a wider level that the band's edge cuts, the part inside counts, as if it lay evenly. Lighter and TxFlow give few levels over REST: there the first book of the live feed is read. KuCoin gives 100 levels, which on its largest markets end before 1%.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR` (unknown or malformed parameter), `422 INVALID_EXCHANGE`, `503 RECORDER_OFF`.

### Shared layouts

Layouts of Lattice that people share. They live in the [recorder](#recorder)'s database and in its backups, whatever `RECORDER_JOBS` names. A server without `RECORDER_PATH` answers `503 RECORDER_OFF`, one that only follows another with `RECORDER_READ` too.

A layout has a code of 6 characters (`K7QX2M`) and a slug for links (`scalping-desk`), made of its name; a taken one gets a number. `{id}` is either, in any case. Neither is ever given to another layout, not even after a removal.

| Route | |
|---|---|
| `POST /v1/layouts` | Shares one. `201` with its summary and `key`, the secret that removes it, which is shown this once |
| `GET /v1/layouts/{id}` | The summary, and `layout` as it was sent. Also for layouts that are not public |
| `POST /v1/layouts/{id}/use` | Counts that it was opened: once a day (UTC) for an address. `{"code", "uses"}` |
| `DELETE /v1/layouts/{id}` | With `Authorization: Bearer <key>`, the layout's own or `LAYOUTS_ADMIN_KEY`. `204` |
| `GET /v1/layouts` | The public ones. `sort` (`popular`, the default, or `new`), `period` of `popular` (`day`, `week`, `month`, or `all`, the default), `q`, `offset`, `limit` (1 to 50, default 24) |

```json
{"name": "Scalping Desk", "description": null, "public": true,
 "layout": {"version": 1, "active_page_id": 1, "next_page_id": 2, "pages": []},
 "signed": {"address": "0x…", "time": 1798560000000, "signature": "0x…"}}
```

- `name` has 1 to 48 characters, `description` up to 280. Line breaks and control characters become spaces; what is invisible or turns the direction of the text is dropped. `public` is false when it is missing. Other members are refused.
- `signed` may be missing. With it the summary has the wallet in `signedBy` (EIP-55), else `null`. The signature is a `personal_sign` (EIP-191), 65 bytes, of the text below, without a line break at its end. `Name` is `name` as it was sent, the second line says `yes` or `no` for `public`, `Layout` is the Keccak-256 of the bytes of `layout` as they stand in the body, `Time` is `signed.time` in ms. `400 BAD_SIGNATURE` when it cannot be read or is not that address's, has a high `s`, or `time` is more than an hour from now. A contract's wallet cannot sign: Ferris asks no chain. The signature is not stored.

  ```
  Share this layout on Lattice

  Name: Scalping Desk
  Listed in Community: yes
  Layout: 0x<64 small hex digits>
  Time: 1798560000000
  ```

- `layout` is a workspace as Lattice saves it, 256 KB at most, with 1 to 10 pages. Each has five lists of panes, for 8, 16, 24, 40 and 48 columns, of 60 panes at most with 20 tabs each. A pane must lie within its columns and above row 5,000. A layout without a widget is refused, and one nested deeper than 64 levels.
- One address shares 10 an hour and 30 a day, all together 2,000 a day. What was refused does not count, and a restart forgets it.

```json
{
  "layouts": [{
    "code": "K7QX2M", "slug": "scalping-desk", "name": "Scalping Desk", "description": null,
    "signedBy": "0x52908400098527886E0F7030069857D2E4169EE7", "public": true, "createdAt": 1798552800000, "uses": 12, "usesInPeriod": 3,
    "pages": 1, "widgets": ["chart", "webgl-orderbook"], "widgetCount": 4,
    "preview": {"columns": 48, "rows": 42, "panes": [{"x": 0, "y": 0, "w": 24, "h": 28, "kind": "chart"}]}
  }],
  "total": 132, "sort": "popular", "period": "day", "fetchedAt": 1798560000000
}
```

- Periods roll: the running hour and the 24, 168 or 720 before it. With one, `usesInPeriod` stands beside `uses`, and layouts without a use in it come last. Equal ones: the newest first. `sort=new` ignores `period` and answers `null` for it.
- `q` looks in name, slug, code, the kinds of widgets and the address that signed. Each of its words has to be found.
- `widgets` and `widgetCount` are of the lists with 48 columns, which hold the same widgets as the others. `preview` is the first page with a widget, each pane with the kind of its active tab; panes without a tab are left out.
- A list is worked out at most every 5 seconds, and anew when a public layout is added or any is removed. Lists and single layouts may be kept for 5 seconds (`Cache-Control`), nothing else may.
- Who asks is the last address in `X-Forwarded-For`, which the proxy before Ferris has to write; without that header, the connection's; of IPv6 its /64. `CF-Connecting-IP` is believed only when that last address is one of Cloudflare's (`src/layouts/cloudflare.rs`), or when there is no `X-Forwarded-For` and the connection comes from this machine. No address is stored or logged: for the uses of a day there is a hash with a random secret, and both are deleted when the day ends.
- Errors: `400 VALIDATION_ERROR` and `BAD_SIGNATURE`, `403 WRONG_KEY`, `404 LAYOUT_NOT_FOUND`, `413 LAYOUT_TOO_LARGE`, `429 RATE_LIMITED` with `Retry-After`, `503 RECORDER_OFF`.

### Census

Who holds which positions on an exchange that lets anybody ask. Ferris reads the accounts in the background, with or without viewers, and answers all three routes from memory. It is off unless a setting names a file; the routes then answer `503 CENSUS_OFF`.

| Setting | Effect |
|---|---|
| `CENSUS_STATE_PATH=<file>` | Takes the census and writes all of it to this file every 5 minutes and at shutdown, to a file beside it first, which then replaces it. After a restart the file is served at once, with the times at which each account was really read; positions nobody confirmed for 24 hours (Lighter's: 48) are dropped. A file that cannot be read, also one of another version, is logged and renamed to `<file>.unreadable-<time>`, of which the newest two stay, and the census starts empty. Lighter's own notes, where only those cannot be read, are kept as `<file>.lighterxyz.unreadable-<time>`. Only one process per IP address should do this. |
| `CENSUS_READ=<file>` | Reads the file of another process on this machine whenever it changes, within 10 seconds, and asks nobody. `503 CENSUS_OFF` until it could be read once. |
| `CENSUS_LIGHTER_DAYS` (default 90, 1 to 365) | Days of Lighter's trades to begin with. Asking for more days than were read reads all of them again. |
| `SOLANA_RPC_URL=<address>` | Where Jupiter's positions are read, by default the public `https://api.mainnet-beta.solana.com`. It has to answer `getProgramAccounts`. |

Setting both of the first two stops the start. Dollar values are at the current mark, sizes in the base asset with shorts negative, shares fractions of one-sided open interest (`0.3` is 30%), and `null` is not known.

**Lighter** (`lighterxyz`) covers nearly every position. Each trade there names both accounts and their positions before it, so the newest trade of an account in a market gives its position:

- **The past** comes from the public daily files of trades on Amazon S3, newest first. 90 days find 96% of longs and 97% of shorts, 7 days 61% and 75%. Only eight columns are fetched, into one unnamed temporary file at a time in the state file's folder, at 10 MB a second at most. What was read is kept in the state, so a restart fetches only days with trades it missed.
- **Now** comes from a socket with all trades, all markets' marks and open interest, and the positions of the 200 largest accounts. They are ranked every 10 minutes, and one gives its place up below rank 250. 200 is all Lighter allows an IP address, so nothing else may subscribe to an account there.
- **Missed trades** show in the trade ids, which count up by one. REST fills gaps of up to 1,000 trades; the file of the day, there by about 07:04 UTC of the next, fills longer ones. A file that cannot be read is tried again after 10 minutes, then twice as long each time, while the other days are read. Until then `readAt` stays at the beginning of the gap for every account not read since.
- **Ranks 201 to 500** are read by REST once an hour, about 7 requests a minute with everything else the census asks there. Accounts beyond them have a size but no liquidation price, entry, leverage or address. A liquidation price of these ranks is up to an hour old, one of the 200 largest up to half an hour, also where `readAt`, which speaks of the size, is newer.
- `pnl30d` is that of the address, all its accounts together, for the 2,000 addresses with the largest account value, read once a day.
- While no trades are missing, each new one is compared with the positions known before it. The log says when they differ, and when a market's longs or shorts add up to over 101% of its open interest.
- `liquidated` marks the account whose position a liquidation reduced or closed, not the one on the other side.
**Hyperliquid** (`hyperliquid`): up to 5,000 wallets of the main exchange, read one after the other, 115 a minute for a request weight of 230. They are HLP's own wallets, everybody known to hold a position, everybody who traded $250,000 or more today or yesterday (UTC), and then the richest of the leaderboard that traded this month. The 600 with the largest positions are read every 10 minutes, the next 1,600 every 40, the others with what is left. First of all come wallets with a position whose liquidation price the mark has passed. A wallet that traded $100,000 or more since is read sooner, once a minute at most, by how much that is of what it held; a quarter of the readings may go to these. After an empty start the first pass takes about 45 minutes. When the process's total would pass `HYPERLIQUID_WEIGHT`, the census waits. Names, account values (of the whole account) and 30-day profits are the leaderboard's and the vault list's, read again every hour; a wallet in neither has `null`. Markets of builder exchanges (`xyz:…`) are not followed. One more connection to Hyperliquid carries all trades of the main exchange and `xyz` with buyer and seller.

**Jupiter** (`jupiter`): every open position on Jupiter Perps: `SOL`, `BTC` and `ETH`, read from Solana every 28 minutes (41 MB each time, 2 GB a day), and marks and open interest every 40 seconds.

- Traders there trade against a pool, so longs and shorts are not equal: `openInterest` is the larger side, and each share in `coverage` is of its own side.
- Jupiter publishes no list of liquidation prices. Ferris works them out from size, collateral, entry, the borrow fee so far and the fee for closing; they were within 0.02% of the ones Jupiter's own API gives for 145 positions.
- `leverage` is the size at entry over the collateral. `accountValue`, `pnl30d` and `name` are `null`. One wallet can be long and short in one market, as two rows; its changes are of what is left of the two.
- A failed sweep, or one whose positions are over 10% off what the pool counts, changes nothing: the last one stays, and is `stale` after 30 minutes.

#### `GET /v1/census`

No parameters. Per venue and per market: the dollars the followed wallets are long and short (`lean`), the same of those with a profit over 30 days, and which share of the open interest that is.

```json
{
  "venues": [
    {
      "exchange": "hyperliquid", "source": "Hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz/",
      "fetchedAt": 1798344600000, "stale": false, "state": "ready", "wallets": 2191, "oldestReadAt": 1798342200000,
      "lean": {
        "all": {"long": 5100000000, "short": 5300000000, "wallets": 2191},
        "inProfit30d": {"long": 2900000000, "short": 2100000000, "wallets": 1012}
      },
      "markets": [
        {"market": "BTC", "base": "BTC", "markPrice": 49300, "openInterest": 1261500000,
         "coverage": {"long": 0.3, "short": 0.35, "mappedLong": 0.27, "mappedShort": 0.29},
         "lean": {"all": {"long": 378450000, "short": 441525000, "wallets": 640},
                  "inProfit30d": {"long": 201000000, "short": 150000000, "wallets": 310}}}
      ]
    }
  ],
  "hyperliquidWeight": {"lastMinute": 412, "census": 228, "limit": 1000}
}
```

- `coverage.long` and `short` count every position, `mappedLong` and `mappedShort` those with a liquidation price. Accounts are read some minutes before the open interest, so in a small market they can add up to more than all of it; a share stops at 1.
- `wallets` are those with a position. In a venue's own `lean` each counts once.
- `state` is `filling` until every account to follow was read once, then `ready`. `stale` is true when nothing was read for 30 minutes, or the marks are over 90 seconds old (with `CENSUS_READ`, seven and a half minutes: the file is written every five). `fetchedAt` is the last reading, `null` before the first.
- `hyperliquidWeight` is what the process that takes the census spent of Hyperliquid's request weight in the last 60 seconds, all of it and the census alone; `limit` is its `HYPERLIQUID_WEIGHT`.

#### `GET /v1/census/{exchange}/positions`

`market` is the exchange's own id (`BTC` on Hyperliquid, `1` on Lighter; without it, all of them), `minNotional` the smallest position in dollars (default 10,000), `limit` 1 to 5,000 (default 5,000 with a market, 500 without). Largest first, as rows of `market`, `address`, `accountId`, `name`, `accountValue`, `pnl30d`, `size`, `entryPrice`, `liquidationPrice`, `liquidation`, `leverage`, `marginMode`, `readAt`, which `columns` repeats.

```bash
curl 'http://127.0.0.1:8787/v1/census/hyperliquid/positions?market=BTC&limit=1'
```

```json
{
  "exchange": "hyperliquid", "source": "Hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz/",
  "fetchedAt": 1798344600000, "stale": false, "market": "BTC", "tracked": true, "markPrice": 49300,
  "coverage": {"long": 0.3, "short": 0.35, "mappedLong": 0.27, "mappedShort": 0.29},
  "columns": ["market", "address", "…"],
  "positions": [["BTC", "0x0400ad96331e0a3d41e75a1d7950b93e466d1173", null, null, 8638253.19, 412000.5, -418.83599, 49361.3, 112438.79, "price", 20, "cross", 1798344310000]],
  "rest": {"long": 378450000, "short": 420876948, "positions": 639}
}
```

- `liquidation` is `price`, `none` (the exchange says the position has none) or `notRead`: nobody asked, or the mark has passed the price since. Such a position may have been liquidated, so its price is withheld and it counts in no `mapped…` until its account is read again, also if the mark comes back. A cross-margin price moves with the wallet's other positions.
- `rest` adds up what `minNotional` and `limit` left out.
- Without `market`, `markPrice` and `coverage` are `null`. A market the census does not follow answers with `tracked: false`.

#### `GET /v1/census/{exchange}/changes`

Positions opened, added to, reduced, closed or flipped, newest first: `market`, `since` (milliseconds, default 24 hours ago), `minNotional` (dollars, default and least 50,000), `limit` (1 to 1,000, default 200).

```json
{"market": "BTC", "address": "0x0400ad96331e0a3d41e75a1d7950b93e466d1173", "accountId": null, "name": null, "pnl30d": 412000.5,
 "kind": "add", "from": -300, "to": -418.83599, "notional": 5858614.31, "markPrice": 49300, "after": 1798343710000, "before": 1798344310000}
```

- `kind` is `open`, `add`, `reduce`, `close`, `flip`, or `liquidated` where the trade says so. `notional` is the size of the change at `markPrice`, the mark when it was noticed.
- It happened between `after` and `before`, two readings of the account. Where changes come from trades both are the trade's time.
- Changes of one wallet and market within 10 minutes are one. The last 5,000 are kept, for 24 hours.

#### `GET /v1/hyperliquid/twaps`

Every large TWAP running on Hyperliquid's main exchange and on `xyz`, whoever's it is, the one with the most dollars left first. It runs with the census.

| Parameter | Meaning |
|---|---|
| `minNotional` | Only TWAPs that trade at least this much in all, in dollars. Default 0. |
| `limit` | 1 to 500, default 200. |

```json
{
  "source": "hyperliquid", "sourceUrl": "https://app.hyperliquid.xyz",
  "fetchedAt": 1798368986091, "stale": false, "watchingSince": 1798368797554,
  "twaps": [
    {"id": 3273391, "address": "0xd7a46fef2cc321fdd9959dfabb58e92ae2085a06", "coin": "ETH", "side": "buy",
     "size": 300.0, "filledSize": 153.4303, "averagePrice": 1594.71, "notional": 477600.0,
     "reduceOnly": false, "randomize": false,
     "startedAt": 1798361609532, "endsAt": 1798376009532, "lastSliceAt": 1798368962098}
  ]
}
```

- Hyperliquid has no list of them. Each slice trades in public with the wallet's address, and a wallet whose slices of one market reach $1,000 within five minutes is asked what it runs. A smaller TWAP is listed only if its wallet has a larger one too.
- `size` and `filledSize` are in the coin, `notional` is `size` at the last price. `filledSize` and `averagePrice` are `null` until they were read: at once on the main exchange, while on `xyz` thousands of slices may have to be added up first, which can take minutes. Of two alike of one wallet they are up to five minutes old. After a restart or an interruption they are `null` again until what was missed is read.
- `watchingSince` is since when the trades are read, interruptions of under ten minutes not counted. `stale` is true while the socket is down.
- It takes at most 240 of Hyperliquid's request weight a minute, beside the census's 230. A TWAP leaves the list when Hyperliquid no longer has it: it is asked when time is up, everything is filled, or no slice came for three minutes.

Errors use `{ "code", "message" }`: `400 VALIDATION_ERROR` (unknown or malformed parameter), `422 INVALID_EXCHANGE`, `503 CENSUS_OFF`, `503 SOURCE_OFF` if `SOURCES_OFF` names the exchange.

### Events

What is dated: US economic releases, the Fed's meetings, networks' upgrades, votes, large mints and burns of stablecoins. Ferris reads every source on its own timer, also with nobody connected, so this needs `EVENTS=1`. With `RECORDER_PATH` the events are kept in the recorder's database and outlive a restart; without it the sources fill the list again.

| Source | Gives | Read every |
| --- | --- | --- |
| Bureau of Labor Statistics | CPI, jobs report, PPI since five years ago; what the first two said | 6 h; the figures 1, 3, 10 and 30 minutes after a release |
| Bureau of Economic Analysis | GDP, personal income and PCE prices | 6 h |
| Federal Reserve Board | decisions, minutes and press conferences since five years ago, speeches | 6 h |
| Lighter, Bybit, KuCoin | notices of maintenance, listings, delistings and leverage, without campaigns | 60 s, 2 min, 2 min |
| Press releases of the Fed and, with `FERRIS_CONTACT_EMAIL`, the SEC | title, time and link | 60 s, 5 min |
| Forkcast, Snapshot | Ethereum's upgrades; votes on 21 protocols | 6 h, 10 min |
| The status pages of ten exchanges | when one stops, works in part, or works again; see [exchange status](#get-v1exchange-status) | 60 s |
| KuCoin, Bitfinex, Apex, Nado | coins that can no longer be moved, or can again | 5 min |
| Ethereum, through PublicNode | mints and burns of USDC and USDT from $50M an hour | 60 s |

#### `GET /v1/events`

Query: `from`, `to` (ms; default 14 days back to 120 ahead, at most five years apart), `kinds` (comma-separated: `release`, `fed`, `speech`, `regulator`, `notice`, `status`, `transfer`, `upgrade`, `vote`, `stablecoin`), `importance` (`low`, `medium`, `high`: the least wanted), `asset` or `marketId` (a coin's events and those that name none), `limit` (1 to 2,000, default 1,000: the nearest to now).

```json
{
  "timestamp": 1798366730000, "total": 1,
  "sources": [
    { "id": "bls", "name": "U.S. Bureau of Labor Statistics", "url": "https://www.bls.gov/schedule/news_release/cpi.htm",
      "fetchedAt": 1798366729556, "stale": false, "coversFrom": 1793971800000, "coversUntil": 1828877400000 }
  ],
  "events": [
    { "id": "bls:cpi:2026-12", "source": "bls", "kind": "release", "topic": "cpi", "importance": "high",
      "title": "US CPI, December", "detail": null, "at": 1799847000000, "until": null, "precision": "minute",
      "tentative": false, "publishedAt": null, "exchange": null, "assets": [],
      "url": "https://www.bls.gov/news.release/cpi.nr0.htm", "seenAt": null, "updatedAt": null,
      "values": [{ "name": "CPI, month on month", "unit": "percent", "actual": null, "previous": -0.08, "revised": false }],
      "odds": null }
  ]
}
```

- `at` is when it happens, `publishedAt` when the source said so, `seenAt` when Ferris first had it. `seenAt` is `null` for what a source already held at its first read.
- With `precision` `day`, `at` is 00:00 UTC of the date, which is all that is known.
- `values` keeps what was read when a release came out. `revised` says that the source has another figure today, or that Ferris first read it days after the release.
- `odds` are of the Fed's next decision, shares of one from the mids of Hyperliquid's outcome market on it. They are `null` for later ones, without a price on each result, and once they are older than 10 minutes.
- `coversFrom` and `coversUntil` are the first and last date of a source with a calendar.
- A source that fails is `stale` and keeps its last events. A future date that leaves its calendar is removed.
- Errors: `400 VALIDATION_ERROR`, `422 INVALID_EXCHANGE`, `503 EVENTS_OFF`, and `503 UPSTREAM_REQUEST_FAILED` until the first source has answered.

#### `GET /v1/exchange-status`

Whether each exchange Ferris serves says that it is trading, and which coins cannot be moved to or from it. Read on timers with `EVENTS=1`, answered from memory. No parameters.

```json
{
  "timestamp": 1798345000000,
  "exchanges": [
    { "exchange": "kucoin", "state": "normal", "reported": true, "message": null,
      "since": 1798300000000, "checkedAt": 1798344970000, "lastDataAt": 1798344900000,
      "transfers": { "fetchedAt": 1798344800000, "stale": false,
        "halted": [{ "asset": "USDT", "network": "TON", "deposit": true, "withdraw": false }] } },
    { "exchange": "aster", "state": "unknown", "reported": false, "message": null,
      "since": null, "checkedAt": null, "lastDataAt": 1798344900000, "transfers": null }
  ]
}
```

- `state` is `normal`, `limited` (cancel only, or a part of it fails), `maintenance` (it does not trade, planned or not) or `unknown`. `reported` is false for Aster, Extended and Phoenix, which publish no status of the whole exchange.
- A change counts after two reads in a row that say so, the second 15 seconds after the first. A failed request says nothing about the exchange: after two of them the state is `unknown`, and there is no event.
- `since` is when Ferris saw the state begin, `null` if it was so at the first read. With `RECORDER_PATH` it outlives a restart. `checkedAt` is when the exchange last answered, `lastDataAt` the last recorded value (`null` without a recorder).
- `message` is in the exchange's words where it has some. It can stand beside `normal`: Variational announces work during which everything goes on.
- `halted` has a row for each coin and network where deposits or withdrawals do not work, only for coins with an active market there. `asset` is the exchange's own name. Bitfinex names its transfer method instead of a network, and Nado runs on Ink alone. `transfers` is `null` for exchanges that do not publish this without a key, and until the first read.
- Changes are events of the kinds `status` and `transfer`. Coins that change together on one network are one event.
- Errors: `400 VALIDATION_ERROR`, `503 EVENTS_OFF`.

### Health

`GET /healthz`

```json
{
  "status": "ok"
}
```

### Extended Examples

REST candle request (`POST /v1/fetchOHLCV`):

```json
{"exchange":"extended","symbol":"BTC/USD:USD","timeframe":"1m","limit":100,"params":{"candleType":"mark-prices"}}
```

Websocket subscription (`GET /v1/ws`):

```json
{"op":"subscribe","channel":"orderbook","exchange":"extended","symbol":"BTC/USD:USD","params":{"levels":10}}
```

Extended realtime book depth must be 1–1,000; zero fails, and a deeper request gets 1,000. Depth 1 is a view of the maintained standard book, not a different upstream endpoint. For RFQ markets (`info.isRfq: true`), both this stream and REST return indicative quotes, not the separate `/orderbooks/rfq/{market}` real book. Non-RFQ markets use ordinary order books. WS time/nonce follow stock `ts`/`seq`; accepted stock continuity/retention risks remain, so updates do not prove synchronization correctness. REST depth must be 1–1,000; its timestamp is CCXT receipt time and nonce is null.

## Running locally

```bash
cargo run
```

Defaults:

- host: `0.0.0.0`
- port: `8787`
- Hyperliquid base URL: `https://api.hyperliquid.xyz`

`SIGINT`/`SIGTERM` start a graceful shutdown: the server stops accepting new upgrades, closes client websockets, stops statistics, cancels and joins all catalog and live owners, and only then drains in-flight HTTP requests. Acquisition is cancelled before the HTTP drain, so a pending upstream request does not hold shutdown open.

## Environment variables

- `HOST` (default: `0.0.0.0`)
- `PORT` (default: `8787`)
- `HYPERLIQUID_BASE_URL` (default: `https://api.hyperliquid.xyz`)
- `HYPERLIQUID_CATALOG_TTL_MS` (default: `300000`; how old loaded Hyperliquid market metadata gets before a request refreshes it in the background. For every other venue this is 30 seconds)
- `HYPERLIQUID_STATS_BASE_URL` (default: `https://stats-data.hyperliquid.xyz/Mainnet`; the folder of the files `leaderboard` and `vaults`, and of `builder_fills`, the daily files behind `/v1/hyperliquid/apps`)
- `HYPERLIQUID_WEIGHT` (default: `1000`; request weight a minute this process may spend at Hyperliquid, 1 to 1200. Background requests stop at 70% of it. Hyperliquid allows 1,200 per IP address)
- `HYPERLIQUID_CONNECTIONS` (default: `7`; Hyperliquid connections this process may hold, 3 to 10, of which two are kept for its own sockets. Hyperliquid allows 10 per IP address)
- `SOLANA_RPC_URL` (default: `https://api.mainnet-beta.solana.com`; asked only with `CENSUS_STATE_PATH`); see [Census](#census)
- `CENSUS_LIGHTER_DAYS` (default: `90`; days of Lighter's trades the census begins with, 1 to 365); see [Census](#census)
- `CENSUS_STATE_PATH`, `CENSUS_READ` (default: unset, no census is taken); see [Census](#census). Like `RECORDER_PATH`, the first keeps the socket of Hyperliquid's perpetuals open without viewers
- `BINANCE_BASE_URL` (default: `https://fapi.binance.com`; default leaves other stock product hosts intact, custom gateways override all public product paths)
- `BYBIT_BASE_URL` (default: `https://api.bybit.com`)
- `ASTER_BASE_URL` (default: `https://fapi.asterdex.com`)
- `APEX_REST_BASE_URL` (default: `https://omni.apex.exchange/api`; includes `/api`)
- `APEX_WS_URL` (default: `wss://quote.omni.apex.exchange/realtime_public?v=2`; omit the connection timestamp, which Ferris generates per session)
- `BITFINEX_REST_BASE_URL` (default: `https://api-pub.bitfinex.com`; no `/v2` suffix)
- `BITFINEX_WS_URL` (default: `wss://api-pub.bitfinex.com/ws/2`)
- `KUCOIN_REST_BASE_URL` (default: `https://api.kucoin.com`; also serves the UTA paths)
- `KUCOIN_FUTURES_REST_BASE_URL` (default: `https://api-futures.kucoin.com`)
- `KUCOIN_WS_URL` (default: `wss://x-push-spot.kucoin.com`; stable owner identity, not the connected URL)
- `KUCOIN_FUTURES_WS_URL` (default: `wss://x-push-futures.kucoin.com`; stable owner identity)
- `NADO_GATEWAY_BASE_URL` (default: `https://gateway.prod.nado.xyz`; no version suffix)
- `NADO_ARCHIVE_BASE_URL` (default: `https://archive.prod.nado.xyz`; no version suffix)
- `NADO_WS_URL` (default: `wss://gateway.prod.nado.xyz/v1/subscribe`; production currently requires unsupported transport compression)
- `EXTENDED_REST_BASE_URL` (default: `https://api.starknet.extended.exchange/api/v1`; must end in `/api/v1` for stock signing)
- `EXTENDED_WS_URL` (default: `wss://api.starknet.extended.exchange/stream.extended.exchange/v1`)
- `PHOENIX_API_URL` (default: `https://perp-api.phoenix.trade`)
- `PHOENIX_WS_URL` (default: `wss://perp-api.phoenix.trade/v1/ws`)
- `TXFLOW_API_URL` (default: `https://rpc.txflow.com`; testnet `https://rpc.txflow-testnet.xyz`)
- `TXFLOW_WS_URL` (default: the network's `wss://…/ws`)
- `TXFLOW_API_WS_URL` (default: the network's `wss://…/api-ws`)
- `TXFLOW_NETWORK` (`mainnet` | `testnet`; derived from the API host, required for custom hosts; mixed-network URLs fail at startup)
- `VARIATIONAL_METADATA_URL` (default: `https://omni-client-api.prod.ap-northeast-1.variational.io/metadata/v2/stats`; the whole address, path included)
- `DEFILLAMA_BASE_URL` (default: `https://api.llama.fi`; root of DefiLlama's TVL API. A paid plan uses `https://pro-api.llama.fi/{KEY}/api`, which serves the same paths)
- `DEFILLAMA_STABLECOINS_BASE_URL` (default: `https://stablecoins.llama.fi`; on a paid plan `https://pro-api.llama.fi/{KEY}/stablecoins`)
- `DEFILLAMA_YIELDS_BASE_URL` (default: `https://yields.llama.fi`; on a paid plan `https://pro-api.llama.fi/{KEY}/yields`)
- `DEFILLAMA_CACHE_TTL_SECONDS` (default: `1800`; how long the protocol list, each protocol's TVL and the chains are reused before DefiLlama is asked again)
- `ETHOS_BASE_URL` (default: `https://api.ethos.network/api/v2`)
- `ETHOS_CLIENT_NAME` (default: `ferris-market-data-backend@<version>`; sent as `X-Ethos-Client`, which gives this server a rate limit of its own)
- `ETHOS_REQUESTS_PER_MINUTE` (default: `120`; upstream budget across all `/v1/ethos` routes)
- `FEAR_GREED_BASE_URL` (default: `https://api.alternative.me`; `/fng/` is appended)
- `FEAR_GREED_CACHE_TTL_SECONDS` (default: `3600`; longest the Fear & Greed history is reused; it is also refreshed shortly after each daily update)
- `TREASURY_BASE_URL` (default: `https://home.treasury.gov`; the US Treasury's yield curves, for the `us.yield.*`, `us.real-yield.*`, `us.spread.*` and `us.breakeven.10y` series of `/v1/series`)
- `NEWYORKFED_BASE_URL` (default: `https://markets.newyorkfed.org`), `FISCALDATA_BASE_URL` (default: `https://api.fiscaldata.treasury.gov/services/api/fiscal_service`) and `FEDERALRESERVE_BASE_URL` (default: `https://www.federalreserve.gov`): the Fed's rates and reverse repo, the Treasury's account, and the Fed's balance sheet and broad dollar index, for the other `us.*` series of `/v1/series`. The last also has the Fed's [events](#events)
- `CFTC_BASE_URL` (default: `https://publicreporting.cftc.gov`; who holds CME's bitcoin and ether futures, for the `asset.btc.cme-*` and `asset.eth.cme-*` series of `/v1/series`)
- `DERIBIT_BASE_URL` (default: `https://www.deribit.com/api/v2`; options and volatility. Those of Bybit use `BYBIT_BASE_URL`, those of Binance `https://eapi.binance.com` unless `BINANCE_BASE_URL` names a gateway)
- `GECKOTERMINAL_BASE_URL` (default: `https://api.geckoterminal.com/api/v2`)
- `GECKOTERMINAL_CACHE_TTL_SECONDS` (default: `300`; how long a chain's DEX pools are reused)
- `COINGECKO_BASE_URL` (default: `https://api.coingecko.com/api/v3`; the contracts behind the DEX pools, market caps and exchange volumes in `/v1/series`)
- `SEC_DATA_BASE_URL` (default: `https://data.sec.gov`) and `SEC_BASE_URL` (default: `https://www.sec.gov`): the filings behind the `asset.mstr.*` and `asset.bmnr.*` series of `/v1/series`, and from the second the SEC's press releases
- `MEMPOOL_BASE_URL` (default: `https://mempool.space/api`; a self-hosted mempool instance serves the same paths)
- `MEMPOOL_LIVE_TTL_SECONDS` (default: `30`; cache TTL for fees, mempool, latest blocks, the current epoch and `2h`/`24h` series)
- `MEMPOOL_CHART_TTL_SECONDS` (default: `600`; cache TTL for longer chart periods)
- `MEMPOOL_REQUESTS_PER_MINUTE` (default: `60`; upstream budget across all `/v1/bitcoin` routes)
- `FERRIS_CONTACT_EMAIL` (default: unset; how a source reaches whoever runs this server. Wikimedia asks for it, so without it `/v1/series` has no Wikipedia views. So does the SEC of everybody who reads its filings: without it the `asset.mstr.*` and `asset.bmnr.*` series end with `src/data/treasury_companies.csv`, and its press releases are not read. The Bureau of Labor Statistics refuses some addresses without it)
- `WIKIMEDIA_BASE_URL` (default: `https://wikimedia.org/api/rest_v1`; daily views of coins' Wikipedia articles)
- `HACKER_NEWS_BASE_URL` (default: `https://hn.algolia.com/api/v1`; stories a week about BTC and ETH)
- `ETHBEAT_BASE_URL` (default: `https://api.ethbeat.org/v1`; value secured by layer 2s and their transactions in `/v1/series`)
- `EVENTS` (default: unset; `1` reads the sources of [events](#events) and the [status of exchanges](#get-v1exchange-status))
- `NOTICES_OFF` (default: empty; exchanges whose notices are left out of the events, by id and separated by commas, such as `bybit,kucoin`)
- `BLS_BASE_URL`, `BLS_API_BASE_URL`, `BEA_BASE_URL` (defaults: `https://www.bls.gov`, `https://api.bls.gov`, `https://apps.bea.gov`; sources of [events](#events))
- `FORKCAST_BASE_URL` (default: `https://forkcast.org`; Ethereum's upgrades, `/api/upgrades.json` is appended)
- `SNAPSHOT_BASE_URL` (default: `https://hub.snapshot.org`; votes on protocols, `/graphql` is appended)
- `ETHEREUM_RPC_URL` (default: `https://ethereum-rpc.publicnode.com`; the node whose logs show large mints and burns of USDC and USDT. It has to send `blockTimestamp` in `eth_getLogs`)
- `UPBIT_BASE_URL` (default: `https://api.upbit.com/v1`) and `FRANKFURTER_BASE_URL` (default: `https://api.frankfurter.dev/v1`): the Korea premium in `/v1/series`
- `COINBASE_BASE_URL` (default: `https://api.exchange.coinbase.com`; the Coinbase premium in `/v1/series`)
- `EXPLORE21_KEY` (default: unset; a [free key](https://charts.explore21.com/data/key) for what bitcoin's holders paid. Without one the series of `/v1/series` have the days until 2026-12-26, which come with the program, and the newest one) and `EXPLORE21_BASE_URL` (default: `https://data.explore21.com/v1`)
- `COINMETRICS_BASE_URL` (default: `https://community-api.coinmetrics.io/v4`; exchange flows of BTC and ETH in `/v1/series`. The licence is CC BY-NC: name `coinmetrics` in `SOURCES_OFF` before charging for anything that shows them)
- `SERIES_CACHE_TTL_SECONDS` (default: unset; replaces how long each dataset of `/v1/series` is kept)
- `RECORDER_PATH`, `RECORDER_READ`, `RECORDER_JOBS` (default: unset, nothing is recorded); see [Recorder](#recorder)
- `LAYOUTS_ADMIN_KEY` (default: unset; a key of 24 characters or more that removes any [shared layout](#shared-layouts). A shorter one stops the start)
- `SOURCES_OFF` (default: empty; exchanges and sources to leave out, by id and separated by commas, such as `binance,coingecko`. The recorder skips an exchange named here, and its market history answers `501`; the routes of `defillama` and `ethos` answer `503 SOURCE_OFF`)
- `REQUEST_TIMEOUT_MS` (default: `10000`)
- `RUST_LOG` (default: `info`)
- `LIGHTER_REST_BASE_URL` (default: `https://mainnet.zklighter.elliot.ai`; CCXT catalog, snapshots, and statistics polling)
- `LIGHTER_WS_URL` (default: `wss://mainnet.zklighter.elliot.ai/stream`; CCXT Pro realtime and maintained statistics)

`TRADE_CACHE_CAPACITY_PER_COIN`, `TRADE_CACHE_RETENTION_MS`, and `TRADE_COLLECTOR_ENABLED` were removed with the Hyperliquid history collector.

`LIGHTER_MARKETS_URL` and `LIGHTER_MARKET_CATALOG_REFRESH_MS` were removed with the Explorer realtime catalog. Live identity now comes from CCXT metadata. `HYPERLIQUID_BASE_URL` also derives stock `/ws`; Binance/Bybit/Aster REST overrides do not override their stock public websocket hosts.

## Retired terminal tools

The direct-exchange terminal viewer and order-book probe were retired during the CCXT cutover. Use the backend HTTP/WS interfaces and smoke scripts below.

## Testing against a running server

These checks assume the backend is already running.

Quick smoke test script:

```bash
python scripts/smoke_endpoints.py --base-url http://127.0.0.1:8787
```

PowerShell-native smoke test (recommended on pure Windows):

```powershell
./scripts/smoke_endpoints.ps1 -BaseUrl http://127.0.0.1:8787
```

To print sample returned data (not just pass/fail checks):

```powershell
./scripts/smoke_endpoints.ps1 -BaseUrl http://127.0.0.1:8787 -ShowData
```

By default it waits up to 90 seconds for `/healthz` so you can run it while the backend is still compiling/starting.

If you want to disable waiting:

```bash
python scripts/smoke_endpoints.py --base-url http://127.0.0.1:8787 --wait-seconds 0
```

Optional overrides:

- `--exchange` (default `hyperliquid`)
- `--symbol` (default `BTC/USDC:USDC`)
- `--markets-exchange` (default `bybit`; used for `fetchMarkets` smoke check)

If you get `HTTP 404` on `/healthz`, you are likely hitting a different process on that port.

PowerShell quick fix (use a different port):

```powershell
$env:PORT = "8788"
cargo run
```

If you prefer `cmd.exe`, use quoted `set` syntax to avoid trailing-space env values:

```cmd
cmd /c "set \"PORT=8788\" && cargo run"
```

Then test:

```powershell
python scripts/smoke_endpoints.py --base-url http://127.0.0.1:8788
```

To find who already owns port 8787 on Windows:

```powershell
netstat -ano | findstr :8787
tasklist /FI "PID eq <PID_FROM_NETSTAT>"
```

Extended REST smoke workflow:

```bash
python scripts/smoke_endpoints.py --base-url http://127.0.0.1:8787 --exchange extended --symbol BTC/USD:USD --markets-exchange extended
```

For Extended live integration tests, set `FERRIS_TEST_EXCHANGE=extended`, `FERRIS_TEST_SYMBOL=BTC/USD:USD`, and `FERRIS_TEST_MARKETS_EXCHANGE=extended` before the command below.

Live integration tests (ignored by default):

```bash
cargo test --test live_endpoints -- --ignored
```

You can override target server and test market with env vars:

```bash
FERRIS_BASE_URL=http://127.0.0.1:8787 FERRIS_TEST_SYMBOL=ETH/USDC:USDC cargo test --test live_endpoints -- --ignored
```

Realtime websocket fanout integration test (self-contained; spins up mock upstream + backend in-process):

```bash
cargo test --test realtime_ws
```

Liquidations and forced-print markers. The first command is self-contained (Extended over `/v1/ws` and REST against a loopback fixture); the second covers the Binance and Bybit stock watchers against a loopback peer inside the crate, because their websocket URLs are not configurable from outside it; the last two talk to the real venues and are opt-in:

```bash
cargo test --test liquidations
cargo test --lib liquidations
cargo test --test liquidations live -- --ignored --nocapture
cargo test --test liquidations stock_probe -- --ignored --nocapture
```

## Release builds and Docker

The release artifact is built from the committed `Cargo.lock`; dependencies are pinned to stock `ccxt`/`ccxt-pro` `4.5.85` with only the eight registered venue features enabled and default features disabled.

Local release build:

```bash
cargo build --release --locked --bin ferris-market-data-backend
```

Container image (the Dockerfile pins the tested builder toolchain `rust:1.98.1-slim-bookworm`, copies `Cargo.toml`/`Cargo.lock`, and builds with `--locked`):

```bash
docker build -t ferris-market-data-backend .
docker run --rm -p 8787:8787 ferris-market-data-backend
```

Because the image copies the committed `Cargo.lock` and builds with `--locked`, it cannot resolve different dependency versions than the repository. The exact pinned toolchain version, not an unverified minimum, is what the release image uses. `.dockerignore` excludes root and nested `target` directories so local compiler artifacts and retired binaries cannot enter the build context. The container builds one backend binary with one Cargo job to bound build memory.

Phase 5 verification (2026-10-03): `docker build --tag ferris:phase5-review .` passed; image `a782887bb0d3` ran as `app` (uid/gid 1000). Its actual entrypoint passed health/capabilities, public Hyperliquid and local Extended stock HTTP/WS smoke, and SIGTERM with an active stream exited 0. The broader six-venue HTTP/WS/statistics checks and test results are in the [Phase 5 handoff](FERRIS_V2_PLAN.md#phase-5-handoff--final-integration--2026-10-03). Extended loopback does not establish public availability, and successful book delivery does not resolve the accepted stock synchronization defects.

Publishing and deployment are separate user decisions from the CCXT cutover. Deploy the built release artifact to replace the previous release; rollback restores that previous release. There is no embedded native-provider fallback to roll back to.

### Hosted Lattice deployment — 2026-10-03

The user authorized the production cutover for frontend testing. The existing
`latticeterminal.service` now runs the release executable extracted from the locked
`ferris:extended-user-agent-20261003` image (`06c9853b20c5`), not a container. Caddy remains
unchanged: `api.latticeterminal.com` proxies HTTP and WebSocket upgrades to
`127.0.0.1:8787`. The service loads `/root/Ferris/.env.prod`, is enabled at boot,
and retains its existing root user and restart-on-failure policy.

- HTTP: `https://api.latticeterminal.com`
- WebSocket: `wss://api.latticeterminal.com/v1/ws`
- Service executable: `/usr/local/lib/latticeterminal/current/ferris-market-data-backend`
- Active release: `/usr/local/lib/latticeterminal/releases/20261003-extended-06c9853b20c5/`
- Binary SHA-256: `efcf7fa8a85e4df6f5f8edf40c3f557b888d262b39f99cca080e4d8ca24579c5`
- Service: `systemctl status latticeterminal.service`; logs: `journalctl -u latticeterminal.service -f`

Public HTTPS snapshots/statistics and WSS trades/books/candles/statistics
snapshot+delta passed for Binance, Bybit, Hyperliquid, Aster and Lighter, except
the documented unsupported Lighter candles. CORS preflight and WebSocket origin
`http://localhost:5173` passed through the public edge. No frontend application
itself was run.

Extended header fix deployed 2026-10-03: public HTTPS health and catalog passed
(326 active perpetuals), BTC statistics returned all six fields with complete
coverage/no source failures, and REST books returned 20 bids/20 asks. Public
Hyperliquid WSS delivered successive 20-level books after the restart. The running
process executable and SHA-256 matched the new release. At that time stock Extended
WebSocket upgrades were rejected with 403 (CCXT-004); by 2026-12-09 they connect and
deliver trades, books and candles, and capabilities advertise them.

**Frontend caveat:** Binance's default `trade` stream can supply zero-price,
zero-size rows (`info.p="0"`, `info.q="0"`, `info.X="NA"`, `info.st=1`), faithfully
carried by stock CCXT. Do not treat these as executable-price prints. The explicit
`params: {"name":"aggTrade"}` stream delivered positive trade rows in the deployment
smoke, but changes aggregation semantics; it is not a silent server-side fallback.
See [CCXT-012](CCXT_KNOWN_ISSUES.md#ccxt-012).

For future updates, run this on the production host as root. It builds the current
working tree using the pinned Docker toolchain, installs an immutable release,
preserves `previous`, atomically switches `current`, and restarts the service.
Restarting disconnects existing WebSocket clients. Health is only a process check;
exercise the changed exchange endpoints afterward.

```bash
(
  set -eu
  cd /root/Ferris
  base=/usr/local/lib/latticeterminal
  rev=$(date -u +%Y%m%dT%H%M%SZ)
  image="ferris:release-$rev"
  release="$base/releases/$rev"
  docker build -t "$image" .
  container=$(docker create "$image")
  trap 'docker rm "$container" >/dev/null' EXIT
  install -d -m 755 "$release"
  docker cp "$container:/usr/local/bin/ferris-market-data-backend" "$release/"
  chmod 755 "$release/ferris-market-data-backend"
  ln -sfnT "$(readlink -f "$base/current")" "$base/previous"
  ln -s "$release" "$base/current-$rev"
  mv -Tf "$base/current-$rev" "$base/current"
  systemctl restart latticeterminal.service
  curl -fsS --max-time 10 https://api.latticeterminal.com/healthz
)
```

Restart only (does **not** rebuild or deploy source changes):

```bash
sudo systemctl restart latticeterminal.service
```

The `previous` symlink currently preserves `20261003-ccxt-a782887bb0d3`; its original
service unit is saved beside the executable. To roll back one release:

```bash
sudo ln -sfnT /usr/local/lib/latticeterminal/previous /usr/local/lib/latticeterminal/current-rollback
sudo mv -Tf /usr/local/lib/latticeterminal/current-rollback /usr/local/lib/latticeterminal/current
sudo systemctl restart latticeterminal.service
```

The original pre-CCXT rollback remains separately available:

Rollback artifacts (previous executable, original unit, environment snapshot and
a ready-to-install rollback unit) are in
`/usr/local/lib/latticeterminal/releases/20261003-pre-ccxt/`. The original unit's
build-directory path no longer exists, so use the prepared rollback unit rather
than reinstalling the original unit verbatim:

```bash
sudo install -m 644 /usr/local/lib/latticeterminal/releases/20261003-pre-ccxt/latticeterminal-rollback.service /etc/systemd/system/latticeterminal.service
sudo systemctl daemon-reload
sudo systemctl restart latticeterminal.service
```

The rollback unit was validated, not activated. The separately enabled, already
failed `ferris.service` pointed at nonexistent `/target/...` and `/.env.prod` paths;
it was backed up and disabled to leave only the Lattice service as the boot owner.


## Exchange maintenance

The backend supports the eight registered venues, including the Apex Omni and Bitfinex integrations. All REST snapshots, realtime streams, and statistics are acquired in `src/exchanges/ccxt` through stock `ccxt`/`ccxt-pro` `4.5.85`; use stock methods and the shared Ferris DTO/catalog boundary rather than add another handwritten HTTP adapter or raw stream parser. No native exchange module, synchronizer, terminal tool, or fallback path remains in the target backend. Additional venues require separate scope approval.

## Notes on Hyperliquid public trades

Hyperliquid public trades use CCXT's shipped `recentTrades` request and trade parser. The unified method in this pin selects user fills, so it is not used for public prints. There is no extra collector, ring buffer, or retained history configuration. `since` filters the short upstream window; it cannot recover older trades. `GET /v1/ws` remains the shared realtime interface.

### Binance realtime order books

Binance live books are owned by the stock CCXT Pro watcher per actual URL, at a fixed 1,000-level contract profile (5,000 for spot). There is no Ferris partial-depth selection (`5`/`10`/`20`) and no Ferris-built REST seed/diff synchronizer; display depth is a per-viewer top-N slice of the owned book and never limits the backing state. Requests with `levels`, `depth`, or `limit` up to 1,000 contracts / 5,000 spot are served from that owner; over-depth requests fail. The `nonce` field carries the stock update ID (`u`) and the timestamp is stock event time `E`, not the former native `T`. The accepted post-bridge `pu` continuity defect applies; see [CCXT_KNOWN_ISSUES.md](CCXT_KNOWN_ISSUES.md).

### Aster futures realtime streams

Aster live market data uses stock CCXT Pro through the same shared-URL owner and fanout as every other venue. The subscription requests are Ferris's own, because stock 4.5.93 sends them without stream names: `<id>@depth@100ms`, `<id>@aggTrade` and `<id>@kline_<timeframe>`, for perpetuals and spot. Changes that come in within 250 ms are sent as one request, which keeps a connection below Aster's limit of 10 messages a second. Ferris keeps the books itself (see [delivery and lifecycle](#delivery-and-lifecycle)), with 20 levels per side by default and at most 1,000. Realtime `params.levels`, `depth`, or `limit` select the displayed top-N view of the owned book; the `nonce` field carries stock provenance and is not proof of synchronization. Candles are read by the stock Pro parser like on the other supported venues; see the [depth table](#channels-and-book-depth) and the [realtime contract](#ccxt-realtime-contract).

REST defaults: trades 100 rows (maximum 1,000) and candles 200 (maximum 1,500), both capped per the venue limits above; `since` filters trades/candles and `params.until` or `endTime` supplies an upper bound. The catalog defaults to perpetuals and supports explicit stock product selection; `includeInactive` includes inactive rows of the selected product.

`ASTER_BASE_URL` (default `https://fapi.asterdex.com`) overrides the stock REST paths. Binance, Bybit, and Aster REST overrides do not override their stock public websocket hosts; frontend clients always connect through this backend's `/v1/ws`. Statistics use shared stock V3 REST polling, not a separate native stream.

