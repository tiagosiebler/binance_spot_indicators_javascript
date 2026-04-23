# Binance Spot Candle Pipeline

This demo project was made entirely with OpenAI's Codex in a single prompt.

The prompt was provided by the [Siebly Prompt Framework](https://siebly.io/ai), a prompt generator designed to give your AI coding everything it needs to succeed in integrating with Crypto Exchange APIs without the complexity of authentication, request building, API schemas or WebSocket management. Please keep in mind that this is a proof of concept and should be treated as such.

Workflow:

- Visit the [Siebly Prompt Framework](https://siebly.io/ai#prompt-generator) generator.
- Describe what you're looking to build.
- Choose the exchange and the features you're looking to include.
- Copy the prompt provided.
- Make a new folder on your machine.
- Use Node's `npm init -y` to create a new node project. This step assumes that Node.js LTS was already installed, but your Agent should guide you if not.
- Open Codex (or your favourite coding agent) and paste the provided prompt.

---

## Summary

Public-only Binance spot market-data pipeline in Node.js. It backfills recent 1-minute `BTCUSDT` candles over REST, subscribes to live candle updates over the Binance `WebsocketClient`, keeps an in-memory candle store current, and runs indicator/strategy work only when a candle is finalized.

## Attribution

This project was made with the help of the [Siebly Prompt Framework](https://siebly.io/ai) for AI coding agents building with crypto exchanges and their APIs.

## Prerequisite

Node.js LTS is required. This project assumes Node is already installed before running any commands.

## What It Does

- Uses `MainClient.getKlines()` for recent closed-candle REST backfill.
- Uses `WebsocketClient.subscribeSpotKline(symbol, interval)` for live spot kline updates.
- Subscribes first, waits for the websocket `response` acknowledgement, then runs REST backfill.
- Buffers websocket kline events during startup and reconnects so workflows do not run on incomplete state.
- Replays buffered events after backfill, deduplicates stale or duplicate candle updates, and only runs the strategy loop when `kline.final === true`.
- Keeps storage behind a clear boundary with an in-memory implementation today and a swappable persistence seam for SQLite/Postgres/Redis later.
- Blocks any live-order intent by default. This repo does not submit orders.

## Install

```sh
npm install
```

## Run

```sh
npm start
```

The default runtime target is:

- Exchange: Binance spot
- Symbol: `BTCUSDT`
- Interval: `1m`
- Mode: public-only

## Environment

Optional environment variables:

```sh
BINANCE_SYMBOL=BTCUSDT
BINANCE_INTERVAL=1m
BACKFILL_LIMIT=250
LOG_LEVEL=info
STALE_STREAM_AFTER_MS=120000
PUBLIC_ONLY=true
ENABLE_LIVE_ORDERS=false
```

Notes:

- Public-only mode does not require API keys.
- If private/authenticated workflows are added later, secrets must come from environment variables or your secret manager. Do not commit secrets to files.
- `ENABLE_LIVE_ORDERS=true` is intentionally rejected in the current project shape.

## Tests

```sh
npm test
```

The test suite covers:

- public-only startup without credentials
- duplicate and stale candle handling
- startup backfill handoff before candle-close workflows run
- reconnect/resubscribe resync behavior
- dry-run/live-order blocking
- clean websocket shutdown

## Runtime Flow

1. The app attaches websocket listeners and requests the spot kline subscription.
2. It waits for the Binance websocket `response` event confirming the `SUBSCRIBE` request for `btcusdt@kline_1m`.
3. While startup or reconnect sync is in progress, websocket candle updates are buffered and not applied live.
4. REST backfill fetches recent closed candles only, normalizes them, and seeds the in-memory store.
5. Buffered websocket candle events are replayed in arrival order.
6. Once live processing is enabled, every candle update keeps the in-memory store current.
7. Indicator/strategy work runs only when a candle changes from open to finalized.

## Project Layout

- [src/index.js](/Volumes/Repositories/Private/Trading/tradertest/src/index.js): app entrypoint and shutdown wiring
- [src/pipeline/binanceSpotCandlePipeline.js](/Volumes/Repositories/Private/Trading/tradertest/src/pipeline/binanceSpotCandlePipeline.js): REST/websocket orchestration, buffering, reconnect resync, stale-stream logging
- [src/store/inMemoryCandleStore.js](/Volumes/Repositories/Private/Trading/tradertest/src/store/inMemoryCandleStore.js): swappable in-memory candle store
- [src/strategy/candleCloseWorkflow.js](/Volumes/Repositories/Private/Trading/tradertest/src/strategy/candleCloseWorkflow.js): indicator + strategy loop on candle close
- [src/orders/orderExecutionGuard.js](/Volumes/Repositories/Private/Trading/tradertest/src/orders/orderExecutionGuard.js): explicit live-order blocking boundary
- [src/persistence/noopSnapshotPersistence.js](/Volumes/Repositories/Private/Trading/tradertest/src/persistence/noopSnapshotPersistence.js): persistence seam placeholder

## Persistence Boundary

The current runtime keeps state in memory. To add persistence later, replace `NoopSnapshotPersistence` with an adapter that implements:

- `saveSnapshot(snapshot)`

The store surface is already separated from transport code and exposes:

- `upsert(candle)`
- `getLatest(symbol, interval, options)`
- `getCandles(symbol, interval, options)`
- `replayBufferedEvents(events, applyFn)`
- `snapshotState()`

## Logging

Visible log paths include:

- startup and subscription acknowledgement
- REST backfill start/finish
- websocket reconnect and resync
- stale stream detection
- REST rate-limit errors
- blocked live-order intents

## Primary Sources Used

- Binance SDK guide: `https://siebly.io/sdk/binance/javascript`
- Binance SDK repo: `https://github.com/tiagosiebler/binance`
- Endpoint map: `https://github.com/tiagosiebler/binance/blob/master/docs/endpointFunctionList.md`
- Websocket example: `https://github.com/tiagosiebler/binance/blob/master/examples/WebSockets/Public/ws-public.ts`
- Siebly websocket example: `https://github.com/sieblyio/crypto-api-examples/blob/master/examples/Binance/WebSockets/Public/ws-public-spot-trades.ts`

```
Disclaimer: AI is an exciting and promising technology, but content, prompts, code, examples, strategy ideas, and tool outputs produced with AI can be incomplete, incorrect, insecure, outdated, or unsuitable for your circumstances. Anything produced from these prompts or from any AI coding agent must be independently reviewed by qualified professionals before use. You are responsible for testing, security review, compliance review, exchange-rule review, credential controls, trading-risk controls, and any decision to deploy or rely on the resulting work. Siebly provides this page and generated prompt text for informational purposes only. They are not financial, investment, legal, security, compliance, or professional engineering advice. To the maximum extent permitted by law, Siebly accepts no responsibility for losses, claims, damages, failed orders, missed trades, security incidents, regulatory issues, or other consequences arising from AI-generated output, your prompts, your code, your trading strategy, or your implementation decisions.
```
