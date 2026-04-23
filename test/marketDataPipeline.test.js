'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { loadRuntimeConfig } = require('../src/config');
const { createLogger } = require('../src/lib/logging');
const { OrderExecutionGuard } = require('../src/orders/orderExecutionGuard');
const { BinanceSpotCandlePipeline } = require('../src/pipeline/binanceSpotCandlePipeline');
const { NoopSnapshotPersistence } = require('../src/persistence/noopSnapshotPersistence');
const { InMemoryCandleStore } = require('../src/store/inMemoryCandleStore');

const {
  FakeRestClient,
  FakeWsClient,
  buildRestKline,
  buildWsKline,
  createDeferred,
} = require('./helpers');

function createWorkflowSpy() {
  return {
    calls: [],
    run(candle) {
      const result = {
        candle,
        execution: {
          status: 'blocked',
        },
        signal: 'none',
      };

      this.calls.push(result);
      return result;
    },
  };
}

function createPipeline({ restHandler, now = () => 180_000 }) {
  const config = loadRuntimeConfig({
    BACKFILL_LIMIT: '10',
    BINANCE_INTERVAL: '1m',
    BINANCE_SYMBOL: 'BTCUSDT',
  });
  const logger = createLogger('test', 'error');
  const restClient = new FakeRestClient(restHandler);
  const wsClient = new FakeWsClient();
  const store = new InMemoryCandleStore();
  const workflow = createWorkflowSpy();

  const pipeline = new BinanceSpotCandlePipeline({
    config,
    logger,
    now,
    persistence: new NoopSnapshotPersistence(),
    restClient,
    store,
    workflow,
    wsClient,
  });

  return {
    pipeline,
    restClient,
    store,
    workflow,
    wsClient,
  };
}

test('public-only config starts without credentials', () => {
  const config = loadRuntimeConfig({});

  assert.equal(config.publicOnly, true);
  assert.equal(config.symbol, 'BTCUSDT');
  assert.equal(config.interval, '1m');
});

test('dry-run guard blocks live orders by default', () => {
  const logger = createLogger('test', 'error');
  const guard = new OrderExecutionGuard({
    enableLiveOrders: false,
    logger,
    publicOnly: true,
  });

  const result = guard.preview({
    action: 'buy',
    signal: 'bullish_cross',
    symbol: 'BTCUSDT',
  });

  assert.equal(result.status, 'blocked');
  assert.equal(result.reason, 'public_only_mode');
});

test('store skips duplicate and stale candle events', () => {
  const store = new InMemoryCandleStore();

  const initial = store.upsert({
    close: 101,
    closeTime: 59_999,
    eventTime: 30_000,
    final: false,
    high: 102,
    interval: '1m',
    low: 99,
    open: 100,
    openTime: 0,
    quoteVolume: 100,
    symbol: 'BTCUSDT',
    takerBuyBaseVolume: 0.5,
    takerBuyQuoteVolume: 50,
    trades: 10,
    volume: 1,
  });

  const finalized = store.upsert({
    close: 103,
    closeTime: 59_999,
    eventTime: 59_999,
    final: true,
    high: 104,
    interval: '1m',
    low: 99,
    open: 100,
    openTime: 0,
    quoteVolume: 100,
    symbol: 'BTCUSDT',
    takerBuyBaseVolume: 0.5,
    takerBuyQuoteVolume: 50,
    trades: 11,
    volume: 2,
  });

  const duplicate = store.upsert({
    ...finalized.candle,
  });

  store.upsert({
    close: 104,
    closeTime: 119_999,
    eventTime: 119_999,
    final: true,
    high: 105,
    interval: '1m',
    low: 102,
    open: 103,
    openTime: 60_000,
    quoteVolume: 120,
    symbol: 'BTCUSDT',
    takerBuyBaseVolume: 0.6,
    takerBuyQuoteVolume: 60,
    trades: 12,
    volume: 3,
  });

  const stale = store.upsert({
    close: 99,
    closeTime: -1,
    eventTime: -1,
    final: true,
    high: 100,
    interval: '1m',
    low: 98,
    open: 99,
    openTime: -60_000,
    quoteVolume: 80,
    symbol: 'BTCUSDT',
    takerBuyBaseVolume: 0.4,
    takerBuyQuoteVolume: 40,
    trades: 9,
    volume: 1,
  });

  assert.equal(initial.applied, true);
  assert.equal(finalized.closedTransition, true);
  assert.equal(duplicate.applied, false);
  assert.equal(duplicate.reason, 'duplicate');
  assert.equal(stale.applied, false);
  assert.equal(stale.reason, 'stale_past_candle');
});

test('pipeline waits for backfill completion before running candle-close workflow', async () => {
  const deferred = createDeferred();
  const { pipeline, restClient, store, workflow, wsClient } = createPipeline({
    now: () => 180_000,
    restHandler: async () => deferred.promise,
  });

  const startPromise = pipeline.start();

  wsClient.emit('response', {
    id: 1,
    request: {
      method: 'SUBSCRIBE',
      params: ['btcusdt@kline_1m'],
    },
    result: null,
  });

  wsClient.emit(
    'formattedMessage',
    buildWsKline({
      close: 105,
      eventTime: 179_999,
      final: true,
      high: 106,
      low: 100,
      open: 101,
      openTime: 120_000,
    }),
  );

  assert.equal(workflow.calls.length, 0);

  deferred.resolve([
    buildRestKline({
      close: 100,
      high: 101,
      low: 99,
      open: 99.5,
      openTime: 60_000,
    }),
  ]);

  await startPromise;

  assert.equal(restClient.calls.length, 1);
  assert.equal(workflow.calls.length, 1);
  assert.equal(workflow.calls[0].candle.openTime, 120_000);
  assert.equal(
    store.getLatest('BTCUSDT', '1m', { finalOnly: true }).openTime,
    120_000,
  );

  await pipeline.stop();
});

test('pipeline buffers during reconnect and resyncs after resubscribe acknowledgement', async () => {
  let callCount = 0;
  const { pipeline, restClient, workflow, wsClient } = createPipeline({
    now: () => 240_000,
    restHandler: async () => {
      callCount += 1;

      if (callCount === 1) {
        return [
          buildRestKline({
            close: 100,
            high: 101,
            low: 99,
            open: 99.5,
            openTime: 60_000,
          }),
        ];
      }

      return [
        buildRestKline({
          close: 102,
          high: 103,
          low: 101,
          open: 100,
          openTime: 120_000,
        }),
      ];
    },
  });

  const startPromise = pipeline.start();

  wsClient.emit('response', {
    id: 1,
    request: {
      method: 'SUBSCRIBE',
      params: ['btcusdt@kline_1m'],
    },
    result: null,
  });

  await startPromise;

  assert.equal(restClient.calls.length, 1);

  wsClient.emit('reconnecting', { wsKey: 'main' });
  wsClient.emit(
    'formattedMessage',
    buildWsKline({
      close: 104,
      eventTime: 239_999,
      final: true,
      high: 105,
      low: 101,
      open: 102,
      openTime: 180_000,
    }),
  );

  assert.equal(workflow.calls.length, 0);

  wsClient.emit('reconnected', { wsKey: 'main' });
  wsClient.emit('response', {
    id: 2,
    request: {
      method: 'SUBSCRIBE',
      params: ['btcusdt@kline_1m'],
    },
    result: null,
  });

  await new Promise((resolve) => setTimeout(resolve, 0));

  assert.equal(restClient.calls.length, 2);
  assert.equal(workflow.calls.length, 1);
  assert.equal(workflow.calls[0].candle.openTime, 180_000);

  await pipeline.stop();
});

test('pipeline stop closes websocket client cleanly', async () => {
  const { pipeline, wsClient } = createPipeline({
    restHandler: async () => [],
  });

  const startPromise = pipeline.start();

  wsClient.emit('response', {
    id: 1,
    request: {
      method: 'SUBSCRIBE',
      params: ['btcusdt@kline_1m'],
    },
    result: null,
  });

  await startPromise;
  await pipeline.stop();

  assert.equal(wsClient.closed, true);
});
