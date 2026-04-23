'use strict';

const { intervalToMs } = require('./lib/timeframes');

function parseBoolean(value, defaultValue) {
  if (value === undefined) {
    return defaultValue;
  }

  return value === 'true';
}

function parseInteger(value, defaultValue, label) {
  if (value === undefined) {
    return defaultValue;
  }

  const parsed = Number.parseInt(value, 10);

  if (!Number.isInteger(parsed) || parsed <= 0) {
    throw new Error(`${label} must be a positive integer`);
  }

  return parsed;
}

function loadRuntimeConfig(env = process.env) {
  const symbol = (env.BINANCE_SYMBOL || 'BTCUSDT').toUpperCase();
  const interval = env.BINANCE_INTERVAL || '1m';
  const publicOnly = parseBoolean(env.PUBLIC_ONLY, true);
  const enableLiveOrders = parseBoolean(env.ENABLE_LIVE_ORDERS, false);
  const backfillLimit = parseInteger(env.BACKFILL_LIMIT, 250, 'BACKFILL_LIMIT');
  const staleStreamAfterMs = env.STALE_STREAM_AFTER_MS
    ? parseInteger(env.STALE_STREAM_AFTER_MS, 0, 'STALE_STREAM_AFTER_MS')
    : null;
  const logLevel = env.LOG_LEVEL || 'info';
  const intervalMs = intervalToMs(interval);

  if (!publicOnly) {
    throw new Error(
      'This project is currently wired for public-only market data. Keep PUBLIC_ONLY=true unless you explicitly add a private-mode client path.',
    );
  }

  if (enableLiveOrders) {
    throw new Error(
      'ENABLE_LIVE_ORDERS cannot be true in this public-only project. Add an execution gateway explicitly before enabling live orders.',
    );
  }

  return {
    backfillLimit,
    interval,
    intervalMs,
    logLevel,
    product: 'spot',
    publicOnly,
    staleStreamAfterMs: staleStreamAfterMs || Math.max(intervalMs * 2, 90_000),
    symbol,
  };
}

module.exports = {
  loadRuntimeConfig,
};
