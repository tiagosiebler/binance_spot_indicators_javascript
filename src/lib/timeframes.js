'use strict';

const INTERVAL_TO_MS = {
  '1s': 1_000,
  '1m': 60_000,
  '3m': 3 * 60_000,
  '5m': 5 * 60_000,
  '15m': 15 * 60_000,
  '30m': 30 * 60_000,
  '1h': 60 * 60_000,
  '2h': 2 * 60 * 60_000,
  '4h': 4 * 60 * 60_000,
  '6h': 6 * 60 * 60_000,
  '8h': 8 * 60 * 60_000,
  '12h': 12 * 60 * 60_000,
  '1d': 24 * 60 * 60_000,
  '3d': 3 * 24 * 60 * 60_000,
  '1w': 7 * 24 * 60 * 60_000,
  '1M': 30 * 24 * 60 * 60_000,
};

function intervalToMs(interval) {
  const intervalMs = INTERVAL_TO_MS[interval];

  if (!intervalMs) {
    throw new Error(`Unsupported Binance interval: ${interval}`);
  }

  return intervalMs;
}

function getCurrentIntervalOpenTime(nowMs, interval) {
  const intervalMs = intervalToMs(interval);
  return Math.floor(nowMs / intervalMs) * intervalMs;
}

function getLatestClosedBoundary(nowMs, interval) {
  return getCurrentIntervalOpenTime(nowMs, interval) - 1;
}

function formatTimestamp(timestamp) {
  return new Date(timestamp).toISOString();
}

module.exports = {
  formatTimestamp,
  getCurrentIntervalOpenTime,
  getLatestClosedBoundary,
  intervalToMs,
};
