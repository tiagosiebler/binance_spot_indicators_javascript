'use strict';

const { candleKey, isSameCandleState } = require('../domain/candles');

class InMemoryCandleStore {
  constructor({ maxCandlesPerSeries = 1_000 } = {}) {
    this.maxCandlesPerSeries = maxCandlesPerSeries;
    this.series = new Map();
  }

  getSeriesKey(symbol, interval) {
    return `${symbol}:${interval}`;
  }

  ensureSeries(symbol, interval) {
    const seriesKey = this.getSeriesKey(symbol, interval);

    if (!this.series.has(seriesKey)) {
      this.series.set(seriesKey, {
        candlesByOpenTime: new Map(),
        interval,
        latestFinalizedOpenTime: null,
        latestOpenTime: null,
        openTimes: [],
        symbol,
      });
    }

    return this.series.get(seriesKey);
  }

  refreshSeriesMetadata(series) {
    series.latestOpenTime = series.openTimes.length
      ? series.openTimes[series.openTimes.length - 1]
      : null;

    series.latestFinalizedOpenTime = null;

    for (let index = series.openTimes.length - 1; index >= 0; index -= 1) {
      const openTime = series.openTimes[index];
      const candle = series.candlesByOpenTime.get(openTime);

      if (candle?.final) {
        series.latestFinalizedOpenTime = openTime;
        break;
      }
    }
  }

  insertOpenTime(series, openTime) {
    if (series.openTimes.includes(openTime)) {
      return;
    }

    series.openTimes.push(openTime);
    series.openTimes.sort((left, right) => left - right);

    while (series.openTimes.length > this.maxCandlesPerSeries) {
      const removedOpenTime = series.openTimes.shift();
      series.candlesByOpenTime.delete(removedOpenTime);
    }

    this.refreshSeriesMetadata(series);
  }

  upsert(candle) {
    const series = this.ensureSeries(candle.symbol, candle.interval);
    const existing = series.candlesByOpenTime.get(candle.openTime);

    if (
      !existing &&
      candle.final &&
      series.latestFinalizedOpenTime !== null &&
      candle.openTime < series.latestFinalizedOpenTime
    ) {
      return {
        applied: false,
        candle,
        reason: 'stale_past_candle',
      };
    }

    if (existing) {
      if (existing.final && !candle.final) {
        return {
          applied: false,
          candle: existing,
          reason: 'final_regression',
        };
      }

      if ((existing.eventTime || existing.closeTime) > (candle.eventTime || candle.closeTime)) {
        return {
          applied: false,
          candle: existing,
          reason: 'stale_event',
        };
      }

      if (isSameCandleState(existing, candle)) {
        return {
          applied: false,
          candle: existing,
          reason: 'duplicate',
        };
      }
    }

    const nextCandle = {
      ...existing,
      ...candle,
      key: candleKey(candle.symbol, candle.interval, candle.openTime),
    };

    series.candlesByOpenTime.set(candle.openTime, nextCandle);

    if (!existing) {
      this.insertOpenTime(series, candle.openTime);
    } else {
      this.refreshSeriesMetadata(series);
    }

    return {
      applied: true,
      candle: nextCandle,
      closedTransition: Boolean(!existing?.final && nextCandle.final),
      reason: existing ? 'updated' : 'inserted',
    };
  }

  getLatest(symbol, interval, { finalOnly = false } = {}) {
    const series = this.series.get(this.getSeriesKey(symbol, interval));

    if (!series || series.openTimes.length === 0) {
      return null;
    }

    if (!finalOnly) {
      return series.candlesByOpenTime.get(series.latestOpenTime) || null;
    }

    if (series.latestFinalizedOpenTime === null) {
      return null;
    }

    return series.candlesByOpenTime.get(series.latestFinalizedOpenTime) || null;
  }

  getCandles(symbol, interval, { finalOnly = false, limit } = {}) {
    const series = this.series.get(this.getSeriesKey(symbol, interval));

    if (!series) {
      return [];
    }

    const candles = series.openTimes
      .map((openTime) => series.candlesByOpenTime.get(openTime))
      .filter(Boolean)
      .filter((candle) => (finalOnly ? candle.final : true));

    if (!limit || candles.length <= limit) {
      return candles;
    }

    return candles.slice(-limit);
  }

  replayBufferedEvents(bufferedCandles, applyCandle) {
    const results = [];

    for (const candle of bufferedCandles) {
      results.push(applyCandle(candle));
    }

    return {
      count: bufferedCandles.length,
      results,
    };
  }

  snapshotState() {
    const series = [];

    for (const entry of this.series.values()) {
      series.push({
        candleCount: entry.openTimes.length,
        candles: entry.openTimes.map((openTime) => entry.candlesByOpenTime.get(openTime)),
        interval: entry.interval,
        latestFinalizedOpenTime: entry.latestFinalizedOpenTime,
        latestOpenTime: entry.latestOpenTime,
        symbol: entry.symbol,
      });
    }

    return {
      generatedAt: new Date().toISOString(),
      series,
    };
  }
}

module.exports = {
  InMemoryCandleStore,
};
