'use strict';

const { calculateSimpleMovingAverage } = require('../indicators/simpleMovingAverage');

class CandleCloseWorkflow {
  constructor({
    fastPeriod = 5,
    logger,
    onWorkflowResult,
    orderExecutionGuard,
    slowPeriod = 20,
    store,
  }) {
    this.fastPeriod = fastPeriod;
    this.logger = logger;
    this.onWorkflowResult = onWorkflowResult;
    this.orderExecutionGuard = orderExecutionGuard;
    this.slowPeriod = slowPeriod;
    this.store = store;
  }

  run(candle) {
    const closedCandles = this.store.getCandles(candle.symbol, candle.interval, {
      finalOnly: true,
      limit: this.slowPeriod + 1,
    });

    const closes = closedCandles.map((entry) => entry.close);
    const previousCloses = closes.slice(0, -1);

    const indicators = {
      previousSmaFast: calculateSimpleMovingAverage(previousCloses, this.fastPeriod),
      previousSmaSlow: calculateSimpleMovingAverage(previousCloses, this.slowPeriod),
      smaFast: calculateSimpleMovingAverage(closes, this.fastPeriod),
      smaSlow: calculateSimpleMovingAverage(closes, this.slowPeriod),
    };

    let signal = 'none';

    if (
      indicators.smaFast !== null &&
      indicators.smaSlow !== null &&
      indicators.previousSmaFast !== null &&
      indicators.previousSmaSlow !== null
    ) {
      if (
        indicators.previousSmaFast <= indicators.previousSmaSlow &&
        indicators.smaFast > indicators.smaSlow
      ) {
        signal = 'bullish_cross';
      } else if (
        indicators.previousSmaFast >= indicators.previousSmaSlow &&
        indicators.smaFast < indicators.smaSlow
      ) {
        signal = 'bearish_cross';
      }
    }

    const execution = this.orderExecutionGuard.preview({
      action:
        signal === 'bullish_cross' ? 'buy' : signal === 'bearish_cross' ? 'sell' : 'none',
      interval: candle.interval,
      price: candle.close,
      signal,
      symbol: candle.symbol,
      timestamp: candle.closeTime,
    });

    const workflowResult = {
      candle,
      execution,
      indicators,
      signal,
    };

    this.logger.info('Candle close workflow completed', {
      close: candle.close,
      closeTime: candle.closeTime,
      executionStatus: execution.status,
      indicators,
      signal,
      symbol: candle.symbol,
    });

    if (typeof this.onWorkflowResult === 'function') {
      this.onWorkflowResult(workflowResult);
    }

    return workflowResult;
  }
}

module.exports = {
  CandleCloseWorkflow,
};
