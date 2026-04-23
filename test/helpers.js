'use strict';

const { EventEmitter } = require('events');

class FakeRestClient {
  constructor(handler) {
    this.calls = [];
    this.handler = handler;
  }

  async getKlines(params) {
    this.calls.push(params);
    return this.handler(params);
  }
}

class FakeWsClient extends EventEmitter {
  constructor() {
    super();
    this.closed = false;
    this.subscriptions = [];
  }

  async subscribeSpotKline(symbol, interval) {
    this.subscriptions.push({ interval, symbol });
    return true;
  }

  closeAll() {
    this.closed = true;
  }
}

function createDeferred() {
  let resolve;
  let reject;

  const promise = new Promise((promiseResolve, promiseReject) => {
    resolve = promiseResolve;
    reject = promiseReject;
  });

  return {
    promise,
    reject,
    resolve,
  };
}

function buildRestKline({
  close,
  high,
  low,
  open,
  openTime,
  trades = 10,
  volume = '1.0',
}) {
  return [
    openTime,
    String(open),
    String(high),
    String(low),
    String(close),
    String(volume),
    openTime + 59_999,
    '100.0',
    trades,
    '0.4',
    '40.0',
    '0',
  ];
}

function buildWsKline({
  close,
  eventTime,
  final = false,
  high,
  interval = '1m',
  low,
  open,
  openTime,
  symbol = 'BTCUSDT',
  volume = 1,
}) {
  return {
    eventType: 'kline',
    eventTime,
    symbol,
    kline: {
      close,
      endTime: openTime + 59_999,
      final,
      firstTradeId: 1,
      high,
      ignored: 0,
      interval,
      lastTradeId: 10,
      low,
      open,
      quoteVolume: volume * close,
      quoteVolumeActive: volume * close * 0.5,
      startTime: openTime,
      symbol,
      trades: 10,
      volume,
      volumeActive: volume * 0.5,
    },
  };
}

module.exports = {
  FakeRestClient,
  FakeWsClient,
  buildRestKline,
  buildWsKline,
  createDeferred,
};
