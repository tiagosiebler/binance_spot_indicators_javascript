'use strict';

function candleKey(symbol, interval, openTime) {
  return `${symbol}:${interval}:${openTime}`;
}

function normaliseRestKline(symbol, interval, kline) {
  return {
    close: Number(kline[4]),
    closeTime: Number(kline[6]),
    eventTime: Number(kline[6]),
    final: true,
    high: Number(kline[2]),
    interval,
    low: Number(kline[3]),
    open: Number(kline[1]),
    openTime: Number(kline[0]),
    quoteVolume: Number(kline[7]),
    source: 'rest',
    symbol,
    takerBuyBaseVolume: Number(kline[9]),
    takerBuyQuoteVolume: Number(kline[10]),
    trades: Number(kline[8]),
    volume: Number(kline[5]),
  };
}

function normaliseWsKline(message) {
  return {
    close: Number(message.kline.close),
    closeTime: Number(message.kline.endTime),
    eventTime: Number(message.eventTime),
    final: Boolean(message.kline.final),
    high: Number(message.kline.high),
    interval: message.kline.interval,
    low: Number(message.kline.low),
    open: Number(message.kline.open),
    openTime: Number(message.kline.startTime),
    quoteVolume: Number(message.kline.quoteVolume),
    source: 'websocket',
    symbol: message.symbol,
    takerBuyBaseVolume: Number(message.kline.volumeActive),
    takerBuyQuoteVolume: Number(message.kline.quoteVolumeActive),
    trades: Number(message.kline.trades),
    volume: Number(message.kline.volume),
  };
}

function isSameCandleState(left, right) {
  return (
    left.close === right.close &&
    left.closeTime === right.closeTime &&
    left.final === right.final &&
    left.high === right.high &&
    left.interval === right.interval &&
    left.low === right.low &&
    left.open === right.open &&
    left.openTime === right.openTime &&
    left.quoteVolume === right.quoteVolume &&
    left.symbol === right.symbol &&
    left.takerBuyBaseVolume === right.takerBuyBaseVolume &&
    left.takerBuyQuoteVolume === right.takerBuyQuoteVolume &&
    left.trades === right.trades &&
    left.volume === right.volume
  );
}

module.exports = {
  candleKey,
  isSameCandleState,
  normaliseRestKline,
  normaliseWsKline,
};
