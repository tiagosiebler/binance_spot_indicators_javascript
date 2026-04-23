'use strict';

const { EventEmitter } = require('events');
const { isWsFormattedKline } = require('binance');

const { formatTimestamp, getLatestClosedBoundary } = require('../lib/timeframes');
const { normaliseRestKline, normaliseWsKline } = require('../domain/candles');

class BinanceSpotCandlePipeline extends EventEmitter {
  constructor({
    config,
    logger,
    persistence,
    restClient,
    store,
    workflow,
    wsClient,
    now = () => Date.now(),
  }) {
    super();

    this.config = config;
    this.logger = logger;
    this.persistence = persistence;
    this.restClient = restClient;
    this.store = store;
    this.workflow = workflow;
    this.wsClient = wsClient;
    this.now = now;

    this.subscriptionTopic = `${config.symbol.toLowerCase()}@kline_${config.interval}`;
    this.wsKey = 'main';

    this.awaitingReconnectAck = false;
    this.backfillComplete = false;
    this.buffer = [];
    this.bufferSequence = 0;
    this.currentSyncPromise = null;
    this.lastWsMessageAt = 0;
    this.liveProcessingEnabled = false;
    this.pendingSubscriptionAck = null;
    this.reconnectSyncFallbackTimer = null;
    this.staleTimer = null;
    this.status = 'idle';
    this.stopping = false;

    this.boundHandlers = {
      exception: (event) => this.handleException(event),
      formattedMessage: (message) => this.handleFormattedMessage(message),
      open: (event) => this.handleOpen(event),
      reconnected: (event) => this.handleReconnected(event),
      reconnecting: (event) => this.handleReconnecting(event),
      response: (response) => this.handleResponse(response),
    };
  }

  async start() {
    if (this.status !== 'idle') {
      return this;
    }

    this.attachWsListeners();
    this.status = 'starting';
    this.liveProcessingEnabled = false;

    this.logger.info('Starting Binance spot candle pipeline', {
      interval: this.config.interval,
      product: this.config.product,
      publicOnly: this.config.publicOnly,
      symbol: this.config.symbol,
      topic: this.subscriptionTopic,
    });

    const subscriptionAckPromise = this.waitForSubscriptionAck('startup');
    await this.wsClient.subscribeSpotKline(this.config.symbol, this.config.interval);
    await subscriptionAckPromise;
    await this.runSync('startup');

    this.startStaleStreamMonitor();
    this.status = 'live';

    this.logger.info('Pipeline is live', {
      latestClosed: this.store.getLatest(this.config.symbol, this.config.interval, {
        finalOnly: true,
      })?.closeTime || null,
      symbol: this.config.symbol,
    });

    return this;
  }

  async stop() {
    if (this.stopping || this.status === 'stopped') {
      return;
    }

    this.stopping = true;
    this.liveProcessingEnabled = false;
    this.status = 'stopped';

    this.clearTimers();
    this.detachWsListeners();

    if (typeof this.wsClient.closeAll === 'function') {
      this.wsClient.closeAll();
    } else if (typeof this.wsClient.close === 'function') {
      this.wsClient.close(this.wsKey);
    }

    this.logger.info('Pipeline stopped', {
      bufferedEvents: this.buffer.length,
      symbol: this.config.symbol,
    });
  }

  attachWsListeners() {
    for (const [eventName, handler] of Object.entries(this.boundHandlers)) {
      this.wsClient.on(eventName, handler);
    }
  }

  detachWsListeners() {
    for (const [eventName, handler] of Object.entries(this.boundHandlers)) {
      if (typeof this.wsClient.off === 'function') {
        this.wsClient.off(eventName, handler);
      } else if (typeof this.wsClient.removeListener === 'function') {
        this.wsClient.removeListener(eventName, handler);
      }
    }
  }

  clearTimers() {
    if (this.staleTimer) {
      clearInterval(this.staleTimer);
      this.staleTimer = null;
    }

    if (this.reconnectSyncFallbackTimer) {
      clearTimeout(this.reconnectSyncFallbackTimer);
      this.reconnectSyncFallbackTimer = null;
    }

    if (this.pendingSubscriptionAck?.timer) {
      clearTimeout(this.pendingSubscriptionAck.timer);
    }

    this.pendingSubscriptionAck = null;
  }

  waitForSubscriptionAck(reason) {
    if (this.pendingSubscriptionAck) {
      clearTimeout(this.pendingSubscriptionAck.timer);
    }

    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingSubscriptionAck = null;
        reject(
          new Error(
            `Timed out waiting for Binance websocket subscription acknowledgement (${reason})`,
          ),
        );
      }, 15_000);
      timer.unref?.();

      this.pendingSubscriptionAck = {
        reason,
        reject,
        resolve,
        timer,
      };
    });
  }

  resolvePendingSubscriptionAck(response) {
    if (!this.pendingSubscriptionAck) {
      return;
    }

    clearTimeout(this.pendingSubscriptionAck.timer);
    this.pendingSubscriptionAck.resolve(response);
    this.pendingSubscriptionAck = null;
  }

  scheduleReconnectSyncFallback() {
    if (this.reconnectSyncFallbackTimer) {
      clearTimeout(this.reconnectSyncFallbackTimer);
    }

    this.reconnectSyncFallbackTimer = setTimeout(() => {
      this.reconnectSyncFallbackTimer = null;

      if (!this.awaitingReconnectAck || this.stopping) {
        return;
      }

      this.logger.warn('Reconnect subscribe acknowledgement timed out, forcing resync anyway', {
        symbol: this.config.symbol,
        topic: this.subscriptionTopic,
      });

      this.awaitingReconnectAck = false;
      this.runSync('reconnect-timeout').catch((error) => {
        this.logger.error('Reconnect fallback sync failed', { error });
      });
    }, 10_000);
    this.reconnectSyncFallbackTimer.unref?.();
  }

  async runSync(reason) {
    if (this.currentSyncPromise) {
      return this.currentSyncPromise;
    }

    this.currentSyncPromise = this.runSyncInternal(reason).finally(() => {
      this.currentSyncPromise = null;
    });

    return this.currentSyncPromise;
  }

  async runSyncInternal(reason) {
    this.liveProcessingEnabled = false;
    this.status = 'backfilling';

    this.logger.info('Starting backfill sync', {
      bufferedEvents: this.buffer.length,
      reason,
      symbol: this.config.symbol,
    });

    const backfilledCandles = await this.fetchBackfillCandles();

    for (const candle of backfilledCandles) {
      this.store.upsert(candle);
    }

    this.backfillComplete = true;

    const replayResult = this.store.replayBufferedEvents(
      this.buffer
        .splice(0)
        .sort((left, right) => left.sequence - right.sequence)
        .map((entry) => entry.candle),
      (candle) => this.applyCandle(candle, 'buffer'),
    );

    await this.persistence.saveSnapshot(this.store.snapshotState());

    this.liveProcessingEnabled = true;
    this.status = 'live';

    this.logger.info('Backfill sync complete', {
      backfilledCandles: backfilledCandles.length,
      latestClosedTime: this.store.getLatest(this.config.symbol, this.config.interval, {
        finalOnly: true,
      })?.closeTime || null,
      reason,
      replayedBufferedEvents: replayResult.count,
      symbol: this.config.symbol,
    });

    return {
      backfilledCandles,
      replayResult,
    };
  }

  async fetchBackfillCandles() {
    const endTime = getLatestClosedBoundary(this.now(), this.config.interval);
    const latestClosed = this.store.getLatest(this.config.symbol, this.config.interval, {
      finalOnly: true,
    });

    const request = {
      endTime,
      interval: this.config.interval,
      limit: this.config.backfillLimit,
      symbol: this.config.symbol,
    };

    if (latestClosed) {
      request.startTime = latestClosed.openTime;
    }

    try {
      const klines = await this.restClient.getKlines(request);
      return klines.map((kline) => normaliseRestKline(this.config.symbol, this.config.interval, kline));
    } catch (error) {
      const message = String(error?.message || error);
      const rateLimited =
        error?.status === 429 ||
        error?.code === 429 ||
        message.includes('429') ||
        message.toLowerCase().includes('rate limit');

      if (rateLimited) {
        this.logger.warn('REST backfill hit a rate-limit path', {
          error,
          request,
        });
      } else {
        this.logger.error('REST backfill failed', {
          error,
          request,
        });
      }

      throw error;
    }
  }

  applyCandle(candle, source) {
    const result = this.store.upsert(candle);

    if (!result.applied) {
      this.logger.debug('Skipped candle update', {
        closeTime: candle.closeTime,
        openTime: candle.openTime,
        reason: result.reason,
        source,
        symbol: candle.symbol,
      });
      return result;
    }

    if (result.closedTransition && this.backfillComplete) {
      const workflowResult = this.workflow.run(result.candle);

      this.emit('candleClosed', {
        candle: result.candle,
        source,
      });

      this.emit('workflow', workflowResult);
    }

    return result;
  }

  startStaleStreamMonitor() {
    if (this.staleTimer) {
      clearInterval(this.staleTimer);
    }

    this.staleTimer = setInterval(() => {
      if (!this.liveProcessingEnabled || this.stopping || this.lastWsMessageAt === 0) {
        return;
      }

      const ageMs = this.now() - this.lastWsMessageAt;

      if (ageMs >= this.config.staleStreamAfterMs) {
        this.logger.warn('Websocket stream looks stale', {
          lastMessageAt: formatTimestamp(this.lastWsMessageAt),
          staleForMs: ageMs,
          symbol: this.config.symbol,
          topic: this.subscriptionTopic,
        });
      }
    }, Math.min(this.config.staleStreamAfterMs, 30_000));
    this.staleTimer.unref?.();
  }

  handleOpen(event) {
    this.logger.info('Websocket connection opened', {
      wsKey: event.wsKey,
      wsUrl: event.wsUrl,
    });
  }

  handleReconnecting(event) {
    if (this.stopping) {
      return;
    }

    this.liveProcessingEnabled = false;
    this.status = 'reconnecting';

    this.logger.warn('Websocket reconnecting', {
      symbol: this.config.symbol,
      topic: this.subscriptionTopic,
      wsKey: event?.wsKey,
    });
  }

  handleReconnected(event) {
    if (this.stopping) {
      return;
    }

    this.awaitingReconnectAck = true;
    this.status = 'awaiting_resubscribe';
    this.scheduleReconnectSyncFallback();

    this.logger.info('Websocket reconnected, waiting for resubscribe acknowledgement', {
      symbol: this.config.symbol,
      topic: this.subscriptionTopic,
      wsKey: event?.wsKey,
    });
  }

  handleException(event) {
    this.logger.error('Websocket exception observed', {
      error: event,
      symbol: this.config.symbol,
      topic: this.subscriptionTopic,
    });
  }

  handleResponse(response) {
    const request = response?.request;
    const requestedTopics = request?.params;

    if (
      request?.method === 'SUBSCRIBE' &&
      Array.isArray(requestedTopics) &&
      requestedTopics.includes(this.subscriptionTopic)
    ) {
      this.logger.info('Subscription acknowledged', {
        requestId: response.id,
        result: response.result,
        symbol: this.config.symbol,
        topic: this.subscriptionTopic,
      });

      this.resolvePendingSubscriptionAck(response);

      if (this.awaitingReconnectAck) {
        this.awaitingReconnectAck = false;

        if (this.reconnectSyncFallbackTimer) {
          clearTimeout(this.reconnectSyncFallbackTimer);
          this.reconnectSyncFallbackTimer = null;
        }

        this.runSync('reconnect').catch((error) => {
          this.logger.error('Reconnect sync failed', { error });
        });
      }
    }
  }

  handleFormattedMessage(message) {
    if (!isWsFormattedKline(message)) {
      return;
    }

    if (
      message.symbol !== this.config.symbol ||
      message.kline.interval !== this.config.interval
    ) {
      return;
    }

    this.lastWsMessageAt = this.now();

    const candle = normaliseWsKline(message);

    if (!this.liveProcessingEnabled) {
      this.buffer.push({
        candle,
        sequence: this.bufferSequence += 1,
      });

      return;
    }

    this.applyCandle(candle, 'live');
  }
}

module.exports = {
  BinanceSpotCandlePipeline,
};
