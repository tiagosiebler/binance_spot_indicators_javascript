'use strict';

const { MainClient, WebsocketClient } = require('binance');

const { loadRuntimeConfig } = require('./config');
const { createLogger, createSdkLogger } = require('./lib/logging');
const { OrderExecutionGuard } = require('./orders/orderExecutionGuard');
const { BinanceSpotCandlePipeline } = require('./pipeline/binanceSpotCandlePipeline');
const { NoopSnapshotPersistence } = require('./persistence/noopSnapshotPersistence');
const { InMemoryCandleStore } = require('./store/inMemoryCandleStore');
const { CandleCloseWorkflow } = require('./strategy/candleCloseWorkflow');

async function main() {
  const config = loadRuntimeConfig(process.env);
  const logger = createLogger('app', config.logLevel);

  const restClient = new MainClient({
    beautifyResponses: true,
  });

  const wsClient = new WebsocketClient(
    {
      beautify: true,
    },
    createSdkLogger(logger),
  );

  const store = new InMemoryCandleStore({
    maxCandlesPerSeries: Math.max(config.backfillLimit * 2, 500),
  });

  const orderExecutionGuard = new OrderExecutionGuard({
    enableLiveOrders: false,
    logger,
    publicOnly: true,
  });

  const workflow = new CandleCloseWorkflow({
    logger,
    onWorkflowResult: (result) => {
      logger.info('Workflow event emitted', {
        closeTime: result.candle.closeTime,
        executionStatus: result.execution.status,
        signal: result.signal,
        symbol: result.candle.symbol,
      });
    },
    orderExecutionGuard,
    store,
  });

  const pipeline = new BinanceSpotCandlePipeline({
    config,
    logger,
    persistence: new NoopSnapshotPersistence(),
    restClient,
    store,
    workflow,
    wsClient,
  });

  const shutdown = async (signal) => {
    logger.info('Shutdown signal received', { signal });
    await pipeline.stop();
  };

  process.on('SIGINT', () => {
    shutdown('SIGINT').finally(() => process.exit(0));
  });

  process.on('SIGTERM', () => {
    shutdown('SIGTERM').finally(() => process.exit(0));
  });

  await pipeline.start();
}

if (require.main === module) {
  main().catch((error) => {
    const logger = createLogger('app', process.env.LOG_LEVEL || 'info');
    logger.error('Application failed to start', { error });
    process.exit(1);
  });
}

module.exports = {
  main,
};
