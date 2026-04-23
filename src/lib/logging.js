'use strict';

const LEVEL_WEIGHT = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

function normaliseError(error) {
  if (!error) {
    return undefined;
  }

  if (error instanceof Error) {
    return {
      message: error.message,
      name: error.name,
      stack: error.stack,
    };
  }

  return error;
}

function sanitiseContext(context) {
  if (!context || typeof context !== 'object') {
    return context;
  }

  const next = {};

  for (const [key, value] of Object.entries(context)) {
    next[key] = key === 'error' || key === 'exception'
      ? normaliseError(value)
      : value;
  }

  return next;
}

function createLogger(scope, level = 'info') {
  const configuredLevel = LEVEL_WEIGHT[level] ? level : 'info';

  function shouldLog(method) {
    return LEVEL_WEIGHT[method] >= LEVEL_WEIGHT[configuredLevel];
  }

  function write(method, message, context) {
    if (!shouldLog(method)) {
      return;
    }

    const payload = {
      level: method.toUpperCase(),
      message,
      scope,
      time: new Date().toISOString(),
    };

    const safeContext = sanitiseContext(context);

    if (safeContext !== undefined) {
      payload.context = safeContext;
    }

    const line = JSON.stringify(payload);

    if (method === 'error') {
      console.error(line);
      return;
    }

    if (method === 'warn') {
      console.warn(line);
      return;
    }

    console.log(line);
  }

  return {
    debug(message, context) {
      write('debug', message, context);
    },
    error(message, context) {
      write('error', message, context);
    },
    info(message, context) {
      write('info', message, context);
    },
    warn(message, context) {
      write('warn', message, context);
    },
  };
}

function createSdkLogger(appLogger) {
  return {
    error(...params) {
      appLogger.error('binance-sdk error', { params });
    },
    info(...params) {
      appLogger.info('binance-sdk info', { params });
    },
    trace(...params) {
      appLogger.debug('binance-sdk trace', { params });
    },
  };
}

module.exports = {
  createLogger,
  createSdkLogger,
};
