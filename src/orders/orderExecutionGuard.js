'use strict';

class OrderExecutionGuard {
  constructor({ enableLiveOrders = false, logger, publicOnly = true }) {
    this.enableLiveOrders = enableLiveOrders;
    this.logger = logger;
    this.publicOnly = publicOnly;
  }

  preview(intent) {
    if (!intent || intent.signal === 'none') {
      return {
        status: 'no_action',
      };
    }

    if (this.publicOnly) {
      const result = {
        intent,
        reason: 'public_only_mode',
        status: 'blocked',
      };

      this.logger.warn('Live order request blocked', result);
      return result;
    }

    if (!this.enableLiveOrders) {
      const result = {
        intent,
        reason: 'live_orders_disabled',
        status: 'blocked',
      };

      this.logger.warn('Live order request blocked', result);
      return result;
    }

    throw new Error(
      'Live order execution is not implemented in this project. Add an execution gateway explicitly before enabling it.',
    );
  }
}

module.exports = {
  OrderExecutionGuard,
};
