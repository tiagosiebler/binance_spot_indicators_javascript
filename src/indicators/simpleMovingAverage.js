'use strict';

function calculateSimpleMovingAverage(values, period) {
  if (values.length < period) {
    return null;
  }

  const window = values.slice(-period);
  const total = window.reduce((sum, value) => sum + value, 0);
  return total / period;
}

module.exports = {
  calculateSimpleMovingAverage,
};
