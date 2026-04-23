'use strict';

class NoopSnapshotPersistence {
  async saveSnapshot(snapshot) {
    return {
      reason: 'in_memory_only',
      savedAt: snapshot.generatedAt,
      seriesCount: snapshot.series.length,
      status: 'skipped',
    };
  }
}

module.exports = {
  NoopSnapshotPersistence,
};
