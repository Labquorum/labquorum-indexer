package indexer

import "sync/atomic"

// MetricsSnapshot holds point-in-time Soroban sync counters for Prometheus exposition.
type MetricsSnapshot struct {
	SyncRuns      int64
	SyncErrors    int64
	EventsIndexed int64
	LastSyncUnix  int64
}

// SyncMetrics records thread-safe sync loop counters without external metric dependencies.
type SyncMetrics struct {
	syncRuns      atomic.Int64
	syncErrors    atomic.Int64
	eventsIndexed atomic.Int64
	lastSyncUnix  atomic.Int64
}

func (m *SyncMetrics) IncSyncRuns() {
	m.syncRuns.Add(1)
}

func (m *SyncMetrics) IncSyncErrors() {
	m.syncErrors.Add(1)
}

func (m *SyncMetrics) IncEventsIndexed(delta int64) {
	m.eventsIndexed.Add(delta)
}

func (m *SyncMetrics) SetLastSyncUnix(unixTs int64) {
	m.lastSyncUnix.Store(unixTs)
}

func (m *SyncMetrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		SyncRuns:      m.syncRuns.Load(),
		SyncErrors:    m.syncErrors.Load(),
		EventsIndexed: m.eventsIndexed.Load(),
		LastSyncUnix:  m.lastSyncUnix.Load(),
	}
}
