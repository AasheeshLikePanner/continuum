package migration

import (
	"encoding/json"
	"fmt"

	"github.com/aasheesh/continuum/internal/telemetry"
)

// MetricsPayload carries the old owner's migration observations to the new
// owner. The handoff histogram and counters are otherwise lost when V1 exits,
// which would make the final process report zero cost for the migration it just
// completed. Histogram buckets are transferred losslessly.
type MetricsPayload struct {
	Handoff telemetry.HistogramState `json:"handoff"`
	Batch   telemetry.HistogramState `json:"batch"`
	Counters CounterState            `json:"counters"`
}

type CounterState struct {
	MigrationBatches   int64 `json:"migration_batches"`
	MigrationConns     int64 `json:"migration_conns"`
	MigrationBytes     int64 `json:"migration_bytes"`
	MigrationAborts    int64 `json:"migration_aborts"`
	MigrationAmbiguous int64 `json:"migration_ambiguous"`
	ListenerTransfers  int64 `json:"listener_transfers"`
	MissedSchedules int64 `json:"missed_schedules"`
	MetricsTransfers int64 `json:"metrics_transfers"`
	ClientFrames int64 `json:"client_frames"`
	ServerFrames int64 `json:"server_frames"`
	CombinedWrites int64 `json:"combined_writes"`
}

func (c *Coordinator) metricsPayload() MetricsPayload {
	return MetricsPayload{
		Handoff: c.stats.Handoff.State(),
		Batch:   c.stats.Batch.State(),
		Counters: CounterState{
			MigrationBatches:   c.stats.Counters.MigrationBatches.Load(),
			MigrationConns:     c.stats.Counters.MigrationConns.Load(),
			MigrationBytes:     c.stats.Counters.MigrationBytes.Load(),
			MigrationAborts:    c.stats.Counters.MigrationAborts.Load(),
			MigrationAmbiguous: c.stats.Counters.MigrationAmbiguous.Load(),
			ListenerTransfers:  c.stats.Counters.ListenerTransfers.Load(),
			MissedSchedules:c.stats.Counters.MissedSchedules.Load(),
			MetricsTransfers:c.stats.Counters.MetricsTransfers.Load()+1,
			ClientFrames:c.stats.Counters.ClientFrames.Load(),
			ServerFrames:c.stats.Counters.ServerFrames.Load(),
			CombinedWrites:c.stats.Counters.CombinedWrites.Load(),
		},
	}
}

func (c *Coordinator) sendMetrics(ctrl *Control) error {
	b, err := json.Marshal(c.metricsPayload())
	if err != nil {
		return err
	}
	return ctrl.Send(MsgMetrics, 0, b, nil)
}

func (a *Agent) mergeMetrics(payload []byte) error {
	var mp MetricsPayload
	if err := json.Unmarshal(payload, &mp); err != nil {
		return fmt.Errorf("agent: decode metrics: %w", err)
	}
	if err := a.opts.Stats.Handoff.MergeState(mp.Handoff); err != nil {
		return err
	}
	if err := a.opts.Stats.Batch.MergeState(mp.Batch); err != nil {
		return err
	}
	a.opts.Stats.Counters.MigrationBatches.Add(mp.Counters.MigrationBatches)
	a.opts.Stats.Counters.MigrationConns.Add(mp.Counters.MigrationConns)
	a.opts.Stats.Counters.MigrationBytes.Add(mp.Counters.MigrationBytes)
	a.opts.Stats.Counters.MigrationAborts.Add(mp.Counters.MigrationAborts)
	a.opts.Stats.Counters.MigrationAmbiguous.Add(mp.Counters.MigrationAmbiguous)
	a.opts.Stats.Counters.ListenerTransfers.Add(mp.Counters.ListenerTransfers)
	a.opts.Stats.Counters.MissedSchedules.Add(mp.Counters.MissedSchedules)
	a.opts.Stats.Counters.MetricsTransfers.Add(mp.Counters.MetricsTransfers)
	a.opts.Stats.Counters.ClientFrames.Add(mp.Counters.ClientFrames)
	a.opts.Stats.Counters.ServerFrames.Add(mp.Counters.ServerFrames)
	a.opts.Stats.Counters.CombinedWrites.Add(mp.Counters.CombinedWrites)
	return nil
}
