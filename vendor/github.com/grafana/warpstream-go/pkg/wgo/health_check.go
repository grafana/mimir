package wgo

import "errors"

// HealthCheckConfig holds the per-agent "is this agent unhealthy?" signals
// shared by every component that reads cluster stats. Both the Hedger
// (which decides when to fire a fallback request) and the Demoter (which
// decides when to reroute away from an agent and probe it occasionally)
// classify an agent's health using the same definitions:
//
//   - SlowMultiplier / MaxSlowFraction define what "slow" means and when
//     widespread slowness suppresses single-agent action.
//   - FaultyThreshold / MaxFaultyFraction define what "faulty" means and
//     when widespread faults suppress single-agent action.
//
// Keeping these in one struct avoids the bug-prone situation of the
// Hedger and Demoter disagreeing on "is agent X unhealthy?" because the
// operator forgot to keep two sets of flags in sync.
type HealthCheckConfig struct {
	// SlowMultiplier marks an agent as slow when its window-average
	// latency exceeds the cluster baseline (the mean of the per-agent
	// latencies) by this factor. Must be >= 1. Near 1, agents just above the
	// mean count as slow, so normal latency differences can push the slow
	// fraction over MaxSlowFraction and suppress proactive hedging; raise
	// MaxSlowFraction with it. MaxSlowFraction of 1 disables that guard.
	// Suppression covers proactive hedging only: retries after a failed primary
	// and immediate hedges for demoted-agent probes remain possible.
	SlowMultiplier float64

	// MaxSlowFraction suppresses slow-based action when the fraction of slow
	// agents exceeds it — a widespread latency issue should not be made worse
	// by amplifying load. The effective threshold is max(MaxSlowFraction, 1/N),
	// where N is the number of agents with a measured latency, so in a small
	// cluster one slow agent never trips it. 1 disables this guard.
	MaxSlowFraction float64

	// FaultyThreshold marks an agent as faulty when its window error
	// rate exceeds this absolute fraction (in (0,1]).
	FaultyThreshold float64

	// MaxFaultyFraction suppresses faulty-based action when the fraction of
	// faulty agents exceeds it — a cluster-wide error spike should not be made
	// worse by removing most of the pool. The effective threshold is
	// max(MaxFaultyFraction, 1/N), where N is the number of agents with any
	// request in the window, so in a small cluster one faulty agent never trips
	// it.
	MaxFaultyFraction float64
}

// Validate returns an error if the config is invalid.
func (c *HealthCheckConfig) Validate() error {
	if c.SlowMultiplier < 1 {
		return errors.New("health check slow multiplier must be >= 1")
	}
	if c.MaxSlowFraction < 0 || c.MaxSlowFraction > 1 {
		return errors.New("health check max slow fraction must be between 0 and 1")
	}
	if c.FaultyThreshold <= 0 || c.FaultyThreshold > 1 {
		return errors.New("health check faulty threshold must be greater than 0 and at most 1")
	}
	if c.MaxFaultyFraction < 0 || c.MaxFaultyFraction > 1 {
		return errors.New("health check max faulty fraction must be between 0 and 1")
	}
	return nil
}
