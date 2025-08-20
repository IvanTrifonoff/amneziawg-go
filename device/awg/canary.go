package awg

import (
	"context"
	"math"
	"sync"
	"time"
)

// CanaryProfile describes the shape of a probe.
// Minimal viable set for initial implementation.
type CanaryProfile struct {
	Name        string
	MinSize     int
	MaxSize     int
	PaddingMode string // e.g. "uniform" (placeholder for future)
	TagStrategy string // e.g. "current", "altA" (placeholder)
}

type CanaryConfig struct {
	Enabled   bool
	Interval  time.Duration
	Jitter    time.Duration
	BudgetPct float64 // max share of traffic used for canaries (not enforced yet)

	Window       time.Duration // rolling window for stats
	LossDeltaPct float64       // allowed delta vs baseline
	RTTDeltaPct  float64
	Cooldown     time.Duration

	Profiles     []CanaryProfile // includes "baseline" and alternatives
	Current      string          // current working profile name
	BaselineName string          // name of baseline profile
}

type ProbeResult struct {
	Profile   string
	SentAt    time.Time
	RTT       time.Duration
	Delivered bool
	ICMPSeen  bool
	RSTSeen   bool
}

type Stats struct {
	Count   int
	Loss    float64 // [0..100] percent
	RTTP95  time.Duration
	Updated time.Time
}

type Prober interface {
	SendProbe(ctx context.Context, p CanaryProfile) (ProbeResult, error)
}

type Observer interface {
	OnResult(r ProbeResult)
	Stats(profile string) Stats
}

type DecisionEngine struct {
	cfg        CanaryConfig
	observer   Observer
	switchFn   func(nextProfile string)
	lastSwitch time.Time
	current    string
	mu         sync.Mutex
}

func NewDecisionEngine(cfg CanaryConfig, obs Observer, switchFn func(string)) *DecisionEngine {
	return &DecisionEngine{
		cfg:        cfg,
		observer:   obs,
		switchFn:   switchFn,
		lastSwitch: time.Time{},
		current:    cfg.Current,
	}
}

func (d *DecisionEngine) ShouldSwitch(now time.Time) (string, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.cfg.Enabled {
		return "", false
	}
	if !d.lastSwitch.IsZero() && now.Sub(d.lastSwitch) < d.cfg.Cooldown {
		return "", false
	}

	b := d.observer.Stats(d.cfg.BaselineName)
	c := d.observer.Stats(d.current)
	if b.Count < 10 || c.Count < 10 { // need some data
		return "", false
	}

	lossDelta := c.Loss - b.Loss
	var rttDeltaPct float64
	if b.RTTP95 > 0 {
		rttDeltaPct = (float64(c.RTTP95-b.RTTP95) / float64(b.RTTP95)) * 100
	} else if c.RTTP95 > 0 {
		rttDeltaPct = math.Inf(1)
	}

	if lossDelta > d.cfg.LossDeltaPct || rttDeltaPct > d.cfg.RTTDeltaPct {
		// pick first alternative profile different from current and baseline
		for _, p := range d.cfg.Profiles {
			if p.Name != d.current && p.Name != d.cfg.BaselineName {
				return p.Name, true
			}
		}
	}
	return "", false
}

func (d *DecisionEngine) Switched(next string, when time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.current = next
	d.lastSwitch = when
}
