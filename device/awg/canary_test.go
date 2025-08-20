package awg

import (
	"context"
	"testing"
	"time"
)

type mockProber struct{}

func (m mockProber) SendProbe(ctx context.Context, p CanaryProfile) (ProbeResult, error) {
	return ProbeResult{Profile: p.Name, SentAt: time.Now(), Delivered: true, RTT: 30 * time.Millisecond}, nil
}

func TestDecisionEngine_SwitchOnLossDelta(t *testing.T) {
	obs := NewRollingObserver(2 * time.Minute)
	cfg := CanaryConfig{
		Enabled:      true,
		Interval:     10 * time.Second,
		Window:       time.Minute,
		LossDeltaPct: 5,
		RTTDeltaPct:  100,
		Cooldown:     time.Second,
		Profiles:     []CanaryProfile{{Name: "baseline"}, {Name: "current"}, {Name: "altA"}},
		Current:      "current",
		BaselineName: "baseline",
	}
	// feed baseline with perfect delivery
	for i := 0; i < 50; i++ {
		obs.OnResult(ProbeResult{Profile: "baseline", SentAt: time.Now(), Delivered: true, RTT: 10 * time.Millisecond})
	}
	// feed current with 20% loss
	for i := 0; i < 50; i++ {
		delivered := i%5 != 0
		rtt := 10 * time.Millisecond
		if !delivered {
			rtt = 0
		}
		obs.OnResult(ProbeResult{Profile: "current", SentAt: time.Now(), Delivered: delivered, RTT: rtt})
	}

	engine := NewDecisionEngine(cfg, obs, func(string) {})
	next, ok := engine.ShouldSwitch(time.Now())
	if !ok {
		t.Fatalf("expected switch recommendation, got none")
	}
	if next == "" || next == "current" || next == "baseline" {
		t.Fatalf("unexpected next profile: %q", next)
	}
}
