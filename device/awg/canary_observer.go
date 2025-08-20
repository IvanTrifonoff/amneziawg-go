package awg

import (
	"sort"
	"sync"
	"time"
)

type rollingObserver struct {
	mu      sync.Mutex
	window  time.Duration
	buckets map[string][]ProbeResult
}

func NewRollingObserver(window time.Duration) Observer {
	return &rollingObserver{
		window:  window,
		buckets: make(map[string][]ProbeResult),
	}
}

func (o *rollingObserver) OnResult(r ProbeResult) {
	o.mu.Lock()
	defer o.mu.Unlock()
	arr := o.buckets[r.Profile]
	arr = append(arr, r)
	o.buckets[r.Profile] = arr
	o.compactLocked(time.Now())
}

func (o *rollingObserver) Stats(profile string) Stats {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	o.compactLocked(now)
	arr := o.buckets[profile]
	if len(arr) == 0 {
		return Stats{}
	}
	var sent, delivered int
	var rtts []time.Duration
	for _, r := range arr {
		sent++
		if r.Delivered {
			delivered++
			rtts = append(rtts, r.RTT)
		}
	}
	loss := 0.0
	if sent > 0 {
		loss = float64(sent-delivered) / float64(sent) * 100
	}
	p95 := percentileDuration(rtts, 95)
	return Stats{
		Count:   sent,
		Loss:    loss,
		RTTP95:  p95,
		Updated: now,
	}
}

func (o *rollingObserver) compactLocked(now time.Time) {
	cut := now.Add(-o.window)
	for k, arr := range o.buckets {
		j := 0
		for _, r := range arr {
			if r.SentAt.After(cut) {
				arr[j] = r
				j++
			}
		}
		arr = arr[:j]
		o.buckets[k] = arr
	}
}

func percentileDuration(values []time.Duration, p int) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	idx := (len(values)*p+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return values[idx]
}
