package backoff

import (
	"math"
	"math/rand"
	"time"
)

type Backoff struct {
	Base   time.Duration
	Max    time.Duration
	Factor float64
}

func NewBackoff(base, max time.Duration) *Backoff {
	return &Backoff{
		Base:   base,
		Max:    max,
		Factor: 2.0,
	}
}

func (b *Backoff) Duration(attempt int) time.Duration {
	temp := float64(b.Base) * math.Pow(b.Factor, float64(attempt))
	dur := time.Duration(temp)
	if dur > b.Max {
		dur = b.Max
	}

	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	if dur <= 0 {
		return b.Base
	}
	jittered := r.Int63n(int64(dur))
	return time.Duration(jittered)
}
