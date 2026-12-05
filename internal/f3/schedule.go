package f3

import (
	"math"
	"math/rand"
	"time"
)

// Schedule produces open-loop arrival intervals and payload choices. It is
// deterministic for a given seed and is used only by the generator goroutine,
// so it needs no lock.
type Schedule struct {
	rng     *rand.Rand
	rate    float64
	arrival string
}

// NewSchedule builds a deterministic schedule.
func NewSchedule(seed int64, rate float64, arrival string) *Schedule {
	return &Schedule{rng: rand.New(rand.NewSource(seed)), rate: rate, arrival: arrival}
}

// NextInterval returns the next inter-arrival duration. The generator uses
// this independently of response completions; a slow service must not lower
// the offered rate.
func (s *Schedule) NextInterval() time.Duration {
	var seconds float64
	if s.arrival == "fixed" {
		seconds = 1.0 / s.rate
	} else {
		u := s.rng.Float64()
		if u == 0 {
			u = math.SmallestNonzeroFloat64
		}
		seconds = -math.Log(1.0-u) / s.rate
	}
	interval := time.Duration(seconds * float64(time.Second))
	if interval < time.Nanosecond {
		return time.Nanosecond
	}
	return interval
}

// ChoosePayload returns one payload size according to the frozen mix.
func (s *Schedule) ChoosePayload(sizes []int, mix []float64) int {
	r := s.rng.Float64()
	cumulative := 0.0
	for index, weight := range mix {
		cumulative += weight
		if r <= cumulative {
			return sizes[index]
		}
	}
	return sizes[len(sizes)-1]
}
