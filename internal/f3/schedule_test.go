package f3

import "testing"

func TestScheduleIsDeterministic(t *testing.T) {
	first := NewSchedule(42, 20, "poisson")
	second := NewSchedule(42, 20, "poisson")
	for index := 0; index < 100; index++ {
		if got, want := first.NextInterval(), second.NextInterval(); got != want {
			t.Fatalf("interval %d: got %s, want %s", index, got, want)
		}
	}
}

func TestIntervalsArePositive(t *testing.T) {
	for _, arrival := range []string{"poisson", "fixed"} {
		schedule := NewSchedule(7, 20, arrival)
		for index := 0; index < 1000; index++ {
			if interval := schedule.NextInterval(); interval <= 0 {
				t.Fatalf("%s interval %d is %s", arrival, index, interval)
			}
		}
	}
}

func TestChoosePayloadUsesTheMix(t *testing.T) {
	schedule := NewSchedule(1, 1, "fixed")
	sizes := []int{256, 1024}
	mix := []float64{0.5, 0.5}
	counts := map[int]int{}
	for index := 0; index < 10_000; index++ {
		size := schedule.ChoosePayload(sizes, mix)
		if size != 256 && size != 1024 {
			t.Fatalf("unexpected payload %d", size)
		}
		counts[size]++
	}
	if counts[256] == 0 || counts[1024] == 0 {
		t.Fatalf("mix did not produce both payloads: %v", counts)
	}
}
