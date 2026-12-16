package engine

import (
	"testing"
	"time"
)

func TestMeter(t *testing.T) {
	var m meter
	t0 := time.Unix(1_000_000, 0)
	if got := m.rate(t0); got != 0 {
		t.Errorf("unused: %d", got)
	}
	for i := range 30 { // 1000 B/s in two parts
		m.add(400, t0.Add(time.Duration(i)*time.Second))
		m.add(600, t0.Add(time.Duration(i)*time.Second+900*time.Millisecond))
	}
	for _, c := range []struct {
		after time.Duration
		want  int64
	}{
		{29*time.Second + 950*time.Millisecond, 1000}, // the running second does not count yet
		{30 * time.Second, 1000},
		{35 * time.Second, 500},
		{40 * time.Second, 0},
		{time.Hour, 0},
	} {
		if got := m.rate(t0.Add(c.after)); got != c.want {
			t.Errorf("after %v: %d, want %d", c.after, got, c.want)
		}
	}
}
