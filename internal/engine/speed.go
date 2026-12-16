package engine

import (
	"sync"
	"time"
)

// speedWindow is how many whole seconds a speed is averaged over. Data comes
// in blocks of at least 128 KiB, so a shorter window jumps about on slow links.
const speedWindow = 10

// meter measures a transfer speed. The zero value is ready to use.
type meter struct {
	mu    sync.Mutex
	secs  [speedWindow + 1]int64 // which second each bucket counts
	bytes [speedWindow + 1]int64
}

func (m *meter) add(n int, now time.Time) {
	sec := now.Unix()
	i := sec % int64(len(m.secs))
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.secs[i] != sec {
		m.secs[i], m.bytes[i] = sec, 0
	}
	m.bytes[i] += int64(n)
}

// rate returns bytes per second over the last speedWindow complete seconds.
func (m *meter) rate(now time.Time) int64 {
	sec := now.Unix()
	m.mu.Lock()
	defer m.mu.Unlock()
	var sum int64
	for i, s := range m.secs {
		if s < sec && s >= sec-speedWindow {
			sum += m.bytes[i]
		}
	}
	return sum / speedWindow
}
