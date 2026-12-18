package engine

import (
	"os"
	"strconv"
	"time"
)

// timeScale shortens the engine's own waits, for the integration tests only:
// with STBUFFER_TIME_SCALE=0.25 each of them takes a quarter as long. Only the
// waits that the tests sit through use it; they keep their proportions.
var timeScale = func() float64 {
	if s, err := strconv.ParseFloat(os.Getenv("STBUFFER_TIME_SCALE"), 64); err == nil && s > 0 && s < 1 {
		return s
	}
	return 1
}()

func scaled(d time.Duration) time.Duration { return time.Duration(float64(d) * timeScale) }
