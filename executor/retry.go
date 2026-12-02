package executor

import (
	"math"
	"math/rand"
	"time"
)

func BackoffDelay(base, maximum time.Duration, attempt int, random ...func() float64) time.Duration {
	if base <= 0 || maximum <= 0 {
		return 0
	}
	if base > maximum {
		base = maximum
	}
	if attempt < 1 {
		attempt = 1
	}

	delay := base
	for remaining := attempt - 1; remaining > 0 && delay < maximum; remaining-- {
		if delay > maximum/2 {
			delay = maximum
			break
		}
		delay *= 2
	}
	if delay > maximum {
		delay = maximum
	}

	sample := rand.Float64()
	if len(random) > 0 && random[0] != nil {
		sample = random[0]()
	}
	if math.IsNaN(sample) || sample <= 0 {
		return 0
	}
	if sample >= 1 {
		sample = 1
	}
	jittered := float64(delay) * sample
	if jittered >= float64(delay) {
		return delay
	}
	return time.Duration(jittered)
}
