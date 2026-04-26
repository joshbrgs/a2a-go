// Copyright 2025 The A2A Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package workqueue

import (
	"math"
	"testing"
	"time"
)

func cappedDelayNanos(base, max time.Duration, attempt int) float64 {
	delay := float64(base) * math.Pow(2, float64(attempt))
	if delay > float64(max) {
		delay = float64(max)
	}
	return delay
}

func maxInclusiveNextDelay(base, max time.Duration, attempt int) time.Duration {
	delay := cappedDelayNanos(base, max, attempt)
	n := int64(delay + 1)
	if n <= 0 {
		return 0
	}
	return time.Duration(n - 1)
}

func TestExponentialReadBackoff_NextDelay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		attempt   int
		baseDelay time.Duration
		maxDelay  time.Duration
	}{
		{
			name:      "Base case attempt=1",
			attempt:   1,
			baseDelay: time.Second,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Zero attempt",
			attempt:   0,
			baseDelay: time.Second,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Large attempt",
			attempt:   10,
			baseDelay: time.Second,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Negative attempt",
			attempt:   -1,
			baseDelay: time.Second,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Zero base delay",
			attempt:   1,
			baseDelay: 0,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Small base delay",
			attempt:   1,
			baseDelay: 100 * time.Millisecond,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Large base delay",
			attempt:   1,
			baseDelay: 10 * time.Second,
			maxDelay:  30 * time.Second,
		},
		{
			name:      "Small max delay",
			attempt:   1,
			baseDelay: time.Second,
			maxDelay:  500 * time.Millisecond,
		},
		{
			name:      "Equal max delay",
			attempt:   1,
			baseDelay: time.Second,
			maxDelay:  time.Second,
		},
		{
			name:      "Large max delay",
			attempt:   1,
			baseDelay: time.Second,
			maxDelay:  5 * time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := &ExponentialReadBackoff{
				BaseDelay: tt.baseDelay,
				MaxDelay:  tt.maxDelay,
			}
			wantMax := maxInclusiveNextDelay(tt.baseDelay, tt.maxDelay, tt.attempt)

			const iterations = 100
			for i := 0; i < iterations; i++ {
				got := e.NextDelay(tt.attempt)
				if got < 0 || got > wantMax {
					t.Fatalf("e.NextDelay(%d) = %v, want in [0, %v]", tt.attempt, got, wantMax)
				}
			}
		})
	}
}
