package cpuhours

import (
	"testing"
	"time"
)

func TestBillableDuration(t *testing.T) {
	start := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	end := start.Add(5 * time.Hour)

	tests := []struct {
		name      string
		basis     time.Time
		suspended time.Duration
		want      time.Duration
	}{
		{"never suspended", start, 0, 5 * time.Hour},
		{"suspended time isn't billed", start, 2 * time.Hour, 3 * time.Hour},
		{"a later pass ignores the suspended total", end.Add(-time.Minute), 2 * time.Hour, time.Minute},
		{"suspended longer than the run bills nothing", start, 6 * time.Hour, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := billableDuration(start, tt.basis, end, tt.suspended); got != tt.want {
				t.Errorf("billableDuration() = %s, want %s", got, tt.want)
			}
		})
	}
}
