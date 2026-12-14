package cpuhours

import (
	"testing"
	"time"

	"github.com/cyverse-de/resource-usage-api/db"
	"github.com/guregu/null"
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

func TestSuspendedTotal(t *testing.T) {
	calc := time.Date(2026, 12, 8, 15, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		seconds     float64
		suspendedAt null.Time
		want        time.Duration
	}{
		{"no suspensions", 0, null.Time{}, 0},
		{"finished suspensions only", 3600, null.Time{}, time.Hour},
		{"an open suspension counts up to the calculation time", 3600, null.TimeFrom(calc.Add(-2 * time.Hour)), 3 * time.Hour},
		{"an open suspension after the calculation time adds nothing", 0, null.TimeFrom(calc.Add(time.Minute)), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &db.Analysis{SuspendedSeconds: tt.seconds, SuspendedAt: tt.suspendedAt}
			if got := suspendedTotal(a, calc); got != tt.want {
				t.Errorf("suspendedTotal() = %s, want %s", got, tt.want)
			}
		})
	}
}
