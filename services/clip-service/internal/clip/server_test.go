package clip

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestValidateRange(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start, end int64
		ok         bool
	}{
		{"shortest", 0, 5_000, true},
		{"longest", 1_000, 61_000, true},
		{"too short", 0, 4_999, false},
		{"too long", 0, 60_001, false},
		{"reversed", 10_000, 1_000, false},
		{"negative start", -1, 10_000, false},
		{"overflow", math.MinInt64, math.MaxInt64, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateRange(tc.start, tc.end); (err == nil) != tc.ok {
				t.Fatalf("got %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestCursor(t *testing.T) {
	now, id := time.Now().UTC().Truncate(time.Microsecond), uuid.New()
	gotT, gotID, err := decodeCursor(encodeCursor(now, id))
	if err != nil || !gotT.Equal(now) || gotID != id {
		t.Fatalf("round trip: %v %v %v", gotT, gotID, err)
	}
	for _, bad := range []string{"!!!", "YWJj", "MTIz"} {
		if _, _, err := decodeCursor(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
