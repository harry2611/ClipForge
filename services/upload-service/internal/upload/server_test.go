package upload

import "testing"

func TestPartLength(t *testing.T) {
	for _, tc := range []struct {
		size int64
		n    int32
		want int64
	}{
		{1, 1, 1}, {10, 1, 10}, {10, 2, 0}, {11, 2, 1}, {20, 2, 10}, {20, 3, 0}, {20, 0, 0}, {20, -1, 0},
	} {
		if got := partLength(tc.size, 10, tc.n); got != tc.want {
			t.Errorf("size %d part %d: got %d, want %d", tc.size, tc.n, got, tc.want)
		}
	}
	if n := partCount(maxSize, partSize); n != 256 {
		t.Errorf("largest upload has %d parts", n)
	}
}
