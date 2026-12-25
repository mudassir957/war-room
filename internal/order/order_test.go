package order

import (
	"math/rand"
	"slices"
	"testing"
)

func TestBetweenKeepsOrder(t *testing.T) {
	var keys []string
	for range 2000 {
		i := rand.Intn(len(keys) + 1)
		var a, b string
		if i > 0 {
			a = keys[i-1]
		}
		if i < len(keys) {
			b = keys[i]
		}
		k, err := Between(a, b)
		if err != nil || k <= a || (b != "" && k >= b) {
			t.Fatalf("Between(%q, %q) = %q, %v", a, b, k, err)
		}
		keys = slices.Insert(keys, i, k)
	}
}