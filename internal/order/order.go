// Package order creates sortable string keys so a card can move
// between two others without renumbering the rest.
package order

import (
	"errors"
	"strings"
)

var ErrBadKey = errors.New("invalid position keys")

func valid(k string) bool {
	return k == "" || (strings.Trim(k, "abcdefghijklmnopqrstuvwxyz") == "" && !strings.HasSuffix(k, "a"))
}

// Between returns a key that sorts after a and before b.
// An empty a means "start of list", an empty b means "end of list".
func Between(a, b string) (string, error) {
	if !valid(a) || !valid(b) || (b != "" && a >= b) {
		return "", ErrBadKey
	}
	var out []byte
	for i := 0; ; i++ {
		lo, hi := 0, 26
		if i < len(a) {
			lo = int(a[i] - 'a')
		}
		if b != "" && i < len(b) {
			hi = int(b[i] - 'a')
		}
		if hi-lo > 1 {
			return string(append(out, byte('a'+(lo+hi)/2))), nil
		}
		out = append(out, byte('a'+lo))
		if hi > lo {
			b = "" // already smaller than b, so no upper limit from here on
		}
	}
}