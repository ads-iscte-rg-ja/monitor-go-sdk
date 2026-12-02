package monitorsdk

import "testing"

func TestStartTicksParsesTheStatLine(t *testing.T) {
	line := "4242 (odd) name (x) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 777 19 20\n"
	if ticks, ok := startTicks(line); !ok || ticks != 777 {
		t.Fatalf("got %d %v, want 777", ticks, ok)
	}
	for _, malformed := range []string{"", "4242 no parenthesis", "4242 (cmd) S 1 2", "4242 (cmd) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 x"} {
		if _, ok := startTicks(malformed); ok {
			t.Fatalf("%q parsed", malformed)
		}
	}
}
