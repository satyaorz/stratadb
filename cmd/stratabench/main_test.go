package main

import "testing"

func TestPercentiles(t *testing.T) {
	if summarize(nil) != (summary{}) {
		t.Fatal("no samples")
	}
	if summarize([]int64{3, 1, 4, 2}) != (summary{4, 2, 4, 4}) {
		t.Fatal("wrong nearest rank")
	}
}
