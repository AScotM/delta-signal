package main

import "testing"

func TestProtectedBaseline(t *testing.T) {
	b := newBaselines()
	for i := 0; i < 20; i++ {
		b.Check("cpu", 10, 20, 3)
	}
	_, a := b.Check("cpu", 90, 20, 3)
	if !a || b.Metrics["cpu"].Mean != 10 {
		t.Fatal("baseline contamination")
	}
}
func TestRolling(t *testing.T) {
	b := newBaselines()
	b.History = 5
	b.Learn = true
	for i := 0; i < 10; i++ {
		b.Check("x", float64(i), 2, 3)
	}
	if b.Metrics["x"].Count != 5 || b.Metrics["x"].Mean != 7 {
		t.Fatal("rolling window")
	}
}
