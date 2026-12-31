package workflow

import "testing"

func TestCounterIdentityAndValidation(t *testing.T) {
	if CounterKey("a/b", "c") == CounterKey("a", "b/c") || CounterKey("a", "x") == CounterKey("a", "y") {
		t.Fatal("logical keys collide")
	}
	d := Definition{ID: "test", Tasks: []TaskDefinition{{ID: "count", Name: "orders", Type: Increment}}}
	engine := Engine{}
	if _, err := engine.validate(d, false); err == nil {
		t.Fatal("accepted without durable distribution")
	}
	if _, err := engine.validate(d, true); err != nil {
		t.Fatal(err)
	}
	d.Tasks[0].Name = " "
	if _, err := engine.validate(d, true); err == nil {
		t.Fatal("accepted blank counter name")
	}
}
