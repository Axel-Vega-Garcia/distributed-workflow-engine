package workflow

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

func task(id string, deps ...string) TaskDefinition {
	return TaskDefinition{ID: id, DependsOn: deps}
}

func TestGraphOrder(t *testing.T) {
	for _, tc := range []struct {
		name         string
		tasks        []TaskDefinition
		roots, order []string
	}{
		{"single", []TaskDefinition{task("a")}, []string{"a"}, []string{"a"}},
		{"linear", []TaskDefinition{task("c", "b"), task("a"), task("b", "a")},
			[]string{"a"}, []string{"a", "b", "c"}},
		{"independent", []TaskDefinition{task("z"), task("a"), task("m")},
			[]string{"z", "a", "m"}, []string{"z", "a", "m"}},
		{"branch and merge", []TaskDefinition{task("end", "a", "z"), task("z", "start"), task("start"), task("a", "start")},
			[]string{"start"}, []string{"start", "z", "a", "end"}},
		{"disconnected", []TaskDefinition{task("b", "a"), task("x"), task("y", "x"), task("a")},
			[]string{"x", "a"}, []string{"x", "a", "y", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < 10; i++ {
				g, err := NewGraph(Definition{ID: "example", Tasks: tc.tasks})
				if err != nil {
					t.Fatal(err)
				}
				if got := g.Roots(); !slices.Equal(got, tc.roots) {
					t.Fatalf("roots = %v, want %v", got, tc.roots)
				}
				if got := g.TopologicalOrder(); !slices.Equal(got, tc.order) {
					t.Fatalf("order = %v, want %v", got, tc.order)
				}
			}
		})
	}
}

func TestInvalidGraph(t *testing.T) {
	for _, tc := range []struct {
		name, id string
		tasks    []TaskDefinition
		want     string
	}{
		{"empty workflow ID", "", []TaskDefinition{task("a")}, "empty workflow ID"},
		{"no tasks", "w", nil, "no tasks"},
		{"empty task ID", "w", []TaskDefinition{task("")}, "empty task ID"},
		{"duplicate task", "w", []TaskDefinition{task("a"), task("a")}, `duplicate task ID "a"`},
		{"missing", "w", []TaskDefinition{task("b", "a")}, `task "b" has unknown dependency "a"`},
		{"self", "w", []TaskDefinition{task("a", "a")}, `task "a" depends on itself`},
		{"duplicate edge", "w", []TaskDefinition{task("a"), task("b"), task("c", "a", "b", "a")}, `duplicate dependency "a"`},
		{"direct cycle", "w", []TaskDefinition{task("a", "b"), task("b", "a")}, `cycle blocks tasks ["a" "b"]`},
		{"indirect cycle", "w", []TaskDefinition{task("a", "c"), task("b", "a"), task("c", "b")}, `cycle blocks tasks ["a" "b" "c"]`},
		{"disconnected cycle", "w", []TaskDefinition{task("x"), task("y", "x"), task("a", "b"), task("b", "a")}, `cycle blocks tasks ["a" "b"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := NewGraph(Definition{ID: tc.id, Tasks: tc.tasks})
			if g != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got graph %v and error %v, want nil graph and error containing %q", g, err, tc.want)
			}
		})
	}
}

func TestGraphSnapshot(t *testing.T) {
	definition := func() Definition {
		return Definition{ID: "w", Tasks: []TaskDefinition{
			task("end", "b", "a"), task("a"), task("b"), task("other", "a"),
		}}
	}
	d := definition()
	g, err := NewGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(d, definition()) {
		t.Fatal("construction modified definition")
	}

	// Mutations on either side must not cross the snapshot boundary.
	d.Tasks[0].DependsOn[0] = "changed"
	d.Tasks[1].ID = "changed"
	g.Roots()[0] = "changed"
	g.TopologicalOrder()[0] = "changed"
	if !slices.Equal(g.Roots(), []string{"a", "b"}) || !slices.Equal(g.TopologicalOrder(), []string{"a", "b", "other", "end"}) {
		t.Fatal("graph order changed")
	}
	for _, tc := range []struct {
		lookup func(string) ([]string, bool)
		id     string
		want   []string
	}{
		{g.Dependencies, "end", []string{"b", "a"}},
		{g.Dependents, "a", []string{"end", "other"}},
		{g.Dependencies, "a", nil},
		{g.Dependents, "end", nil},
	} {
		if _, ok := tc.lookup("unknown"); ok {
			t.Fatal("unknown task found")
		}
		got, ok := tc.lookup(tc.id)
		if !ok || !slices.Equal(got, tc.want) {
			t.Fatalf("neighbors of %q = %v, %v, want %v, true", tc.id, got, ok, tc.want)
		}
		if len(got) > 0 {
			got[0] = "changed"
			if again, _ := tc.lookup(tc.id); !slices.Equal(again, tc.want) {
				t.Fatal("lookup exposed graph storage")
			}
		}
	}
}
