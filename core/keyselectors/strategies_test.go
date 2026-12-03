package keyselectors

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func resetStrategyTestState(t *testing.T) {
	t.Helper()
	origNow := now
	origIntn := intn
	t.Cleanup(func() {
		now = origNow
		intn = origIntn
	})
}

func TestForStrategy(t *testing.T) {
	for _, name := range []string{"priority", "round-robin", "p2c", "least-used"} {
		sel, ok := ForStrategy(name)
		if !ok || sel == nil {
			t.Errorf("ForStrategy(%q) = (%v, %v), want non-nil selector and ok=true", name, sel, ok)
		}
	}

	for _, name := range []string{"", "random", "fill-first", "bogus"} {
		sel, ok := ForStrategy(name)
		if ok || sel != nil {
			t.Errorf("ForStrategy(%q) = (%v, %v), want nil, false", name, sel, ok)
		}
	}

	for _, name := range []string{"p2c", "least-used"} {
		if !NeedsStarts(name) {
			t.Errorf("NeedsStarts(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"", "priority", "round-robin", "random", "fill-first", "bogus"} {
		if NeedsStarts(name) {
			t.Errorf("NeedsStarts(%q) = true, want false", name)
		}
	}
}

func TestPrioritySelectorTopTierRotates(t *testing.T) {
	sel, ok := ForStrategy("priority")
	if !ok {
		t.Fatal("ForStrategy(priority) returned false")
	}

	// Unsorted input: top tier is a(3) and b(3); c(1) must never be picked.
	keys := []schemas.Key{
		{ID: "c", Weight: 1},
		{ID: "b", Weight: 3},
		{ID: "a", Weight: 3},
	}

	p1 := schemas.ModelProvider("test-prio-p1")
	p2 := schemas.ModelProvider("test-prio-p2")

	want := []string{"a", "b", "a", "b", "a", "b"}
	for i, w := range want {
		got, err := sel(nil, keys, p1, "m")
		if err != nil {
			t.Fatalf("p1 pick %d: %v", i, err)
		}
		if got.ID != w {
			t.Fatalf("p1 pick %d: got %q, want %q", i, got.ID, w)
		}
	}

	// Second provider has its own independent cursor, even if p1 sits on an odd step.
	if _, err := sel(nil, keys, p1, "m"); err != nil {
		t.Fatalf("p1 extra pick: %v", err)
	}
	got, err := sel(nil, keys, p2, "m")
	if err != nil {
		t.Fatalf("p2 first pick: %v", err)
	}
	if got.ID != "a" {
		t.Fatalf("p2 first pick: got %q, want %q", got.ID, "a")
	}
	got2, err := sel(nil, keys, p2, "m")
	if err != nil {
		t.Fatalf("p2 second pick: %v", err)
	}
	if got2.ID != "b" {
		t.Fatalf("p2 second pick: got %q, want %q", got2.ID, "b")
	}
}

func TestRoundRobinSelectorTurns(t *testing.T) {
	sel, ok := ForStrategy("round-robin")
	if !ok {
		t.Fatal("ForStrategy(round-robin) returned false")
	}

	p := schemas.ModelProvider("test-rr-p1")
	keys := []schemas.Key{{ID: "c"}, {ID: "a"}, {ID: "b"}}

	want := []string{"a", "b", "c", "a"}
	for i, w := range want {
		got, err := sel(nil, keys, p, "m")
		if err != nil {
			t.Fatalf("pick %d: %v", i, err)
		}
		if got.ID != w {
			t.Fatalf("pick %d: got %q, want %q", i, got.ID, w)
		}
	}

	// Verify caller slice was not mutated.
	if keys[0].ID != "c" || keys[1].ID != "a" || keys[2].ID != "b" {
		t.Fatalf("caller slice mutated: %v", keys)
	}

	// Shrinking pool must never panic.
	for _, pool := range [][]schemas.Key{
		{{ID: "c"}, {ID: "a"}},
		{{ID: "c"}},
	} {
		for range 5 {
			got, err := sel(nil, pool, p, "m")
			if err != nil {
				t.Fatalf("shrunk pool pick: %v", err)
			}
			if got.ID == "" {
				t.Fatal("shrunk pool returned empty key")
			}
		}
	}
}

func TestP2CSelector(t *testing.T) {
	resetStrategyTestState(t)

	t0 := time.Unix(1_700_000_000, 0)
	now = func() time.Time { return t0 }

	sel, ok := ForStrategy("p2c")
	if !ok {
		t.Fatal("ForStrategy(p2c) returned false")
	}

	keyA := "p2c-a"
	keyB := "p2c-b"
	keyC := "p2c-c"
	for range 5 {
		RecordStart(keyA)
	}
	RecordStart(keyB)

	keys := []schemas.Key{{ID: keyA}, {ID: keyB}, {ID: keyC}}

	// Draws (0, 1) -> compares a(5) vs b(1) -> picks b.
	draws := []int{0, 1}
	idx := 0
	intn = func(n int) int {
		v := draws[idx]
		idx++
		return v
	}
	got, err := sel(nil, keys, schemas.OpenAI, "m")
	if err != nil {
		t.Fatalf("p2c (0,1): %v", err)
	}
	if got.ID != keyB {
		t.Fatalf("p2c (0,1): got %q, want %q", got.ID, keyB)
	}

	// Draws (0, 0, 2) -> redraws until distinct -> compares a(5) vs c(0) -> picks c.
	draws = []int{0, 0, 2}
	idx = 0
	got, err = sel(nil, keys, schemas.OpenAI, "m")
	if err != nil {
		t.Fatalf("p2c (0,0,2): %v", err)
	}
	if got.ID != keyC {
		t.Fatalf("p2c (0,0,2): got %q, want %q", got.ID, keyC)
	}
	if idx != 3 {
		t.Fatalf("p2c (0,0,2) consumed %d draws, want 3", idx)
	}

	// Tie goes to lower key ID regardless of slice order.
	tieKeys := []schemas.Key{{ID: "p2c-tie-z"}, {ID: "p2c-tie-a"}}
	draws = []int{0, 1}
	idx = 0
	got, err = sel(nil, tieKeys, schemas.OpenAI, "m")
	if err != nil {
		t.Fatalf("p2c tie: %v", err)
	}
	if got.ID != "p2c-tie-a" {
		t.Fatalf("p2c tie: got %q, want %q", got.ID, "p2c-tie-a")
	}

	// Single key pool returns immediately without calling intn.
	intn = func(int) int {
		t.Fatal("intn must not be called for a single-key pool")
		return 0
	}
	got, err = sel(nil, []schemas.Key{{ID: "p2c-only"}}, schemas.OpenAI, "m")
	if err != nil || got.ID != "p2c-only" {
		t.Fatalf("p2c single key: got (%q, %v), want (p2c-only, nil)", got.ID, err)
	}
}

func TestLeastUsedSelector(t *testing.T) {
	resetStrategyTestState(t)

	t0 := time.Unix(1_700_000_100, 0)
	now = func() time.Time { return t0 }

	sel, ok := ForStrategy("least-used")
	if !ok {
		t.Fatal("ForStrategy(least-used) returned false")
	}

	// All zero -> picks lowest key ID ("a") even with unsorted input.
	keysZero := []schemas.Key{{ID: "lu-c"}, {ID: "lu-b"}, {ID: "lu-a"}}
	got, err := sel(nil, keysZero, schemas.OpenAI, "m")
	if err != nil {
		t.Fatalf("least-used all zero: %v", err)
	}
	if got.ID != "lu-a" {
		t.Fatalf("least-used all zero: got %q, want %q", got.ID, "lu-a")
	}

	// a:2, b:0, c:0 -> picks b (lowest ID among tied zero-count keys).
	RecordStart("lu-a")
	RecordStart("lu-a")
	got, err = sel(nil, keysZero, schemas.OpenAI, "m")
	if err != nil {
		t.Fatalf("least-used a2 b0 c0: %v", err)
	}
	if got.ID != "lu-b" {
		t.Fatalf("least-used a2 b0 c0: got %q, want %q", got.ID, "lu-b")
	}
}

func TestRecentStartsWindow(t *testing.T) {
	resetStrategyTestState(t)

	t0 := time.Unix(1_700_000_200, 0)
	now = func() time.Time { return t0 }

	const keyID = "window-key-1"
	RecordStart(keyID)
	RecordStart(keyID)
	RecordStart(keyID)

	if got := recentStarts(keyID, t0.Add(59*time.Second)); got != 3 {
		t.Fatalf("recentStarts at t0+59s = %d, want 3", got)
	}
	if got := recentStarts(keyID, t0.Add(61*time.Second)); got != 0 {
		t.Fatalf("recentStarts at t0+61s = %d, want 0", got)
	}
}

func TestStrategiesConcurrent(t *testing.T) {
	keys := []schemas.Key{
		{ID: "conc-d", Weight: 2},
		{ID: "conc-b", Weight: 2},
		{ID: "conc-a", Weight: 1},
		{ID: "conc-c", Weight: 2},
	}
	names := []string{"priority", "round-robin", "p2c", "least-used"}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			prov := schemas.ModelProvider(fmt.Sprintf("conc-prov-%d", worker%2))
			for i := range 100 {
				name := names[(worker+i)%len(names)]
				sel, ok := ForStrategy(name)
				if !ok {
					t.Errorf("ForStrategy(%q) returned false", name)
					return
				}
				k, err := sel(nil, keys, prov, "gpt-4o")
				if err != nil {
					t.Errorf("%s error: %v", name, err)
					return
				}
				if NeedsStarts(name) {
					RecordStart(k.ID)
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkPriorityPick(b *testing.B) {
	sel, ok := ForStrategy("priority")
	if !ok {
		b.Fatal("ForStrategy(priority) returned false")
	}
	keys := []schemas.Key{
		{ID: "key-3", Weight: 5},
		{ID: "key-1", Weight: 5},
		{ID: "key-2", Weight: 1},
		{ID: "key-0", Weight: 5},
	}
	b.ReportAllocs()
	for b.Loop() {
		key, err := sel(nil, keys, schemas.OpenAI, "gpt-4o")
		if err != nil {
			b.Fatalf("priority pick: %v", err)
		}
		if key.ID == "" {
			b.Fatal("empty key selected")
		}
	}
}
