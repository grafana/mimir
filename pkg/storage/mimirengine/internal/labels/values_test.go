// SPDX-License-Identifier: AGPL-3.0-only
package labels

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestSharedValuesRemainCanonical(t *testing.T) {
	const value = "dictionary-value"
	pairs := [][2]string{{"__name__", "dictionary_metric"}, {"namespace", value}, {"pod", "pod-0123456789"}}
	first := FromSorted(pairs)
	hash := HashPairs(pairs)
	canonical := first.AppendCanonical(nil)
	if first.Get("namespace") != value {
		t.Fatal("dictionary changed the label value")
	}
	second := FromSorted(pairs)
	if first != second {
		t.Fatal("equal labels have different encodings")
	}
	if first.Hash() != hash || HashPairs(pairs) != hash {
		t.Fatal("dictionary changed the series hash")
	}
	var key []byte
	for _, p := range pairs {
		key = AppendKnownPair(key, Intern(p[0]), p[1])
	}
	if string(first) != string(key) {
		t.Fatal("wire lookup key differs from stored labels")
	}
	var want []byte
	for _, p := range pairs {
		want = PutVarint(want, uint64(Intern(p[0])))
		want = PutVarint(want, uint64(len(p[1])))
		want = append(want, p[1]...)
	}
	if !slices.Equal(canonical, want) {
		t.Fatal("snapshot encoding depends on dictionary IDs")
	}
	if !first.EqPairs(pairs) || Compare(first, second) != 0 || first.Len() != 3 {
		t.Fatal("dictionary changed label semantics")
	}
}

func TestSharedValuesAdmissionStopsForUnsharedValues(t *testing.T) {
	checkedFrom := valueUsesCheckedFrom
	valueUsesCheckedFrom = 64
	t.Cleanup(func() { valueUsesCheckedFrom = checkedFrom })

	// Each value is one series': the name stops taking values once it has valueUsesCheckedFrom.
	name := Intern("dictionary_unshared_test")
	var first Labels
	for i := range 64 + 2 {
		value := fmt.Sprintf("dictionary-unshared-value-%05d", i)
		stored := FromSorted([][2]string{{"dictionary_unshared_test", value}})
		if i == 0 {
			first = stored
		}
		if stored.Get("dictionary_unshared_test") != value {
			t.Fatal("value changed")
		}
	}
	table := valueTableOf(name)
	if table.count != 64 || !table.closed.Load() {
		t.Fatalf("dictionary has %d values, closed %v", table.count, table.closed.Load())
	}
	for i := range 64 + 2 {
		value := fmt.Sprintf("dictionary-unshared-value-%05d", i)
		stored := FromSorted([][2]string{{"dictionary_unshared_test", value}})
		var key []byte
		key = AppendKnownPair(key, name, value)
		if string(stored) != string(key) {
			t.Fatalf("value %d: wire lookup key differs from stored labels", i)
		}
		if _, interned := knownValue(name, value); interned != (i < 64) {
			t.Fatalf("value %d interned %v", i, interned)
		}
	}
	if first.Get("dictionary_unshared_test") != "dictionary-unshared-value-00000" {
		t.Fatal("old ID changed")
	}

	// Each value is enough series': the name keeps taking values past the check.
	name = Intern("dictionary_shared_test")
	for i := range 3 * 64 {
		for range 1 + minUsesPerValue {
			FromSorted([][2]string{{"dictionary_shared_test", fmt.Sprintf("dictionary-shared-value-%05d", i)}})
		}
	}
	if table := valueTableOf(name); table.count != 3*64 || table.closed.Load() {
		t.Fatalf("dictionary has %d values, closed %v", table.count, table.closed.Load())
	}
}

func TestSharedValuesKnownAsAdded(t *testing.T) {
	name := Intern("dictionary_pending_test")
	for i := range 1000 {
		value := fmt.Sprintf("dictionary-pending-value-%05d", i)
		stored := FromSorted([][2]string{{"dictionary_pending_test", value}})
		if string(stored) != string(AppendKnownPair(nil, name, value)) {
			t.Fatalf("value %d: wire lookup key differs from stored labels", i)
		}
		if stored.Get("dictionary_pending_test") != value {
			t.Fatal("value changed")
		}
	}
	for i := range 1000 {
		value := fmt.Sprintf("dictionary-pending-value-%05d", i)
		if id, ok := knownValue(name, value); !ok || sharedValue(name, uint64(id)) != value {
			t.Fatalf("value %d not found", i)
		}
	}
}

func TestSharedValuesConcurrentReaders(t *testing.T) {
	var wg sync.WaitGroup
	failures := make(chan string, 8)
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 1000 {
				value := fmt.Sprintf("shared-value-%d", (worker+i)%200)
				stored := FromSorted([][2]string{{"dictionary_concurrent_test", value}})
				if stored.Get("dictionary_concurrent_test") != value || stored.Hash() != HashPairs([][2]string{{"dictionary_concurrent_test", value}}) {
					failures <- value
					return
				}
			}
		}()
	}
	wg.Wait()
	close(failures)
	for value := range failures {
		t.Errorf("changed value %s", value)
	}
}

// Writers adding values and folding them race with lookups: every encoding of a value must be the same.
func TestSharedValuesConcurrentWriters(t *testing.T) {
	const values = 5000
	var wg sync.WaitGroup
	var encodings sync.Map
	failures := make(chan string, 8)
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range values {
				value := fmt.Sprintf("dictionary-writers-value-%05d", (worker*values/8+i)%values)
				pairs := [][2]string{{"dictionary_writers_test", value}}
				stored := FromSorted(pairs)
				if first, loaded := encodings.LoadOrStore(value, stored); loaded && first.(Labels) != stored {
					failures <- value
					return
				}
				if stored.Get("dictionary_writers_test") != value {
					failures <- value
					return
				}
			}
		}()
	}
	wg.Wait()
	close(failures)
	for value := range failures {
		t.Errorf("value %s has different encodings", value)
	}
}

func TestRangeNameIDsMatchesRangeIDs(t *testing.T) {
	// Names past the first 128 and values of 64 bytes or more take multi-byte varints.
	for n := range 200 {
		Intern(fmt.Sprintf("range_name_%03d", n))
	}
	pairs := [][2]string{
		{"__name__", "range_metric"},
		{"range_name_005", "interned-value"},
		{"range_name_150", "short"},
		{"range_name_199", fmt.Sprintf("%0200d", 7)},
	}
	for range 2 {
		// The second encoding finds the interned value in the dictionary.
		stored := FromSorted(pairs)
		var want, got []uint32
		stored.RangeIDs(func(id uint32, _ string) bool { want = append(want, id); return true })
		stored.RangeNameIDs(func(id uint32) bool { got = append(got, id); return true })
		if !slices.Equal(want, got) || len(got) != len(pairs) {
			t.Fatalf("RangeNameIDs = %v, RangeIDs = %v", got, want)
		}
		got = got[:0]
		stored.RangeNameIDs(func(id uint32) bool { got = append(got, id); return len(got) < 2 })
		if !slices.Equal(want[:2], got) {
			t.Fatalf("RangeNameIDs didn't stop: %v", got)
		}
	}
}
