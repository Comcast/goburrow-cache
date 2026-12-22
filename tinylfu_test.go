package cache

import (
	"container/list"
	"fmt"
	"math/rand"
	"testing"
)

type tinyLFUTest struct {
	c   cache
	lfu tinyLFU
	t   *testing.T
}

func (t *tinyLFUTest) assertCap(n int) {
	if t.lfu.lru.cap+t.lfu.slru.protectedCap+t.lfu.slru.probationCap != n {
		t.t.Helper()
		t.t.Fatalf("unexpected lru.cap: %d, slru.cap: %d/%d",
			t.lfu.lru.cap, t.lfu.slru.protectedCap, t.lfu.slru.probationCap)
	}
}

func (t *tinyLFUTest) assertLen(admission, protected, probation int) {
	sz := cacheSize(&t.c)
	az := t.lfu.lru.ls.Len()
	tz := t.lfu.slru.protectedLs.Len()
	bz := t.lfu.slru.probationLs.Len()
	if sz != admission+protected+probation || az != admission || tz != protected || bz != probation {
		t.t.Helper()
		t.t.Fatalf("unexpected data length: cache=%d admission=%d protected=%d probation=%d, want: %d %d %d",
			sz, az, tz, bz, admission, protected, probation)
	}
}

func (t *tinyLFUTest) assertEntry(en *entry, k int, v string, id uint8) {
	ak := en.key.(int)
	av := en.getValue().(string)
	if ak != k || av != v || en.listID != id {
		t.t.Helper()
		t.t.Fatalf("unexpected entry: %+v, want: {key: %d, value: %s, listID: %d}",
			en, k, v, id)
	}
}

func (t *tinyLFUTest) assertLRUEntry(k int, id uint8) {
	en := t.c.get(k, sum(k))
	if en == nil {
		t.t.Helper()
		t.t.Fatalf("entry not found in cache: key=%v", k)
	}
	ak := en.key.(int)
	av := en.getValue().(string)
	v := fmt.Sprintf("%d", k)
	if ak != k || av != v || en.listID != id {
		t.t.Helper()
		t.t.Fatalf("unexpected entry: %+v, want: {key: %d, value: %s, listID: %d}",
			en, k, v, id)
	}
}

func TestTinyLFU(t *testing.T) {
	s := tinyLFUTest{t: t}
	s.lfu.init(&s.c, 200)
	s.assertCap(200)
	s.lfu.slru.protectedCap = 2
	s.lfu.slru.probationCap = 1

	en := make([]*entry, 10)
	for i := range en {
		en[i] = newEntry(i, fmt.Sprintf("%d", i), sum(i))
	}
	for i := 0; i < 5; i++ {
		remEn := s.lfu.write(en[i])
		if remEn != nil {
			t.Fatalf("unexpected entry removed: %+v", remEn)
		}
	}
	// 4 3 | - | 2 1 0
	s.assertLen(2, 0, 3)
	s.assertLRUEntry(4, admissionWindow)
	s.assertLRUEntry(3, admissionWindow)
	s.assertLRUEntry(2, probationSegment)
	s.assertLRUEntry(1, probationSegment)
	s.assertLRUEntry(0, probationSegment)

	s.lfu.access(en[1])
	s.lfu.access(en[2])
	// 4 3 | 2 1 | 0
	s.assertLen(2, 2, 1)
	s.assertLRUEntry(2, protectedSegment)
	s.assertLRUEntry(1, protectedSegment)
	s.assertLRUEntry(0, probationSegment)

	remEn := s.lfu.write(en[5])
	// 5 4 | 2 1 | 0
	if remEn == nil {
		t.Fatalf("expect an entry removed when adding %+v", en[5])
	}
	s.assertEntry(remEn, 3, "3", admissionWindow)

	s.lfu.access(en[4])
	s.lfu.access(en[5])
	remEn = s.lfu.write(en[6])
	// 6 5 | 2 1 | 4
	if remEn == nil {
		t.Fatalf("expect an entry removed when adding %+v", en[6])
	}
	s.assertLen(2, 2, 1)
	s.assertEntry(remEn, 0, "0", probationSegment)
	n := s.lfu.estimate(en[1].hash)
	if n != 2 {
		t.Fatalf("unexpected estimate: %d %+v", n, en[1])
	}
	s.lfu.access(en[2])
	s.lfu.access(en[2])
	n = s.lfu.estimate(en[2].hash)
	if n != 4 {
		t.Fatalf("unexpected estimate: %d %+v", n, en[2])
	}
}

// TestTinyLFUPromotionLeavesMapUntouched checks that moving an entry from
// the admission window to the main space does not delete and re-add it in
// the cache map. Doing so left a gap where Invalidate found nothing, and
// re-adding could copy the promoted entry's value over a newer entry.
func TestTinyLFUPromotionLeavesMapUntouched(t *testing.T) {
	s := tinyLFUTest{t: t}
	s.lfu.init(&s.c, 200) // 2-entry admission window
	old := newEntry(0, "0", sum(0))
	s.lfu.write(old)
	// Stands in for a newer entry stored for key 0 by another goroutine
	// while old is still in the admission window.
	newer := newEntry(0, "newer", sum(0))
	s.c.segment(newer.hash).Store(newer.key, newer)

	// Two more writes push old out of the window into the main space.
	for i := 1; i <= 2; i++ {
		s.lfu.write(newEntry(i, fmt.Sprintf("%d", i), sum(i)))
	}
	if old.listID != probationSegment {
		t.Fatalf("old entry listID = %d, want probation (%d)", old.listID, probationSegment)
	}
	if got := s.c.get(0, sum(0)); got != newer || got.getValue() != "newer" {
		t.Fatalf("map entry for key 0 = %+v, want the newer entry unchanged", got)
	}
}

// TestTinyLFURewriteEvictedEntry checks that an entry written back after
// leaving the main space (as a refresh finishing after eviction does)
// re-enters the admission window as a window entry. It used to keep its
// main-space listID, so the next access moved it into the protected
// segment while it stayed linked in the window, corrupting both lists.
func TestTinyLFURewriteEvictedEntry(t *testing.T) {
	s := tinyLFUTest{t: t}
	s.lfu.init(&s.c, 200) // 2-entry admission window
	en := make([]*entry, 4)
	for i := range en {
		en[i] = newEntry(i, fmt.Sprintf("%d", i), sum(i))
	}
	for i := 0; i < 3; i++ {
		s.lfu.write(en[i])
	}
	// 2 1 | - | 0
	s.assertLRUEntry(0, probationSegment)
	s.lfu.remove(en[0])

	s.lfu.write(en[0])
	// 0 2 | - | 1
	s.assertLRUEntry(0, admissionWindow)
	s.lfu.access(en[0])
	s.lfu.write(en[3])
	// 3 0 | - | 2 1
	s.assertLen(2, 0, 2)
	s.assertLRUEntry(0, admissionWindow)
}

// TestTinyLFUInvariants drives the policy with random writes (including
// writing back previously removed entries), accesses and removals, and
// checks list membership, listIDs, map consistency and capacity after
// every step.
func TestTinyLFUInvariants(t *testing.T) {
	for _, capacity := range []int{1, 2, 100, 200} {
		t.Run(fmt.Sprintf("cap%d", capacity), func(t *testing.T) {
			var c cache
			var l tinyLFU
			l.init(&c, capacity)
			r := rand.New(rand.NewSource(1))
			keys := capacity * 3
			var removed []*entry
			keep := func(ev *entry) {
				if ev != nil {
					removed = append(removed, ev)
				}
			}
			for step := 0; step < 5000; step++ {
				k := r.Intn(keys)
				en := c.get(k, sum(k))
				switch n := r.Intn(10); {
				case n < 4:
					keep(l.write(newEntry(k, "v", sum(k))))
				case n < 5 && en != nil:
					keep(l.write(en))
				case n < 8 && en != nil:
					l.access(en)
				case n < 9 && en != nil:
					keep(l.remove(en))
				case len(removed) > 0:
					i := r.Intn(len(removed))
					ren := removed[i]
					if c.get(ren.key, ren.hash) != nil {
						continue
					}
					removed = append(removed[:i], removed[i+1:]...)
					keep(l.write(ren))
				default:
					continue
				}
				checkTinyLFUInvariants(t, step, &c, &l)
			}
		})
	}
}

func checkTinyLFUInvariants(t *testing.T, step int, c *cache, l *tinyLFU) {
	t.Helper()
	listed := 0
	check := func(name string, ls *list.List, id uint8) {
		for el := ls.Front(); el != nil; el = el.Next() {
			en := getEntry(el)
			listed++
			if en.accessList != el || en.listID != id {
				t.Fatalf("step %d: key %v in %s has accessList/listID %p/%d, want %p/%d",
					step, en.key, name, en.accessList, en.listID, el, id)
			}
			if c.get(en.key, en.hash) != en {
				t.Fatalf("step %d: key %v in %s is not the mapped entry", step, en.key, name)
			}
		}
	}
	check("window", &l.lru.ls, admissionWindow)
	check("probation", &l.slru.probationLs, probationSegment)
	check("protected", &l.slru.protectedLs, protectedSegment)
	if n := cacheSize(c); n != listed {
		t.Fatalf("step %d: map size %d, listed entries %d", step, n, listed)
	}
	if max := l.lru.cap + l.slru.probationCap + l.slru.protectedCap; listed > max {
		t.Fatalf("step %d: %d entries, maximum %d", step, listed, max)
	}
}
