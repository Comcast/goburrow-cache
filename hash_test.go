package cache

import (
	"math/rand"
	"testing"
	"unsafe"

	"github.com/zeebo/xxh3"
)

// Reference splitmix64 finalizer, mirroring hashU64/hashU32.
func sumSplitmix64(v uint64) uint64 {
	v += 0x9e3779b97f4a7c15
	v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9
	v = (v ^ (v >> 27)) * 0x94d049bb133111eb
	return v ^ (v >> 31)
}

func sumSplitmix32(v uint32) uint64 {
	return sumSplitmix64(uint64(v))
}

// TestHashU64KnownVectors pins hashU64 to the published SplitMix64 output
// sequence (seed 0), so a typo shared with sumSplitmix64 cannot go unnoticed.
func TestHashU64KnownVectors(t *testing.T) {
	const gamma = 0x9e3779b97f4a7c15
	want := []uint64{0xe220a8397b1dcdaf, 0x6e789e6aa1b965f4, 0x06c45d188009454f}
	for i, w := range want {
		if got := hashU64(uint64(i) * gamma); got != w {
			t.Errorf("hashU64(%d*gamma) = 0x%x, want 0x%x", i, got, w)
		}
	}
}

func TestSum(t *testing.T) {
	var tests = []struct {
		k interface{}
		h uint64
	}{
		{int(-1), sumSplitmix64(^uint64(1) + 1)},
		{int8(-8), sumSplitmix32(^uint32(8) + 1)},
		{int16(-16), sumSplitmix32(^uint32(16) + 1)},
		{int32(-32), sumSplitmix32(^uint32(32) + 1)},
		{int64(-64), sumSplitmix64(^uint64(64) + 1)},
		{uint(1), sumSplitmix64(1)},
		{uint8(8), sumSplitmix32(8)},
		{uint16(16), sumSplitmix32(16)},
		{uint32(32), sumSplitmix32(32)},
		{uint64(64), sumSplitmix64(64)},
		{byte(255), sumSplitmix32(255)},
		{rune(1024), sumSplitmix32(1024)},
		{true, 1},
		{false, 0},
		{float32(2.5), sumSplitmix32(0x40200000)},
		{float64(2.5), sumSplitmix64(0x4004000000000000)},
		{uintptr(unsafe.Pointer(t)), sumSplitmix64(uint64(uintptr(unsafe.Pointer(t))))},
		{"", xxh3.HashString("")},
		{"string", xxh3.HashString("string")},
		{t, sumSplitmix64(uint64(uintptr(unsafe.Pointer(t))))},
		{(*testing.T)(nil), sumSplitmix64(0)},
	}

	for _, tt := range tests {
		h := sum(tt.k)
		if h != tt.h {
			t.Errorf("unexpected hash: %v (0x%x), key: %+v (%T), want: %v",
				h, h, tt.k, tt.k, tt.h)
		}
	}
}

func BenchmarkSumInt(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			sum(0x0105)
		}
	})
}

// benchStringKeys targets key lengths (16-128 chars), weighted
// toward the 16-64 range where most keys are expected to fall.
var benchStringKeys = func() []string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	// 16 lengths total (power of 2)
	lengths := []int{16, 24, 32, 48, 64, 96, 128, 32, 48, 64, 96, 48, 64, 96, 48, 64}
	keys := make([]string, len(lengths))

	// Seed with a fixed value so benchmarks remain deterministic across runs
	r := rand.New(rand.NewSource(7))
	for i, n := range lengths {
		b := make([]byte, n)
		for j := range b {
			b[j] = charset[r.Intn(len(charset))]
		}
		keys[i] = string(b)
	}
	return keys
}()

func BenchmarkSumString(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var i uint64
		for pb.Next() {
			sum(benchStringKeys[i&15])
			i++
		}
	})
}
