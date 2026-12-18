package freecache

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	mrand "math/rand"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// mockTimer is a mock for Timer contract.
type mockTimer struct {
	nowCallsCnt uint32        // stores the number of times Now() was called
	nowCallback func() uint32 // callback to be executed inside Now()
}

// Now mock logic.
func (mock *mockTimer) Now() uint32 {
	atomic.AddUint32(&mock.nowCallsCnt, 1)
	if mock.nowCallback != nil {
		return mock.nowCallback()
	}

	return uint32(time.Now().Unix())
}

// SetNowCallback sets the callback to be executed inside Now().
// You can control the return value this way.
func (mock *mockTimer) SetNowCallback(callback func() uint32) {
	mock.nowCallback = callback
}

// nowCallsCount returns the number of times Now() was called.
func (mock *mockTimer) NowCallsCount() int {
	return int(atomic.LoadUint32(&mock.nowCallsCnt))
}

func TestFreeCache(t *testing.T) {
	cache := NewCache(1024)
	if cache.HitRate() != 0 {
		t.Error("initial hit rate should be zero")
	}
	if cache.AverageAccessTime() != 0 {
		t.Error("initial average access time should be zero")
	}
	key := []byte("abcd")
	val := []byte("efghijkl")
	err := cache.Set(key, val, 0)
	if err != nil {
		t.Error("err should be nil")
	}
	value, err := cache.Get(key)
	if err != nil || !bytes.Equal(value, val) {
		t.Error("value not equal")
	}
	affected := cache.Del(key)
	if !affected {
		t.Error("del should return affected true")
	}
	value, err = cache.Get(key)
	if err != ErrNotFound {
		t.Error("error should be ErrNotFound after being deleted")
	}
	affected = cache.Del(key)
	if affected {
		t.Error("del should not return affected true")
	}

	cache.Clear()
	n := 5000
	for i := 0; i < n; i++ {
		keyStr := fmt.Sprintf("key%v", i)
		valStr := strings.Repeat(keyStr, 10)
		err = cache.Set([]byte(keyStr), []byte(valStr), 0)
		if err != nil {
			t.Error(err)
		}
	}
	time.Sleep(time.Second)
	for i := 1; i < n; i += 2 {
		keyStr := fmt.Sprintf("key%v", i)
		cache.Get([]byte(keyStr))
	}

	for i := 1; i < n; i += 8 {
		keyStr := fmt.Sprintf("key%v", i)
		cache.Del([]byte(keyStr))
	}

	for i := 0; i < n; i += 2 {
		keyStr := fmt.Sprintf("key%v", i)
		valStr := strings.Repeat(keyStr, 10)
		err = cache.Set([]byte(keyStr), []byte(valStr), 0)
		if err != nil {
			t.Error(err)
		}
	}
	for i := 1; i < n; i += 2 {
		keyStr := fmt.Sprintf("key%v", i)
		expectedValStr := strings.Repeat(keyStr, 10)
		value, err = cache.Get([]byte(keyStr))
		if err == nil {
			if string(value) != expectedValStr {
				t.Errorf("value is %v, expected %v", string(value), expectedValStr)
			}
		}
		err = cache.GetFn([]byte(keyStr), func(val []byte) error {
			if string(val) != expectedValStr {
				t.Errorf("getfn: value is %v, expected %v", string(val), expectedValStr)
			}
			return nil
		})
	}

	t.Logf("hit rate is %v, evacuates %v, entries %v, average time %v, expire count %v\n",
		cache.HitRate(), cache.EvacuateCount(), cache.EntryCount(), cache.AverageAccessTime(), cache.ExpiredCount())

	cache.ResetStatistics()
	t.Logf("hit rate is %v, evacuates %v, entries %v, average time %v, expire count %v\n",
		cache.HitRate(), cache.EvacuateCount(), cache.EntryCount(), cache.AverageAccessTime(), cache.ExpiredCount())
}

func TestOverwrite(t *testing.T) {
	cache := NewCache(1024)
	key := []byte("abcd")
	var val []byte
	cache.Set(key, val, 0)
	val = []byte("efgh")
	cache.Set(key, val, 0)
	val = append(val, 'i')
	cache.Set(key, val, 0)
	if count := cache.OverwriteCount(); count != 0 {
		t.Error("overwrite count is", count, "expected ", 0)
	}
	res, _ := cache.Get(key)
	if string(res) != string(val) {
		t.Error(string(res))
	}
	val = append(val, 'j')
	cache.Set(key, val, 0)
	res, _ = cache.Get(key)
	if string(res) != string(val) {
		t.Error(string(res), "aaa")
	}
	val = append(val, 'k')
	cache.Set(key, val, 0)
	res, _ = cache.Get(key)
	if string(res) != "efghijk" {
		t.Error(string(res))
	}
	val = append(val, 'l')
	cache.Set(key, val, 0)
	res, _ = cache.Get(key)
	if string(res) != "efghijkl" {
		t.Error(string(res))
	}
	val = append(val, 'm')
	cache.Set(key, val, 0)
	if count := cache.OverwriteCount(); count != 3 {
		t.Error("overwrite count is", count, "expected ", 3)
	}
}

func TestInPlaceOverwriteMetadata(t *testing.T) {
	var now uint32 = 100
	cache := NewCacheCustomTimer(minBufSize, &mockTimer{nowCallback: func() uint32 { return now }})
	key := []byte("key")
	if err := cache.Set(key, []byte("first"), 0); err != nil {
		t.Fatal(err)
	}
	for i, step := range []struct {
		now      uint32
		value    string
		ttl      int
		expireAt uint32
	}{
		{100, "other", 0, 0},   // only the payload changes
		{100, "again", 3, 103}, // only the TTL changes in the header
		{100, "x", 3, 103},     // shrink within the original space
		{103, "alive", 5, 108}, // overwrite an expired entry before lookup
		{103, "", 0, 0},        // clear both the value and the TTL
		{104, "", 0, 0},        // only the access time changes
		{99, "back", 0, 0},     // the clock can move backwards
	} {
		now = step.now
		if err := cache.Set(key, []byte(step.value), step.ttl); err != nil {
			t.Fatal(err)
		}
		value, expireAt, err := cache.PeekWithExpiration(key)
		if err != nil || string(value) != step.value || expireAt != step.expireAt {
			t.Fatalf("step %d: got (%q, %d, %v), want (%q, %d, nil)", i, value, expireAt, err, step.value, step.expireAt)
		}
		if got := cache.AverageAccessTime(); got != int64(now) {
			t.Fatalf("step %d: average access time = %d, want %d", i, got, now)
		}
		if got := cache.OverwriteCount(); got != int64(i+1) {
			t.Fatalf("step %d: overwrites = %d, want %d", i, got, i+1)
		}
	}
}

func TestInPlaceTouchMetadata(t *testing.T) {
	var now uint32 = 100
	cache := NewCacheCustomTimer(minBufSize, &mockTimer{nowCallback: func() uint32 { return now }})
	key, value := []byte("key"), []byte("value")
	if err := cache.Set(key, value, 60); err != nil {
		t.Fatal(err)
	}
	for i, step := range []struct {
		now      uint32
		ttl      int
		expireAt uint32
	}{
		{100, 60, 160}, // unchanged timestamp and expiry
		{100, 30, 130}, // expiry changes in the same second
		{101, 29, 130}, // only the access time changes
		{99, 0, 0},     // roll the clock back and remove expiry
		{99, 0, 0},     // unchanged timestamp without expiry
	} {
		now = step.now
		if err := cache.Touch(key, step.ttl); err != nil {
			t.Fatal(err)
		}
		got, expireAt, err := cache.PeekWithExpiration(key)
		if err != nil || !bytes.Equal(got, value) || expireAt != step.expireAt {
			t.Fatalf("step %d: got (%q, %d, %v), want (%q, %d, nil)", i, got, expireAt, err, value, step.expireAt)
		}
		if got := cache.AverageAccessTime(); got != int64(now) {
			t.Fatalf("step %d: average access time = %d, want %d", i, got, now)
		}
		if got := cache.TouchedCount(); got != int64(i+1) {
			t.Fatalf("step %d: touches = %d, want %d", i, got, i+1)
		}
	}
}

func TestGetOrSet(t *testing.T) {
	cache := NewCache(1024)
	key := []byte("abcd")
	val := []byte("efgh")

	r, err := cache.GetOrSet(key, val, 10)
	if err != nil || r != nil {
		t.Errorf("Expected to have nils: value=%v, err=%v", string(r), err)
	}

	// check entry
	r, err = cache.Get(key)
	if err != nil || string(r) != "efgh" {
		t.Errorf("Expected to have val=%v and err != nil, got: value=%v, err=%v", string(val), string(r), err)
	}

	// call twice for the same key
	val = []byte("xxxx")
	r, err = cache.GetOrSet(key, val, 10)
	if err != nil || string(r) != "efgh" {
		t.Errorf("Expected to get old record, got: value=%v, err=%v", string(r), err)
	}
	err = cache.GetFn(key, func(val []byte) error {
		if string(val) != "efgh" {
			t.Errorf("getfn: Expected to get old record, got: value=%v, err=%v", string(r), err)
		}
		return nil
	})
	if err != nil {
		t.Errorf("did not expect error from GetFn, got: %s", err)
	}
}

func TestViewCallbackPanicReleasesLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		view func(*Cache, []byte, func([]byte) error) error
	}{
		{"GetFn", (*Cache).GetFn},
		{"PeekFn", (*Cache).PeekFn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewCache(minBufSize)
			key := []byte("key")
			value := []byte("value")
			if err := cache.Set(key, value, 0); err != nil {
				t.Fatal(err)
			}

			const panicValue = "callback panic"
			func() {
				defer func() {
					if got := recover(); got != panicValue {
						t.Errorf("expected callback panic %q, got %v", panicValue, got)
					}
				}()
				if err := tc.view(cache, key, func(got []byte) error {
					if !bytes.Equal(got, value) {
						t.Errorf("callback value = %q, want %q", got, value)
					}
					panic(panicValue)
				}); err != nil {
					t.Errorf("view: %v", err)
				}
			}()

			// Check the lock before exercising the API so a regression fails
			// immediately instead of hanging the test suite.
			lock := &cache.segments[hashFunc(key)&segmentAndOpVal].mu
			if !lock.TryLock() {
				t.Fatal("segment lock was not released after callback panic")
			}
			lock.Unlock()
			got, err := cache.Get(key)
			if err != nil || !bytes.Equal(got, value) {
				t.Fatalf("Get after callback panic: value = %q, err = %v", got, err)
			}
			cache.Clear()
			if _, err := cache.Get(key); err != ErrNotFound {
				t.Fatalf("Get after Clear: err = %v, want %v", err, ErrNotFound)
			}
		})
	}
}

func TestGetWithExpiration(t *testing.T) {
	cache := NewCache(1024)
	key := []byte("abcd")
	val := []byte("efgh")
	err := cache.Set(key, val, 2)
	if err != nil {
		t.Error("err should be nil", err.Error())
	}

	res, expiry, err := cache.GetWithExpiration(key)
	var expireTime time.Time
	startTime := time.Now()
	for {
		_, _, err := cache.GetWithExpiration(key)
		expireTime = time.Now()
		if err != nil {
			break
		}
		if time.Now().Unix() > int64(expiry+1) {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	if time.Second > expireTime.Sub(startTime) || 3*time.Second < expireTime.Sub(startTime) {
		t.Error("Cache should expire within a second of the expire time")
	}

	if err != nil {
		t.Error("err should be nil", err.Error())
	}
	if !bytes.Equal(val, res) {
		t.Fatalf("%s should be the same as %s but isn't", res, val)
	}
}

func TestPeekWithExpiration(t *testing.T) {
	now := uint32(1000)
	key := []byte("abcd")
	val := []byte("efgh")

	t.Run("existing_key", func(t *testing.T) {
		expireSeconds := 60
		timer := new(mockTimer)
		timer.SetNowCallback(func() uint32 { return now })
		cache := NewCacheCustomTimer(1024, timer)
		if err := cache.Set(key, val, expireSeconds); err != nil {
			t.Fatalf("Set: err should be nil, got %v", err)
		}
		res, expiry, err := cache.PeekWithExpiration(key)
		if err != nil {
			t.Fatalf("err should be nil, got %v", err)
		}
		if res == nil {
			t.Fatal("value should not be nil")
		}
		if !bytes.Equal(val, res) {
			t.Fatalf("value got %q, want %q", res, val)
		}
		if want := now + uint32(expireSeconds); expiry != want {
			t.Errorf("expiry got %d, want %d", expiry, want)
		}
	})

	t.Run("expired_key", func(t *testing.T) {
		timer := new(mockTimer)
		timer.SetNowCallback(func() uint32 {
			switch timer.NowCallsCount() {
			case 1:
				return now // Set(expiredKey)
			case 2:
				return now + 100 // Get(expiredKey) sees expired
			default:
				return now
			}
		})
		cache := NewCacheCustomTimer(1024, timer)
		if err := cache.Set(key, val, 1); err != nil {
			t.Fatalf("Set expired key: err should be nil, got %v", err)
		}
		res, expiry, err := cache.PeekWithExpiration(key)
		if err != nil {
			t.Fatalf("PeekWithExpiration(expired): err should be nil (no expiry check), got %v", err)
		}
		if !bytes.Equal(res, val) {
			t.Fatalf("value got %q, want \"x\"", res)
		}
		if want := now + 1; expiry != want {
			t.Errorf("expiry got %d, want %d", expiry, want)
		}
		if _, err := cache.Get(key); err != ErrNotFound {
			t.Errorf("Get(expired): got %v, want ErrNotFound", err)
		}
		res, expiry, err = cache.PeekWithExpiration(key)
		if err != ErrNotFound || res != nil || expiry != 0 {
			t.Errorf("after eviction: got res=%v, expiry=%d, err=%v; want nil, 0, ErrNotFound", res, expiry, err)
		}
	})

	t.Run("missing_key", func(t *testing.T) {
		cache := NewCache(1024)
		res, expiry, err := cache.PeekWithExpiration([]byte("missing"))
		if err != ErrNotFound {
			t.Errorf("err got %v, want ErrNotFound", err)
		}
		if res != nil {
			t.Errorf("value got %v, want nil", res)
		}
		if expiry != 0 {
			t.Errorf("expiry got %d, want 0", expiry)
		}
	})
}

func TestMultiGet(t *testing.T) {
	cache := NewCache(1024)
	cache.Set([]byte("k1"), []byte("v1"), 0)
	cache.Set([]byte("k2"), []byte("v2"), 0)
	cache.Set([]byte("k3"), []byte("v3"), 0)

	keys := [][]byte{[]byte("k1"), []byte("k2"), []byte("missing"), []byte("k3")}
	values, errs := cache.MultiGet(keys)
	if len(values) != len(keys) || len(errs) != len(keys) {
		t.Fatalf("len(values)=%d, len(errs)=%d, want %d", len(values), len(errs), len(keys))
	}
	if errs[0] != nil || !bytes.Equal(values[0], []byte("v1")) {
		t.Errorf("keys[0]: value=%q, err=%v", values[0], errs[0])
	}
	if errs[1] != nil || !bytes.Equal(values[1], []byte("v2")) {
		t.Errorf("keys[1]: value=%q, err=%v", values[1], errs[1])
	}
	if errs[2] != ErrNotFound || values[2] != nil {
		t.Errorf("keys[2] (missing): value=%v, err=%v", values[2], errs[2])
	}
	if errs[3] != nil || !bytes.Equal(values[3], []byte("v3")) {
		t.Errorf("keys[3]: value=%q, err=%v", values[3], errs[3])
	}

	// Empty keys
	values, errs = cache.MultiGet(nil)
	if values != nil || errs != nil {
		t.Errorf("MultiGet(nil): got values=%v, errs=%v", values, errs)
	}
	values, errs = cache.MultiGet([][]byte{})
	if values != nil || errs != nil {
		t.Errorf("MultiGet(empty): got values=%v, errs=%v", values, errs)
	}
}

func multiGetTestKeys() (keys [segmentCount][]byte) {
	for i, found := uint64(0), 0; found < len(keys); i++ {
		var key [8]byte
		binary.LittleEndian.PutUint64(key[:], i)
		id := uint8(hashFunc(key[:]))
		if keys[id] == nil {
			keys[id] = key[:]
			found++
		}
	}
	return
}

func TestMultiGetAcrossSegments(t *testing.T) {
	bySegment := multiGetTestKeys()
	cache := NewCache(minBufSize)
	for id, key := range bySegment {
		if id%3 != 1 {
			if err := cache.Set(key, key, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	var hits, misses int64
	for _, n := range []int{1, 8, 127, 128, 129, 2*segmentCount + 1} {
		keys := make([][]byte, n)
		for i := range keys {
			keys[i] = bySegment[segmentCount-1-i%segmentCount]
		}
		values, errs := cache.MultiGet(keys)
		if len(values) != n || len(errs) != n {
			t.Fatalf("batch %d: got %d values and %d errors", n, len(values), len(errs))
		}
		for i, key := range keys {
			if (segmentCount-1-i%segmentCount)%3 == 1 {
				misses++
				if values[i] != nil || errs[i] != ErrNotFound {
					t.Fatalf("batch %d, index %d: got %q, %v for missing key", n, i, values[i], errs[i])
				}
			} else {
				hits++
				if errs[i] != nil || !bytes.Equal(values[i], key) {
					t.Fatalf("batch %d, index %d: got %q, %v, want %q", n, i, values[i], errs[i], key)
				}
			}
		}
		if n > segmentCount {
			values[0][0] ^= 0xff
			if !bytes.Equal(values[segmentCount], keys[0]) {
				t.Fatal("duplicate results share a value buffer")
			}
		}
	}
	if cache.HitCount() != hits || cache.MissCount() != misses {
		t.Fatalf("hits/misses = %d/%d, want %d/%d", cache.HitCount(), cache.MissCount(), hits, misses)
	}
}

func TestMultiGetOrderAtExpiration(t *testing.T) {
	bySegment := multiGetTestKeys()
	low, high := bySegment[0], bySegment[segmentCount-1]
	timer := &mockTimer{nowCallback: func() uint32 { return 100 }}
	cache := NewCacheCustomTimer(minBufSize, timer)
	if err := cache.Set(low, low, 1); err != nil {
		t.Fatal(err)
	}
	if err := cache.Set(high, high, 2); err != nil {
		t.Fatal(err)
	}
	now := uint32(100)
	timer.SetNowCallback(func() uint32 {
		current := now
		now++
		return current
	})
	values, errs := cache.MultiGet([][]byte{high, low, high})
	// The low segment reads at 100. The two high-segment reads straddle expiry.
	if !bytes.Equal(values[0], high) || !bytes.Equal(values[1], low) || values[2] != nil ||
		errs[0] != nil || errs[1] != nil || errs[2] != ErrNotFound {
		t.Fatalf("values = %q, errors = %v", values, errs)
	}
}

func TestGetWithExpirationAndBuf(t *testing.T) {
	cache := NewCache(1024)
	key := []byte("abcd")
	val := []byte("efgh")
	err := cache.Set(key, val, 2)
	if err != nil {
		t.Error("err should be nil", err.Error())
	}

	buf := make([]byte, 0, len(val))
	res, expiry, err := cache.GetWithExpirationAndBuf(key, buf)
	var expireTime time.Time
	startTime := time.Now()
	for {
		_, _, err := cache.GetWithExpirationAndBuf(key, buf)
		expireTime = time.Now()
		if err != nil {
			break
		}
		if time.Now().Unix() > int64(expiry+1) {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	if time.Second > expireTime.Sub(startTime) || 3*time.Second < expireTime.Sub(startTime) {
		t.Error("Cache should expire within a second of the expire time")
	}

	if err != nil {
		t.Error("err should be nil", err.Error())
	}
	if !bytes.Equal(val, res) {
		t.Fatalf("%s should be the same as %s but isn't", res, val)
	}
}

func TestExpire(t *testing.T) {
	cache := NewCache(1024)
	key := []byte("abcd")
	val := []byte("efgh")
	err := cache.Set(key, val, 1)
	if err != nil {
		t.Error("err should be nil")
	}
	time.Sleep(time.Second)
	val, err = cache.Get(key)
	if err == nil {
		t.Fatal("key should be expired", string(val))
	}

	cache.ResetStatistics()
	if cache.ExpiredCount() != 0 {
		t.Error("expired count should be zero.")
	}
}

func TestTTL(t *testing.T) {
	t.Run("with no expire key", testTTLWithNoExpireKey)
	t.Run("with expire key, not yet expired", testTTLWithNotYetExpiredKey)
	t.Run("with expire key, expired", testTTLWithExpiredKey)
	t.Run("with not found key", testTTLWithNotFoundKey)
}

func testTTLWithNoExpireKey(t *testing.T) {
	t.Parallel()

	// arrange
	var now uint32 = 1659954367
	timer := new(mockTimer)
	timer.SetNowCallback(func() uint32 {
		return now
	})
	cache := NewCacheCustomTimer(512*1024, timer)
	key := []byte("test-key")
	value := []byte("this key does not expire")
	expireSeconds := 0
	if err := cache.Set(key, value, expireSeconds); err != nil {
		t.Fatalf("prerequisite failed: could not set the key to query ttl for: %v", err)
	}

	// act
	ttl, err := cache.TTL(key)
	// assert
	if err != nil {
		t.Errorf("expected nil, but got %v", err)
	}
	if ttl != uint32(expireSeconds) {
		t.Errorf("expected %d, but got %d ", expireSeconds, ttl)
	}
	if timer.NowCallsCount() != 1 {
		t.Errorf("expected %d, but got %d ", 1, timer.NowCallsCount())
	}
}

func testTTLWithNotYetExpiredKey(t *testing.T) {
	t.Parallel()

	// arrange
	var now uint32 = 1659954368
	timer := new(mockTimer)
	timer.SetNowCallback(func() uint32 {
		return now
	})
	cache := NewCacheCustomTimer(512*1024, timer)
	key := []byte("test-key")
	value := []byte("this key expires, but is not expired")
	expireSeconds := 300
	if err := cache.Set(key, value, expireSeconds); err != nil {
		t.Fatalf("prerequisite failed: could not set the key to query ttl for: %v", err)
	}

	// act
	ttl, err := cache.TTL(key)
	// assert
	if err != nil {
		t.Errorf("expected nil, but got %v", err)
	}
	if ttl != uint32(expireSeconds) {
		t.Errorf("expected %d, but got %d ", expireSeconds, ttl)
	}
	if timer.NowCallsCount() != 2 { // one call from set, one from ttl
		t.Errorf("expected %d, but got %d ", 2, timer.NowCallsCount())
	}
}

func testTTLWithExpiredKey(t *testing.T) {
	t.Parallel()

	// arrange
	var now uint32 = 1659954369
	expireSeconds := 600
	timer := new(mockTimer)
	timer.SetNowCallback(func() uint32 {
		switch timer.NowCallsCount() {
		case 1:
			return now
		case 2:
			return now + uint32(expireSeconds)
		}

		return now
	})
	cache := NewCacheCustomTimer(512*1024, timer)
	key := []byte("test-key")
	value := []byte("this key is expired")
	if err := cache.Set(key, value, expireSeconds); err != nil {
		t.Fatalf("prerequisite failed: could not set the key to query ttl for: %v", err)
	}

	// act
	ttl, err := cache.TTL(key)

	// assert
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("expected %v, but got %v", ErrNotFound, err)
	}
	if ttl != 0 {
		t.Errorf("expected %d, but got %d ", 0, ttl)
	}
	if timer.NowCallsCount() != 2 { // one call from set, one from ttl
		t.Errorf("expected %d, but got %d ", 2, timer.NowCallsCount())
	}
}

func testTTLWithNotFoundKey(t *testing.T) {
	t.Parallel()

	// arrange
	timer := new(mockTimer)
	cache := NewCacheCustomTimer(512*1024, timer)
	key := []byte("test-not-found-key")

	// act
	ttl, err := cache.TTL(key)

	// assert
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("expected %v, but got %v", ErrNotFound, err)
	}
	if ttl != 0 {
		t.Errorf("expected %d, but got %d ", 0, ttl)
	}
	if timer.NowCallsCount() != 0 {
		t.Errorf("expected %d, but got %d ", 0, timer.NowCallsCount())
	}
}

func TestTouch(t *testing.T) {
	cache := NewCache(1024)
	key1 := []byte("abcd")
	val1 := []byte("efgh")
	key2 := []byte("ijkl")
	val2 := []byte("mnop")
	err := cache.Set(key1, val1, 1)
	if err != nil {
		t.Error("err should be nil", err.Error())
	}
	err = cache.Set(key2, val2, 1)
	if err != nil {
		t.Error("err should be nil", err.Error())
	}
	if touched := cache.TouchedCount(); touched != 0 {
		t.Fatalf("touched count should be 0, but %d returned", touched)
	}
	err = cache.Touch(key1, 2)
	if err != nil {
		t.Error("err should be nil", err.Error())
	}
	time.Sleep(time.Second)
	ttl, err := cache.TTL(key1)
	if err != nil {
		t.Error("err should be nil", err.Error())
	}
	if ttl != 1 {
		t.Fatalf("ttl should be 1, but %d returned", ttl)
	}
	if touched := cache.TouchedCount(); touched != 1 {
		t.Fatalf("touched count should be 1, but %d returned", touched)
	}
	err = cache.Touch(key2, 2)
	if err != ErrNotFound {
		t.Error("error should be ErrNotFound after expiring")
	}
	if touched := cache.TouchedCount(); touched != 1 {
		t.Fatalf("touched count should be 1, but %d returned", touched)
	}
}

func TestAverageAccessTimeWhenUpdateInplace(t *testing.T) {
	cache := NewCache(1024)

	key := []byte("test-key")
	valueLong := []byte("very-long-de-value")
	valueShort := []byte("short")

	err := cache.Set(key, valueLong, 0)
	if err != nil {
		t.Fatal("err should be nil")
	}
	now := time.Now().Unix()
	aat := cache.AverageAccessTime()
	if (now - aat) > 1 {
		t.Fatalf("track average access time error, now:%d, aat:%d", now, aat)
	}

	time.Sleep(time.Second * 4)
	err = cache.Set(key, valueShort, 0)
	if err != nil {
		t.Fatal("err should be nil")
	}
	now = time.Now().Unix()
	aat = cache.AverageAccessTime()
	if (now - aat) > 1 {
		t.Fatalf("track average access time error, now:%d, aat:%d", now, aat)
	}
}

func TestAverageAccessTimeWhenUpdateWithNewSpace(t *testing.T) {
	cache := NewCache(1024)

	key := []byte("test-key")
	valueLong := []byte("very-long-de-value")
	valueShort := []byte("short")

	err := cache.Set(key, valueShort, 0)
	if err != nil {
		t.Fatal("err should be nil")
	}
	now := time.Now().Unix()
	aat := cache.AverageAccessTime()
	if (now - aat) > 1 {
		t.Fatalf("track average access time error, now:%d, aat:%d", now, aat)
	}

	time.Sleep(time.Second * 4)
	err = cache.Set(key, valueLong, 0)
	if err != nil {
		t.Fatal("err should be nil")
	}
	now = time.Now().Unix()
	aat = cache.AverageAccessTime()
	if (now - aat) > 2 {
		t.Fatalf("track average access time error, now:%d, aat:%d", now, aat)
	}
}

func TestSameSecondHits(t *testing.T) {
	now := uint32(100)
	cache := NewCacheCustomTimer(minBufSize, &mockTimer{nowCallback: func() uint32 { return now }})
	key, value := []byte("key"), []byte("value")
	if err := cache.Set(key, value, 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if got, err := cache.Get(key); err != nil || !bytes.Equal(got, value) {
			t.Fatalf("Get = %q, %v; want %q, nil", got, err, value)
		}
	}
	if hits := cache.HitCount(); hits != 2 {
		t.Fatalf("HitCount = %d, want 2", hits)
	}
	now++
	if _, err := cache.Get(key); err != ErrNotFound {
		t.Fatalf("Get at expiry = %v, want ErrNotFound", err)
	}
}

func TestAverageAccessTimeWithClockRollback(t *testing.T) {
	for _, tc := range []struct {
		name string
		read func(*Cache, []byte) ([]byte, error)
	}{
		{"Get", (*Cache).Get},
		{"GetFn", func(cache *Cache, key []byte) (value []byte, err error) {
			err = cache.GetFn(key, func(got []byte) error {
				value = append([]byte(nil), got...)
				return nil
			})
			return
		}},
		{"MultiGet", func(cache *Cache, key []byte) ([]byte, error) {
			values, errs := cache.MultiGet([][]byte{key, key})
			if errs[1] != nil {
				return nil, errs[1]
			}
			return values[0], errs[0]
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := uint32(100)
			timer := new(mockTimer)
			timer.SetNowCallback(func() uint32 { return now })
			cache := NewCacheCustomTimer(minBufSize, timer)
			key := []byte("key")
			value := []byte("value")
			if err := cache.Set(key, value, 60); err != nil {
				t.Fatal(err)
			}
			for _, timestamp := range []uint32{101, 99, 99, 102} {
				now = timestamp
				got, err := tc.read(cache, key)
				if err != nil || !bytes.Equal(got, value) {
					t.Fatalf("read at %d: value = %q, err = %v", now, got, err)
				}
				if got := cache.AverageAccessTime(); got != int64(now) {
					t.Fatalf("AverageAccessTime = %d, want %d", got, now)
				}
				ttl, err := cache.TTL(key)
				if err != nil || ttl != 160-now {
					t.Fatalf("TTL at %d: ttl = %d, err = %v, want %d", now, ttl, err, 160-now)
				}
			}
		})
	}
}

func TestLargeEntry(t *testing.T) {
	cacheSize := 512 * 1024
	cache := NewCache(cacheSize)
	key := make([]byte, 65536)
	val := []byte("efgh")
	err := cache.Set(key, val, 0)
	if err != ErrLargeKey {
		t.Error("large key should return ErrLargeKey")
	}
	val, err = cache.Get(key)
	if val != nil {
		t.Error("value should be nil when get a big key")
	}
	key = []byte("abcd")
	maxValLen := cacheSize/1024 - ENTRY_HDR_SIZE - len(key)
	val = make([]byte, maxValLen+1)
	err = cache.Set(key, val, 0)
	if err != ErrLargeEntry {
		t.Error("err should be ErrLargeEntry", err)
	}
	val = make([]byte, maxValLen-2)
	err = cache.Set(key, val, 0)
	if err != nil {
		t.Error(err)
	}
	val = append(val, 0)
	err = cache.Set(key, val, 0)
	if err != nil {
		t.Error(err)
	}
	val = append(val, 0)
	err = cache.Set(key, val, 0)
	if err != nil {
		t.Error(err)
	}
	if cache.OverwriteCount() != 1 {
		t.Errorf("over write count should be one, actual: %d.", cache.OverwriteCount())
	}
	val = append(val, 0)
	err = cache.Set(key, val, 0)
	if err != ErrLargeEntry {
		t.Error("err should be ErrLargeEntry", err)
	}

	cache.ResetStatistics()
	if cache.OverwriteCount() != 0 {
		t.Error("over write count should be zero.")
	}
}

func TestInt64Key(t *testing.T) {
	cache := NewCache(1024)
	err := cache.SetInt(1, []byte("abc"), 3)
	if err != nil {
		t.Error("err should be nil")
	}
	err = cache.SetInt(2, []byte("cde"), 3)
	if err != nil {
		t.Error("err should be nil")
	}
	val, err := cache.GetInt(1)
	if err != nil {
		t.Error("err should be nil")
	}
	if !bytes.Equal(val, []byte("abc")) {
		t.Error("value not equal")
	}
	time.Sleep(2 * time.Second)
	val, expiry, err := cache.GetIntWithExpiration(1)
	if err != nil {
		t.Error("err should be nil")
	}
	if !bytes.Equal(val, []byte("abc")) {
		t.Error("value not equal")
	}
	now := time.Now()
	if expiry != uint32(now.Unix()+1) {
		t.Errorf("Expiry should one second in the future but was %v", now)
	}

	affected := cache.DelInt(1)
	if !affected {
		t.Error("del should return affected true")
	}
	_, err = cache.GetInt(1)
	if err != ErrNotFound {
		t.Error("error should be ErrNotFound after being deleted")
	}
}

func TestSegmentRingIsolation(t *testing.T) {
	for _, size := range []int{minBufSize - 1, minBufSize + segmentCount + 1, 4 << 20} {
		cache := NewCache(size)
		want := max(size, minBufSize) / segmentCount
		buf := make([]byte, want)
		for i := range cache.segments {
			rb := &cache.segments[i].rb
			if len(rb.data) != want || cap(rb.data) != want {
				t.Fatalf("cache size %d, segment %d: ring len/cap = %d/%d, want %d", size, i, len(rb.data), cap(rb.data), want)
			}
			for j := range buf {
				buf[j] = byte(i)
			}
			if _, err := rb.Write(buf); err != nil {
				t.Fatal(err)
			}
		}
		for i := range cache.segments {
			if _, err := cache.segments[i].rb.ReadAt(buf, 0); err != nil {
				t.Fatal(err)
			}
			if bytes.Count(buf, []byte{byte(i)}) != want {
				t.Fatalf("cache size %d, segment %d: another ring overwrote its data", size, i)
			}
		}
	}
}

func TestGetAcrossRingBoundary(t *testing.T) {
	key := []byte("key")
	value := []byte("a value long enough to cross the end of the ring")
	ringSize := minBufSize / segmentCount
	// Leave the write cursor eight bytes from the end to split the header,
	// or forty bytes from the end to split the value.
	for _, tail := range []int{8, 40} {
		cache := NewCacheCustomTimer(minBufSize, &mockTimer{nowCallback: func() uint32 { return 100 }})
		padding := make([]byte, ringSize/4-ENTRY_HDR_SIZE-len(key))
		for i := 0; i < 4; i++ {
			if i == 3 {
				padding = padding[:len(padding)-tail]
			}
			if err := cache.Set(key, padding, 0); err != nil {
				t.Fatal(err)
			}
			if !cache.Del(key) {
				t.Fatal("failed to delete the padding entry")
			}
		}
		if err := cache.Set(key, value, 60); err != nil {
			t.Fatal(err)
		}
		got, expireAt, err := cache.GetWithExpirationAndBuf(key, make([]byte, len(value)))
		if err != nil || expireAt != 160 || !bytes.Equal(got, value) {
			t.Errorf("%d bytes left: get = %q, expiry %d, err %v", tail, got, expireAt, err)
		}
	}
}

func TestSegmentIndexSize(t *testing.T) {
	for _, tc := range []struct{ ringBytes, slots int }{
		{minBufSize / segmentCount, 32},
		{4095, 32},
		{4096, 64},
		{8192, 128},
		{16384, 256},
		{32768, 256},
	} {
		var seg segment
		seg.init(make([]byte, tc.ringBytes), defaultTimer{})
		if len(seg.slotsData) != tc.slots || int(seg.slotMask)+1 != tc.slots {
			t.Errorf("%d-byte ring: got %d pointers and mask %#x, want %d slots",
				tc.ringBytes, len(seg.slotsData), seg.slotMask, tc.slots)
		}
	}
}

func TestSmallCacheSlotCollisions(t *testing.T) {
	cache := NewCacheCustomTimer(minBufSize, &mockTimer{nowCallback: func() uint32 { return 100 }})
	seg := &cache.segments[0]
	// Different 8-bit slot IDs fold onto the last slot. Equal hash16 values
	// also require lookup to compare the keys after growing the slot.
	keys := []string{"aa", "bb", "cc"}
	hashes := []uint64{0xabcd7f00, 0xabcd3f00, 0xabcd5f00}
	for i, key := range keys {
		if err := seg.set([]byte(key), []byte(key), hashes[i], 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := seg.touch([]byte(keys[1]), hashes[1], 10); err != nil {
		t.Fatal(err)
	}
	if ttl, err := seg.ttl([]byte(keys[1]), hashes[1]); err != nil || ttl != 10 {
		t.Fatalf("ttl = %d, %v", ttl, err)
	}
	if !seg.del([]byte(keys[0]), hashes[0]) {
		t.Fatal("failed to delete the first key")
	}
	seen := make(map[string]int)
	it := cache.NewIterator()
	for entry := it.Next(); entry != nil; entry = it.Next() {
		seen[string(entry.Key)]++
	}
	if len(seen) != 2 || seen["bb"] != 1 || seen["cc"] != 1 {
		t.Fatalf("iterator returned %v", seen)
	}
	for i := 1; i < len(keys); i++ {
		value, _, err := seg.get([]byte(keys[i]), nil, hashes[i], false)
		if err != nil || string(value) != keys[i] {
			t.Fatalf("get %q = %q, %v", keys[i], value, err)
		}
	}
	cache.Clear()
	if seg.slotCap != 1 || len(seg.slotsData) != int(seg.slotMask)+1 || cache.NewIterator().Next() != nil {
		t.Fatal("clear did not reset the expanded index")
	}
	if err := seg.set([]byte("bb"), []byte("new"), hashes[1], 0); err != nil {
		t.Fatal(err)
	}
	if value, _, err := seg.get([]byte("bb"), nil, hashes[1], false); err != nil || string(value) != "new" {
		t.Fatalf("get after clear = %q, %v", value, err)
	}
	cache.Clear()
	if _, _, err := seg.get([]byte("bb"), nil, hashes[1], false); err != ErrNotFound {
		t.Fatalf("get after reusing the initial index: %v", err)
	}
}

func TestIterator(t *testing.T) {
	cache := NewCache(1024)
	count := 10000
	for i := 0; i < count; i++ {
		err := cache.Set([]byte(fmt.Sprintf("%d", i)), []byte(fmt.Sprintf("val%d", i)), 0)
		if err != nil {
			t.Error(err)
		}
	}
	// Set some value that expires to make sure expired entry is not returned.
	cache.Set([]byte("abc"), []byte("def"), 1)
	time.Sleep(2 * time.Second)
	it := cache.NewIterator()
	for i := 0; i < count; i++ {
		entry := it.Next()
		if entry == nil {
			t.Fatalf("entry is nil for %d", i)
		}
		if string(entry.Value) != "val"+string(entry.Key) {
			t.Fatalf("entry key value not match %s %s", entry.Key, entry.Value)
		}
	}
	e := it.Next()
	if e != nil {
		t.Fail()
	}
}

func TestIteratorExpireAt(t *testing.T) {
	cache := NewCache(1024)
	expireSecond := uint32(5)
	// Set some value that expires to make sure expired entry is not returned.
	cache.Set([]byte("no_expire"), []byte("def"), 0)
	cache.Set([]byte("has_expire"), []byte("exp"), int(expireSecond))

	it := cache.NewIterator()
	for {
		next := it.Next()
		if next == nil {
			break
		}
		if string(next.Key) == "no_expire" && next.ExpireAt != 0 {
			t.Fatalf("no_expire's ExpireAt should be 0")
		}
		expectExpireAt := uint32(time.Now().Unix()) + expireSecond
		if string(next.Key) == "has_expire" && next.ExpireAt != expectExpireAt {
			t.Fatalf("has_expire's ExpireAt should be 10,actually is %d", next.ExpireAt)
		}
	}
	time.Sleep(time.Duration(expireSecond) * time.Second)
	it2 := cache.NewIterator()
	for {
		next := it2.Next()
		if next == nil {
			return
		}
		if string(next.Key) == "no_expire" && next.ExpireAt != 0 {
			t.Fatalf("no_expire's ExpireAt should be 0")
		}
		if string(next.Key) == "has_expire" {
			t.Fatalf("has_expire should expired")
		}
	}
}

func TestSetLargerEntryDeletesWrongEntry(t *testing.T) {
	cachesize := 512 * 1024
	cache := NewCache(cachesize)

	value1 := "aaa"
	key1 := []byte("key1")
	value := value1
	cache.Set(key1, []byte(value), 0)

	it := cache.NewIterator()
	entry := it.Next()
	if !bytes.Equal(entry.Key, key1) {
		t.Fatalf("key %s not equal to %s", entry.Key, key1)
	}
	if !bytes.Equal(entry.Value, []byte(value)) {
		t.Fatalf("value %s not equal to %s", entry.Value, value)
	}
	entry = it.Next()
	if entry != nil {
		t.Fatalf("expected nil entry but got %s %s", entry.Key, entry.Value)
	}

	value = value1 + "XXXXXX"
	cache.Set(key1, []byte(value), 0)

	value = value1 + "XXXXYYYYYYY"
	cache.Set(key1, []byte(value), 0)
	it = cache.NewIterator()
	entry = it.Next()
	if !bytes.Equal(entry.Key, key1) {
		t.Fatalf("key %s not equal to %s", entry.Key, key1)
	}
	if !bytes.Equal(entry.Value, []byte(value)) {
		t.Fatalf("value %s not equal to %s", entry.Value, value)
	}
	entry = it.Next()
	if entry != nil {
		t.Fatalf("expected nil entry but got %s %s", entry.Key, entry.Value)
	}
}

func TestRace(t *testing.T) {
	cache := NewCache(minBufSize)
	inUse := 8
	wg := sync.WaitGroup{}
	var iters int64 = 1000

	wg.Add(6)
	addFunc := func() {
		var i int64
		for i = 0; i < iters; i++ {
			err := cache.SetInt(int64(mrand.Intn(inUse)), []byte("abc"), 1)
			if err != nil {
				t.Errorf("err: %s", err)
			}
		}
		wg.Done()
	}
	getFunc := func() {
		var i int64
		for i = 0; i < iters; i++ {
			_, _ = cache.GetInt(int64(mrand.Intn(inUse))) // it will likely error w/ delFunc running too
		}
		wg.Done()
	}
	delFunc := func() {
		var i int64
		for i = 0; i < iters; i++ {
			cache.DelInt(int64(mrand.Intn(inUse)))
		}
		wg.Done()
	}
	evacFunc := func() {
		var i int64
		for i = 0; i < iters; i++ {
			_ = cache.EvacuateCount()
			_ = cache.ExpiredCount()
			_ = cache.EntryCount()
			_ = cache.AverageAccessTime()
			_ = cache.HitCount()
			_ = cache.LookupCount()
			_ = cache.HitRate()
			_ = cache.OverwriteCount()
		}
		wg.Done()
	}
	resetFunc := func() {
		var i int64
		for i = 0; i < iters; i++ {
			cache.ResetStatistics()
		}
		wg.Done()
	}
	clearFunc := func() {
		var i int64
		for i = 0; i < iters; i++ {
			cache.Clear()
		}
		wg.Done()
	}

	go addFunc()
	go getFunc()
	go delFunc()
	go evacFunc()
	go resetFunc()
	go clearFunc()
	wg.Wait()
}

func TestConcurrentSet(t *testing.T) {
	var wg sync.WaitGroup
	cache := NewCache(256 * 1024 * 1024)
	N := 4000
	routines := 50
	wg.Add(routines)
	for k := 0; k < routines; k++ {
		go func(fact int) {
			defer wg.Done()
			for i := N * fact; i < (fact+1)*N; i++ {
				var key, value [8]byte

				binary.LittleEndian.PutUint64(key[:], uint64(i))
				binary.LittleEndian.PutUint64(value[:], uint64(i*2))
				cache.Set(key[:], value[:], 0)
			}
		}(k)
	}
	wg.Wait()
	for i := 0; i < routines*N; i++ {
		var key, value [8]byte

		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.GetWithBuf(key[:], value[:])
		var num uint64
		binary.Read(bytes.NewBuffer(value[:]), binary.LittleEndian, &num)
		if num != uint64(i*2) {
			t.Fatalf("key %d not equal to %d", int(num), (i * 2))
		}
	}
}

func TestConcurrentSameSegmentReadWrite(t *testing.T) {
	const workers, ops = 8, 4096
	cache := NewCache(8 << 20)
	keys := benchmarkSegmentKeys(workers, 0)
	var seed [64]byte
	for i := range keys {
		seed[0] = byte(i)
		if err := cache.Set(keys[i][:], seed[:], 0); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range keys {
		go func(i int) {
			defer wg.Done()
			var value, buf [64]byte
			value[0] = byte(i)
			for op := 0; op < ops; op++ {
				if op%10 == 0 {
					value[1]++
					if err := cache.Set(keys[i][:], value[:], 0); err != nil {
						t.Errorf("worker %d: %v", i, err)
						return
					}
				} else {
					got, err := cache.GetWithBuf(keys[i][:], buf[:])
					if err != nil || !bytes.Equal(got, value[:]) {
						t.Errorf("worker %d: incorrect value, err: %v", i, err)
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()
	wantWrites := int64(workers * ((ops + 9) / 10))
	wantHits := int64(workers*ops) - wantWrites
	if cache.OverwriteCount() != wantWrites || cache.HitCount() != wantHits || cache.MissCount() != 0 {
		t.Fatalf("counts: overwrites=%d, hits=%d, misses=%d; want %d, %d, 0",
			cache.OverwriteCount(), cache.HitCount(), cache.MissCount(), wantWrites, wantHits)
	}
}

func TestEvacuateCount(t *testing.T) {
	cache := NewCache(1024 * 1024)
	n := 100000
	for i := 0; i < n; i++ {
		err := cache.Set([]byte(strconv.Itoa(i)), []byte("A"), 0)
		if err != nil {
			log.Fatal(err)
		}
	}
	missingItems := 0
	for i := 0; i < n; i++ {
		res, err := cache.Get([]byte(strconv.Itoa(i)))
		if err == ErrNotFound || (err == nil && string(res) != "A") {
			missingItems++
		} else if err != nil {
			log.Fatal(err)
		}
	}
	if cache.EntryCount()+cache.EvacuateCount() != int64(n) {
		t.Fatal(cache.EvacuateCount(), cache.EvacuateCount())
	}
}

func smallCacheBenchmarkKeys(n int) [][8]byte {
	keys := make([][8]byte, n)
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:], uint64(i))
	}
	return keys
}

func BenchmarkSmallCache(b *testing.B) {
	for _, entries := range []int{0, 1, 32, 256, 4096} {
		b.Run(fmt.Sprintf("entries=%d", entries), func(b *testing.B) {
			keys := smallCacheBenchmarkKeys(entries)
			var value [32]byte
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cache := NewCache(minBufSize)
				for _, key := range keys {
					if err := cache.Set(key[:], value[:], 0); err != nil {
						b.Fatal(err)
					}
				}
				runtime.KeepAlive(cache)
			}
		})
	}
}

func BenchmarkSmallCacheRead(b *testing.B) {
	for _, entries := range []int{32, 256, 4096} {
		b.Run(fmt.Sprintf("entries=%d", entries), func(b *testing.B) {
			keys := smallCacheBenchmarkKeys(entries)
			cache := NewCache(minBufSize)
			var buf [32]byte
			for i := range keys {
				if err := cache.Set(keys[i][:], buf[:], 0); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := cache.GetWithBuf(keys[i&(entries-1)][:], buf[:]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSmallCacheClear(b *testing.B) {
	keys := smallCacheBenchmarkKeys(32)
	cache := NewCache(minBufSize)
	var value [32]byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range keys {
			if err := cache.Set(keys[j][:], value[:], 0); err != nil {
				b.Fatal(err)
			}
		}
		cache.Clear()
	}
}

func BenchmarkCacheSet(b *testing.B) {
	cache := NewCache(256 * 1024 * 1024)
	var key [8]byte
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.Set(key[:], make([]byte, 8), 0)
	}
}

func BenchmarkCacheWrite(b *testing.B) {
	for _, name := range []string{"Insert64", "Grow16To73"} {
		b.Run(name, func(b *testing.B) {
			keys := smallCacheBenchmarkKeys(4096)
			cache := NewCache(4 << 20)
			var value [73]byte
			grow := name == "Grow16To73"
			size := 64
			if grow {
				size = len(value)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for done := 0; done < b.N; {
				n := min(len(keys), b.N-done)
				cache.Clear()
				if grow {
					for i := range keys[:n] {
						if err := cache.Set(keys[i][:], value[:16], 0); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.StartTimer()
				for i := range keys[:n] {
					if err := cache.Set(keys[i][:], value[:size], 0); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				if cache.EntryCount() != int64(n) || cache.EvacuateCount() != 0 {
					b.Fatal("unexpected eviction during batch")
				}
				done += n
			}
		})
	}
	for _, name := range []string{"Overwrite64", "Evict64"} {
		b.Run(name, func(b *testing.B) {
			n := 256
			if name == "Evict64" {
				n = 16384
			}
			keys := smallCacheBenchmarkKeys(n)
			cache := NewCache(minBufSize)
			var values [2][64]byte
			values[1][0] = 1
			for i := range keys {
				if err := cache.Set(keys[i][:], values[1][:], 60); err != nil {
					b.Fatal(err)
				}
			}
			evictions := cache.EvacuateCount()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := cache.Set(keys[i&(n-1)][:], values[(i/n)&1][:], 60); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if name == "Overwrite64" && cache.OverwriteCount() != int64(b.N) {
				b.Fatal("expected all writes to overwrite live entries")
			}
			if name == "Evict64" && b.N >= n && cache.EvacuateCount() == evictions {
				b.Fatal("expected writes to evict entries")
			}
		})
	}
}

func BenchmarkParallelCacheSet(b *testing.B) {
	cache := NewCache(256 * 1024 * 1024)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var key, value [8]byte
		for i := 0; pb.Next(); i++ {
			binary.LittleEndian.PutUint64(key[:], uint64(i))
			if err := cache.Set(key[:], value[:], 0); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMapSet(b *testing.B) {
	m := make(map[string][]byte)
	var key [8]byte
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		m[string(key[:])] = make([]byte, 8)
	}
}

func BenchmarkCacheGet(b *testing.B) {
	b.ReportAllocs()
	b.StopTimer()
	cache := NewCache(256 * 1024 * 1024)
	var key [8]byte
	buf := make([]byte, 64)
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.Set(key[:], buf, 0)
	}
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.Get(key[:])
	}
}

func BenchmarkCacheGetFn(b *testing.B) {
	b.ReportAllocs()
	b.StopTimer()
	cache := NewCache(256 * 1024 * 1024)
	var key [8]byte
	buf := make([]byte, 64)
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.Set(key[:], buf, 0)
	}
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		_ = cache.GetFn(key[:], func(val []byte) error {
			_ = val
			return nil
		})
	}
	b.Logf("b.N: %d; hit rate: %f", b.N, cache.HitRate())
}

const (
	benchDataSize  = 10_000
	benchBatchSize = 100
	benchValueSize = 64
)

func newParallelReadBenchmarkCache(b *testing.B) (*Cache, [][]byte) {
	b.Helper()
	cache := NewCache(256 * 1024 * 1024)
	keys := make([][]byte, benchDataSize)
	var value [benchValueSize]byte
	for i := range keys {
		key := make([]byte, 8)
		binary.LittleEndian.PutUint64(key, uint64(i))
		if err := cache.Set(key, value[:], 0); err != nil {
			b.Fatal(err)
		}
		keys[i] = key
	}
	b.Cleanup(func() {
		if misses := cache.MissCount(); misses != 0 {
			b.Errorf("got %d misses reading preloaded keys", misses)
		}
	})
	return cache, keys
}

func BenchmarkParallelCacheGet(b *testing.B) {
	cache, keys := newParallelReadBenchmarkCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i++ {
			cache.Get(keys[i%benchDataSize])
		}
	})
}

func BenchmarkCacheGetWithBuf(b *testing.B) {
	b.ReportAllocs()
	b.StopTimer()
	cache := NewCache(256 * 1024 * 1024)
	var key [8]byte
	buf := make([]byte, 64)
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.Set(key[:], buf, 0)
	}
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.GetWithBuf(key[:], buf)
	}
}

func BenchmarkParallelCacheGetWithBuf(b *testing.B) {
	cache, keys := newParallelReadBenchmarkCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var buf [benchValueSize]byte
		for i := 0; pb.Next(); i++ {
			cache.GetWithBuf(keys[i%benchDataSize], buf[:])
		}
	})
}

func benchmarkSegmentKeys(workers, stride int) [][8]byte {
	keys := make([][8]byte, workers)
	var id uint64
	for i := range keys {
		for {
			binary.LittleEndian.PutUint64(keys[i][:], id)
			id++
			if hashFunc(keys[i][:])&segmentAndOpVal == uint64(i*stride) {
				break
			}
		}
	}
	return keys
}

// Give each worker one resident key so that sharing of a mutex cache line
// can be measured independently of contention on the same segment.
func BenchmarkParallelSegmentRead(b *testing.B) {
	for _, name := range []string{"Adjacent", "Spread", "SameSegment"} {
		b.Run(name, func(b *testing.B) {
			workers := runtime.GOMAXPROCS(0)
			if workers > segmentCount {
				b.Skip("requires at most one worker per segment")
			}
			stride := 1
			switch name {
			case "Spread":
				stride = segmentCount / workers
			case "SameSegment":
				stride = 0
			}
			cache := NewCache(8 << 20)
			keys := benchmarkSegmentKeys(workers, stride)
			var value [benchValueSize]byte
			for i := range keys {
				value[0] = byte(i)
				if err := cache.Set(keys[i][:], value[:], 0); err != nil {
					b.Fatal(err)
				}
			}
			var workerID atomic.Uint32
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := int(workerID.Add(1)) - 1
				var buf [benchValueSize]byte
				for pb.Next() {
					got, err := cache.GetWithBuf(keys[i][:], buf[:])
					if err != nil || len(got) != len(buf) || got[0] != byte(i) {
						b.Errorf("worker %d: incorrect value: %v, %v", i, got, err)
						return
					}
				}
			})
			b.StopTimer()
			if cache.HitCount() != int64(b.N) || cache.MissCount() != 0 {
				b.Fatal("expected all operations to be cache hits")
			}
		})
	}
}

func BenchmarkParallelSegmentMixed(b *testing.B) {
	for _, placement := range []string{"SameSegment", "Spread"} {
		for _, workload := range []struct {
			name       string
			writeEvery int
		}{
			{"Read90Write10", 10},
			{"Overwrite", 1},
		} {
			b.Run(placement+"/"+workload.name, func(b *testing.B) {
				workers := runtime.GOMAXPROCS(0)
				if workers > segmentCount {
					b.Skip("requires at most one worker per segment")
				}
				stride := 0
				if placement == "Spread" {
					stride = segmentCount / workers
				}
				cache := NewCache(8 << 20)
				keys := benchmarkSegmentKeys(workers, stride)
				var seed [benchValueSize]byte
				for i := range keys {
					seed[0] = byte(i)
					if err := cache.Set(keys[i][:], seed[:], 0); err != nil {
						b.Fatal(err)
					}
				}
				var workerID atomic.Uint32
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					i := int(workerID.Add(1)) - 1
					var value, buf [benchValueSize]byte
					value[0] = byte(i)
					for op := 0; pb.Next(); op++ {
						if op%workload.writeEvery == 0 {
							value[1]++
							if err := cache.Set(keys[i][:], value[:], 0); err != nil {
								b.Error(err)
								return
							}
						} else {
							got, err := cache.GetWithBuf(keys[i][:], buf[:])
							if err != nil || !bytes.Equal(got, value[:]) {
								b.Errorf("worker %d: incorrect value, err: %v", i, err)
								return
							}
						}
					}
				})
				b.StopTimer()
				if cache.HitCount()+cache.OverwriteCount() != int64(b.N) || cache.MissCount() != 0 {
					b.Fatal("expected all operations to hit or overwrite resident keys")
				}
			})
		}
	}
}

type benchmarkClock uint32

func (c *benchmarkClock) Now() uint32 { return uint32(*c) }

func BenchmarkTouchMetadata(b *testing.B) {
	for _, name := range []string{"SameSecond", "TTLChange", "NextSecond"} {
		b.Run(name, func(b *testing.B) {
			clock := benchmarkClock(100)
			cache := NewCacheCustomTimer(minBufSize, &clock)
			key := []byte("key")
			if err := cache.Set(key, []byte("value"), 60); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ttl := 60
				switch name {
				case "TTLChange":
					ttl += (i + 1) & 1
				case "NextSecond":
					clock++
				}
				if err := cache.Touch(key, ttl); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if cache.TouchedCount() != int64(b.N) {
				b.Fatal("unexpected touch count")
			}
		})
	}
}

func BenchmarkParallelRandomRead(b *testing.B) {
	for _, n := range []int{256, 1 << 18} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			cache := NewCache(max(4<<20, n*512))
			keys := smallCacheBenchmarkKeys(n)
			var value [256]byte
			for i := range keys {
				binary.LittleEndian.PutUint64(value[:], uint64(i))
				if err := cache.Set(keys[i][:], value[:], 0); err != nil {
					b.Fatal(err)
				}
			}
			if cache.EntryCount() != int64(n) || cache.EvacuateCount() != 0 {
				b.Fatal("working set must remain resident")
			}
			var workerID atomic.Uint32
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				rng := mrand.New(mrand.NewSource(int64(workerID.Add(1))))
				var buf [256]byte
				for pb.Next() {
					i := rng.Intn(n)
					got, err := cache.GetWithBuf(keys[i][:], buf[:])
					if err != nil || len(got) != len(buf) || binary.LittleEndian.Uint64(got) != uint64(i) {
						b.Errorf("key %d: incorrect value or error: %v", i, err)
						return
					}
				}
			})
			b.StopTimer()
			if cache.HitCount() != int64(b.N) || cache.MissCount() != 0 {
				b.Fatal("expected all operations to be cache hits")
			}
		})
	}
}

func BenchmarkCacheGetWithExpiration(b *testing.B) {
	b.StopTimer()
	cache := NewCache(256 * 1024 * 1024)
	var key [8]byte
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.Set(key[:], make([]byte, 8), 0)
	}
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		cache.GetWithExpiration(key[:])
	}
}

func BenchmarkParallelCacheGetBatched(b *testing.B) {
	cache, keys := newParallelReadBenchmarkCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i++ {
			start := i % (benchDataSize - benchBatchSize + 1)
			for _, key := range keys[start : start+benchBatchSize] {
				cache.Get(key)
			}
		}
	})
}

func BenchmarkMultiGet(b *testing.B) {
	cache, keys := newParallelReadBenchmarkCache(b)
	for _, n := range []int{1, 8, 32, 100, 128, 129, 1024, 4096} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				start := i % (len(keys) - n + 1)
				cache.MultiGet(keys[start : start+n])
			}
		})
	}
}

func BenchmarkParallelCacheMultiGetBatched(b *testing.B) {
	cache, keys := newParallelReadBenchmarkCache(b)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i++ {
			start := i % (benchDataSize - benchBatchSize + 1)
			cache.MultiGet(keys[start : start+benchBatchSize])
		}
	})
}

func BenchmarkMapGet(b *testing.B) {
	b.StopTimer()
	m := make(map[string][]byte)
	var key [8]byte
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		m[string(key[:])] = make([]byte, 8)
	}
	b.StartTimer()
	var hitCount int64
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		if m[string(key[:])] != nil {
			hitCount++
		}
	}
}

func BenchmarkHashFunc(b *testing.B) {
	key := make([]byte, 8)
	rand.Read(key)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hashFunc(key)
	}
}

func benchmarkTTL(expireSeconds int) func(b *testing.B) {
	return func(b *testing.B) {
		cache := NewCache(512 * 1024)
		key := []byte("bench-ttl-key")
		value := []byte("bench-ttl-value")
		if err := cache.Set(key, value, expireSeconds); err != nil {
			b.Fatalf("prerequisite failed: could not set the key to query TTL for: %v", err)
		}

		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			_, err := cache.TTL(key)
			if err != nil {
				b.Error(err)
			}
		}
	}
}

func BenchmarkTTL_withKeyThatDoesNotExpire(b *testing.B) {
	benchmarkTTL(0)(b)
}

func BenchmarkTTL_withKeyThatDoesExpire(b *testing.B) {
	benchmarkTTL(30)(b)
}

func TestConcurrentGetTTL(t *testing.T) {
	cache := NewCache(256 * 1024 * 1024)
	primaryKey := []byte("hello")
	primaryVal := []byte("world")
	cache.Set(primaryKey, primaryVal, 2)

	// Do concurrent mutation by adding various keys.
	for i := 0; i < 1000; i++ {
		go func(idx int) {
			keyValue := []byte(fmt.Sprintf("counter_%d", idx))
			cache.Set(keyValue, keyValue, 0)
		}(i)
	}

	// While trying to read the TTL.
	_, err := cache.TTL(primaryKey)
	if err != nil {
		t.Fatalf("Failed to get the TTL with an error: %+v", err)
	}
}

func TestSetAndGet(t *testing.T) {
	cache := NewCache(1024)
	key := []byte("abcd")
	val1 := []byte("efgh")

	_, found, _ := cache.SetAndGet(key, val1, 0)
	if found == true {
		t.Fatalf("SetAndGet unexpected found data")
	}

	val2 := []byte("ijkl")
	rval, found, _ := cache.SetAndGet(key, val2, 0)
	if found == false {
		t.Fatalf("SetAndGet expected found data")
	}
	if string(val1) != string(rval) {
		t.Fatalf("SetAndGet expected SetAndGet %s: got %s", string(val1), string(rval))
	}
}

func TestUpdate(t *testing.T) {
	testName := "Update"
	cache := NewCache(1024)
	key := []byte("abcd")
	val1 := []byte("efgh")
	val2 := []byte("ijkl")

	var found, replaced bool
	var err error
	var prevVal, updaterVal []byte
	updaterReplace := false
	expireSeconds := 123

	updater := func(value []byte, found bool) ([]byte, bool, int) {
		prevVal = value
		return updaterVal, updaterReplace, expireSeconds
	}

	setUpdaterResponse := func(value []byte, replace bool) {
		updaterVal = value
		updaterReplace = replace
	}

	assertExpectations := func(testCase int, expectedFound, expectedReplaced bool, expectedPrevVal []byte,
		expectedVal []byte,
	) {
		failPrefix := fmt.Sprintf("%s(%d)", testName, testCase)

		if expectedFound != found {
			t.Fatalf("%s found should be %v", failPrefix, expectedFound)
		}
		if expectedReplaced != replaced {
			t.Fatalf("%s found should be %v", failPrefix, expectedReplaced)
		}
		if err != nil {
			t.Fatalf("%s unexpected err %v", failPrefix, err)
		}
		if string(prevVal) != string(expectedPrevVal) {
			t.Fatalf("%s previous value expected %s instead of %s", failPrefix, string(expectedPrevVal),
				string(prevVal))
		}

		// Check value
		value, err := cache.Get(key)
		if err == ErrNotFound && expectedVal != nil {
			t.Fatalf("%s previous value expected %s instead of nil", failPrefix, string(expectedVal))
		}
		if string(value) != string(expectedVal) {
			t.Fatalf("%s previous value expected %s instead of %s", failPrefix, string(expectedVal), string(value))
		}
	}

	// Doesn't exist yet, decide not to update, set should not be called
	found, replaced, err = cache.Update(key, updater)
	assertExpectations(1, false, false, nil, nil)

	// Doesn't exist yet, decide to update, set should be called with new value
	setUpdaterResponse(val1, true)
	found, replaced, err = cache.Update(key, updater)
	assertExpectations(2, false, true, nil, val1)

	// Key exists, decide to update, updater is given old value and set should be called with new value
	setUpdaterResponse(val2, true)
	found, replaced, err = cache.Update(key, updater)
	assertExpectations(3, true, true, val1, val2)

	// Key exists, decide not to update, updater is given old value and set should not be called
	setUpdaterResponse(val1, false)
	found, replaced, err = cache.Update(key, updater)
	assertExpectations(4, true, false, val2, val2)
}

func TestBenchmarkCacheGetWithBuf(t *testing.T) {
	alloc := testing.Benchmark(BenchmarkCacheGetWithBuf).AllocsPerOp()
	if alloc > 0 {
		t.Errorf("current alloc count '%d' is higher than 0", alloc)
	}
}

func TestBenchmarkCacheSet(t *testing.T) {
	alloc := testing.Benchmark(BenchmarkCacheSet).AllocsPerOp()
	if alloc > 0 {
		t.Errorf("current alloc count '%d' is higher than 0", alloc)
	}
}

func TestExpireSecondsOverflowDoesNotWrap(t *testing.T) {
	timer := new(mockTimer)
	const now uint32 = 1_700_000_000
	timer.SetNowCallback(func() uint32 { return now })
	cache := NewCacheCustomTimer(1024*1024, timer)

	// now + uint32(expireSeconds) wraps to 0 → historically stored as no-expire.
	wrapToZero := int(^uint32(0) - now + 1)
	if err := cache.Set([]byte("k0"), []byte("v0"), wrapToZero); err != nil {
		t.Fatal(err)
	}
	_, expireAt, err := cache.GetWithExpiration([]byte("k0"))
	if err != nil {
		t.Fatal(err)
	}
	if expireAt == 0 {
		t.Fatalf("Set(..., expireSeconds=%d) stored expireAt=0 (never expires)", wrapToZero)
	}
	if expireAt <= now {
		t.Fatalf("expireAt=%d should be after now=%d", expireAt, now)
	}

	// wraps to a small past timestamp → historically an immediate miss.
	wrapToPast := int(^uint32(0) - now + 5) // sum == 4
	if err := cache.Set([]byte("k1"), []byte("v1"), wrapToPast); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get([]byte("k1")); err != nil {
		t.Fatalf("Set(..., expireSeconds=%d) should keep a future expiry; Get returned %v", wrapToPast, err)
	}

	// Historical truncation: expireSeconds = 2^32+60 must still mean ttl=60, not MaxUint32.
	trunc := int((uint64(1) << 32) + 60)
	if err := cache.Set([]byte("k2"), []byte("v2"), trunc); err != nil {
		t.Fatal(err)
	}
	_, expireAt, err = cache.GetWithExpiration([]byte("k2"))
	if err != nil {
		t.Fatal(err)
	}
	if expireAt != now+60 {
		t.Fatalf("truncated large expireSeconds: expireAt=%d, want %d", expireAt, now+60)
	}

	// Touch shares the wrap path.
	if err := cache.Set([]byte("k3"), []byte("v3"), 60); err != nil {
		t.Fatal(err)
	}
	if err := cache.Touch([]byte("k3"), wrapToZero); err != nil {
		t.Fatal(err)
	}
	_, expireAt, err = cache.GetWithExpiration([]byte("k3"))
	if err != nil {
		t.Fatal(err)
	}
	if expireAt == 0 {
		t.Fatalf("Touch(..., expireSeconds=%d) stored expireAt=0 (never expires)", wrapToZero)
	}
}
