// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package common

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestUpdateFromResponse_ValidHeaders(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)

	resp := &http.Response{
		Header: http.Header{
			"X-Ms-Ratelimit-Remaining-Subscription-Reads":  {"150"},
			"X-Ms-Ratelimit-Remaining-Subscription-Writes": {"50"},
		},
	}
	rl.updateFromResponse(resp)

	rl.mu.Lock()
	defer rl.mu.Unlock()

	if entry, ok := rl.entries["subscription-reads"]; !ok {
		t.Fatal("expected subscription-reads entry")
	} else if entry.remaining != 150 {
		t.Errorf("expected remaining=150, got %d", entry.remaining)
	}

	if entry, ok := rl.entries["subscription-writes"]; !ok {
		t.Fatal("expected subscription-writes entry")
	} else if entry.remaining != 50 {
		t.Errorf("expected remaining=50, got %d", entry.remaining)
	}
}

func TestUpdateFromResponse_NilResponse(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	rl.updateFromResponse(nil)

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if len(rl.entries) != 0 {
		t.Errorf("expected 0 entries, got %d", len(rl.entries))
	}
}

func TestUpdateFromResponse_NonIntegerValue(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)

	resp := &http.Response{
		Header: http.Header{
			"X-Ms-Ratelimit-Remaining-Subscription-Reads": {"not-a-number"},
		},
	}
	rl.updateFromResponse(resp)

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if len(rl.entries) != 0 {
		t.Errorf("expected 0 entries for non-integer header, got %d", len(rl.entries))
	}
}

func TestUpdateFromResponse_EmptyValue(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)

	resp := &http.Response{
		Header: http.Header{
			"X-Ms-Ratelimit-Remaining-Subscription-Reads": {""},
		},
	}
	rl.updateFromResponse(resp)

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if len(rl.entries) != 0 {
		t.Errorf("expected 0 entries for empty header, got %d", len(rl.entries))
	}
}

func TestUpdateFromResponse_IgnoresUnrelatedHeaders(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)

	resp := &http.Response{
		Header: http.Header{
			"Content-Type":            {"application/json"},
			"X-Ms-Correlation-Id":     {"abc-123"},
			"X-Ms-Request-Id":         {"def-456"},
		},
	}
	rl.updateFromResponse(resp)

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if len(rl.entries) != 0 {
		t.Errorf("expected 0 entries for unrelated headers, got %d", len(rl.entries))
	}
}

func TestCalculateDelay_NoEntries(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	delay := rl.calculateDelay()
	if delay != 0 {
		t.Errorf("expected 0 delay with no entries, got %s", delay)
	}
}

func TestCalculateDelay_AboveThreshold(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	rl.mu.Lock()
	rl.entries["subscription-reads"] = &rateLimitEntry{remaining: 150, updatedAt: time.Now()}
	rl.mu.Unlock()

	delay := rl.calculateDelay()
	if delay != 0 {
		t.Errorf("expected 0 delay above threshold, got %s", delay)
	}
}

func TestCalculateDelay_BelowThreshold(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	rl.mu.Lock()
	rl.entries["subscription-reads"] = &rateLimitEntry{remaining: 50, updatedAt: time.Now()}
	rl.mu.Unlock()

	delay := rl.calculateDelay()
	expected := time.Second // 50% of maxDelay (remaining=50, threshold=100, ratio=0.5)
	tolerance := 10 * time.Millisecond
	if delay < expected-tolerance || delay > expected+tolerance {
		t.Errorf("expected ~%s delay, got %s", expected, delay)
	}
}

func TestCalculateDelay_ZeroRemaining(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	rl.mu.Lock()
	rl.entries["subscription-reads"] = &rateLimitEntry{remaining: 0, updatedAt: time.Now()}
	rl.mu.Unlock()

	delay := rl.calculateDelay()
	if delay != 2*time.Second {
		t.Errorf("expected maxDelay (2s) at zero remaining, got %s", delay)
	}
}

func TestCalculateDelay_UsesMinimumAcrossScopes(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	now := time.Now()
	rl.mu.Lock()
	rl.entries["subscription-reads"] = &rateLimitEntry{remaining: 200, updatedAt: now}
	rl.entries["subscription-writes"] = &rateLimitEntry{remaining: 25, updatedAt: now}
	rl.mu.Unlock()

	delay := rl.calculateDelay()
	expected := 1500 * time.Millisecond // 75% of maxDelay (remaining=25, threshold=100)
	tolerance := 10 * time.Millisecond
	if delay < expected-tolerance || delay > expected+tolerance {
		t.Errorf("expected ~%s delay (uses min scope), got %s", expected, delay)
	}
}

func TestCalculateDelay_StaleStateExpired(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	rl.stateExpiry = 100 * time.Millisecond

	rl.mu.Lock()
	rl.entries["subscription-reads"] = &rateLimitEntry{remaining: 0, updatedAt: time.Now().Add(-200 * time.Millisecond)}
	rl.mu.Unlock()

	delay := rl.calculateDelay()
	if delay != 0 {
		t.Errorf("expected 0 delay for expired state, got %s", delay)
	}

	rl.mu.Lock()
	if len(rl.entries) != 0 {
		t.Errorf("expected expired entries to be cleaned up, got %d", len(rl.entries))
	}
	rl.mu.Unlock()
}

func TestConcurrentAccess(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		remaining := i * 4

		go func(r int) {
			defer wg.Done()
			resp := &http.Response{
				Header: http.Header{
					"X-Ms-Ratelimit-Remaining-Subscription-Reads": {string(rune('0' + r%10))},
				},
			}
			rl.updateFromResponse(resp)
		}(remaining)

		go func() {
			defer wg.Done()
			rl.calculateDelay()
		}()
	}
	wg.Wait()
}

func TestResponseMiddleware(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	middleware := rl.ResponseMiddleware()

	req, _ := http.NewRequest("GET", "https://management.azure.com/test", nil)
	resp := &http.Response{
		Header: http.Header{
			"X-Ms-Ratelimit-Remaining-Subscription-Reads": {"42"},
		},
	}

	result, err := middleware(req, resp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != resp {
		t.Error("expected response to be returned unchanged")
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if entry, ok := rl.entries["subscription-reads"]; !ok {
		t.Fatal("expected entry to be created by middleware")
	} else if entry.remaining != 42 {
		t.Errorf("expected remaining=42, got %d", entry.remaining)
	}
}

func TestRequestMiddleware_NoDelay(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	middleware := rl.RequestMiddleware()

	req, _ := http.NewRequest("GET", "https://management.azure.com/test", nil)
	start := time.Now()
	result, err := middleware(req)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != req {
		t.Error("expected request to be returned unchanged")
	}
	if elapsed > 100*time.Millisecond {
		t.Errorf("expected no delay, but took %s", elapsed)
	}
}

func TestRequestMiddleware_ContextCancellation(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)
	rl.mu.Lock()
	rl.entries["subscription-reads"] = &rateLimitEntry{remaining: 0, updatedAt: time.Now()}
	rl.mu.Unlock()

	middleware := rl.RequestMiddleware()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", "https://management.azure.com/test", nil)

	cancel()
	_, err := middleware(req)
	if err == nil {
		t.Fatal("expected context cancellation error")
	}
}

func TestUpdateFromResponse_WhitespaceInValue(t *testing.T) {
	rl := NewAzureRateLimiter(100, 2*time.Second)

	resp := &http.Response{
		Header: http.Header{
			"X-Ms-Ratelimit-Remaining-Subscription-Reads": {" 75 "},
		},
	}
	rl.updateFromResponse(resp)

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if entry, ok := rl.entries["subscription-reads"]; !ok {
		t.Fatal("expected entry for whitespace-padded value")
	} else if entry.remaining != 75 {
		t.Errorf("expected remaining=75, got %d", entry.remaining)
	}
}
