// Copyright IBM Corp. 2014, 2025
// SPDX-License-Identifier: MPL-2.0

package common

import (
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Azure/go-autorest/autorest"
	"github.com/hashicorp/go-azure-sdk/sdk/client"
)

const (
	rateLimitHeaderPrefix = "x-ms-ratelimit-remaining-"
	defaultThreshold      = 100
	defaultMaxDelay       = 2 * time.Second
	defaultStateExpiry    = 60 * time.Second
)

type rateLimitEntry struct {
	remaining int
	updatedAt time.Time
}

type AzureRateLimiter struct {
	mu          sync.Mutex
	entries     map[string]*rateLimitEntry
	threshold   int
	maxDelay    time.Duration
	stateExpiry time.Duration
}

func NewAzureRateLimiter(threshold int, maxDelay time.Duration) *AzureRateLimiter {
	return &AzureRateLimiter{
		entries:     make(map[string]*rateLimitEntry),
		threshold:   threshold,
		maxDelay:    maxDelay,
		stateExpiry: defaultStateExpiry,
	}
}

func (rl *AzureRateLimiter) updateFromResponse(resp *http.Response) {
	if resp == nil {
		return
	}

	now := time.Now()
	rl.mu.Lock()
	defer rl.mu.Unlock()

	for name, values := range resp.Header {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, rateLimitHeaderPrefix) {
			continue
		}
		if len(values) == 0 {
			continue
		}

		remaining, err := strconv.Atoi(strings.TrimSpace(values[0]))
		if err != nil {
			continue
		}

		scope := strings.TrimPrefix(lower, rateLimitHeaderPrefix)
		entry, exists := rl.entries[scope]
		if !exists {
			entry = &rateLimitEntry{}
			rl.entries[scope] = entry
		}
		entry.remaining = remaining
		entry.updatedAt = now

		if remaining < rl.threshold {
			log.Printf("[WARN] Azure rate limit for %q is low: %d remaining (threshold: %d)", scope, remaining, rl.threshold)
		} else {
			log.Printf("[DEBUG] Azure rate limit for %q: %d remaining", scope, remaining)
		}
	}
}

func (rl *AzureRateLimiter) calculateDelay() time.Duration {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := time.Now()
	minRemaining := math.MaxInt32
	found := false

	for scope, entry := range rl.entries {
		if now.Sub(entry.updatedAt) > rl.stateExpiry {
			delete(rl.entries, scope)
			continue
		}
		if entry.remaining < minRemaining {
			minRemaining = entry.remaining
			found = true
		}
	}

	if !found || minRemaining >= rl.threshold {
		return 0
	}

	if minRemaining <= 0 {
		return rl.maxDelay
	}

	ratio := 1.0 - float64(minRemaining)/float64(rl.threshold)
	return time.Duration(float64(rl.maxDelay) * ratio)
}

func (rl *AzureRateLimiter) ResponseMiddleware() client.ResponseMiddleware {
	return func(req *http.Request, resp *http.Response) (*http.Response, error) {
		rl.updateFromResponse(resp)
		return resp, nil
	}
}

func (rl *AzureRateLimiter) RequestMiddleware() client.RequestMiddleware {
	return func(req *http.Request) (*http.Request, error) {
		delay := rl.calculateDelay()
		if delay <= 0 {
			return req, nil
		}

		log.Printf("[WARN] Azure rate limit throttle: delaying request to %s by %s", req.URL.Path, delay)

		select {
		case <-time.After(delay):
		case <-req.Context().Done():
			return req, req.Context().Err()
		}

		return req, nil
	}
}

func (rl *AzureRateLimiter) AutorestSendDecorator() autorest.SendDecorator {
	return func(s autorest.Sender) autorest.Sender {
		return autorest.SenderFunc(func(r *http.Request) (*http.Response, error) {
			delay := rl.calculateDelay()
			if delay > 0 {
				log.Printf("[WARN] Azure rate limit throttle: delaying request to %s by %s", r.URL.Path, delay)
				select {
				case <-time.After(delay):
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
			}
			resp, err := s.Do(r)
			if err == nil {
				rl.updateFromResponse(resp)
			}
			return resp, err
		})
	}
}
