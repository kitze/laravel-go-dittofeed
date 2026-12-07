// Package dittofeed provides a lightweight Dittofeed HTTP client for Identify,
// Track, and Batch lifecycle marketing events with deterministic UUIDv5 message
// IDs, context-aware retries, and Laravel for Go package integration.
package dittofeed

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultAPIURL is the default Dittofeed API base URL when neither
	// Config.APIURL nor Config.Host is supplied.
	DefaultAPIURL = "https://app.dittofeed.com"

	// DefaultTimeout is the per-request HTTP timeout when Config.Timeout is unset.
	DefaultTimeout = 5 * time.Second

	// DefaultRetryBaseDelay is the initial exponential backoff delay between retries.
	DefaultRetryBaseDelay = 200 * time.Millisecond

	// MessageTypeIdentify identifies a user and updates their traits.
	MessageTypeIdentify = "identify"
	// MessageTypeTrack records a user lifecycle event.
	MessageTypeTrack = "track"
	// MessageTypeScreen records a mobile screen view.
	MessageTypeScreen = "screen"
	// MessageTypePage records a web page view.
	MessageTypePage = "page"
)

var (
	// ErrDisabled is returned when the Dittofeed client has no write key or is disabled.
	ErrDisabled = errors.New("dittofeed: client is disabled or missing write key")
	// ErrInvalidConfig is returned when APIURL or client configuration is malformed.
	ErrInvalidConfig = errors.New("dittofeed: invalid API URL or configuration")
	// ErrInvalidMessage is returned when a message is missing required fields.
	ErrInvalidMessage = errors.New("dittofeed: invalid message")
	// ErrEmptyBatch is returned when Batch is invoked with zero messages.
	ErrEmptyBatch = errors.New("dittofeed: batch is empty")
)

// DispatchStatus summarizes the outcome of a best-effort DispatchBatch call.
type DispatchStatus string

const (
	StatusSent     DispatchStatus = "sent"
	StatusDisabled DispatchStatus = "disabled"
	StatusSkipped  DispatchStatus = "skipped"
	StatusFailed   DispatchStatus = "failed"
)

// APIError represents a non-2xx HTTP response returned by Dittofeed.
type APIError struct {
	StatusCode int
	Endpoint   string
	Body       string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	body := strings.TrimSpace(e.Body)
	if len(body) > 256 {
		body = body[:256] + "..."
	}
	if body == "" {
		return fmt.Sprintf("dittofeed: %s returned HTTP %d", e.Endpoint, e.StatusCode)
	}
	return fmt.Sprintf("dittofeed: %s returned HTTP %d: %s", e.Endpoint, e.StatusCode, body)
}

// IsRetryable reports whether this APIError is eligible for retry (408, 429, or 5xx).
func (e *APIError) IsRetryable() bool {
	if e == nil {
		return false
	}
	return e.StatusCode == http.StatusRequestTimeout ||
		e.StatusCode == http.StatusTooManyRequests ||
		e.StatusCode >= http.StatusInternalServerError
}

// Message is a single Dittofeed ingestion event inside a batch or standalone call.
type Message struct {
	Type        string         `json:"type"`
	MessageID   string         `json:"messageId"`
	Timestamp   string         `json:"timestamp,omitempty"`
	UserID      string         `json:"userId,omitempty"`
	AnonymousID string         `json:"anonymousId,omitempty"`
	Traits      map[string]any `json:"traits,omitempty"`
	Event       string         `json:"event,omitempty"`
	Properties  map[string]any `json:"properties,omitempty"`
	Context     map[string]any `json:"context,omitempty"`
}

// BatchRequest is the JSON payload sent to /api/public/apps/batch.
type BatchRequest struct {
	Batch []Message `json:"batch"`
}

// IdentifyRequest describes a user identification call.
type IdentifyRequest struct {
	UserID      string
	AnonymousID string
	MessageID   string
	// Seed optionally derives a deterministic UUIDv5 MessageID when MessageID is empty.
	Seed      string
	Timestamp time.Time
	Traits    map[string]any
	Context   map[string]any
}

// TrackRequest describes a user event tracking call.
type TrackRequest struct {
	UserID      string
	AnonymousID string
	Event       string
	MessageID   string
	// Seed optionally derives a deterministic UUIDv5 MessageID when MessageID is empty.
	Seed       string
	Timestamp  time.Time
	Properties map[string]any
	Context    map[string]any
}

// LifecycleEvent describes an atomic identify + track pair keyed by a shared
// deterministic seed so retries produce identical message IDs.
type LifecycleEvent struct {
	Seed       string
	UserID     string
	Email      string
	Traits     map[string]any
	Event      string
	Properties map[string]any
	Timestamp  time.Time
}
