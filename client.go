package dittofeed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Config configures a Dittofeed HTTP client.
type Config struct {
	// Enabled toggles dispatching when used with Laravel Package integration.
	// In standalone NewClient(cfg), the client is active whenever WriteKey is
	// non-empty and Disabled is false.
	Disabled bool
	// APIURL is the primary Dittofeed base URL (e.g. "https://dittofeed.example.com").
	APIURL string
	// Host is an optional fallback base URL (matching DITTOFEED_HOST).
	Host string
	// WriteKey is the Dittofeed Public Write Key (raw token or prefixed with "Basic "/"Bearer ").
	WriteKey string
	// Timeout is the per-attempt HTTP timeout (defaults to DefaultTimeout).
	Timeout time.Duration
	// MaxRetries is the maximum number of retry attempts on transient network,
	// 408, 429, or 5xx errors (0 disables retries).
	MaxRetries int
	// RetryBaseDelay is the base delay for exponential backoff (defaults to DefaultRetryBaseDelay).
	RetryBaseDelay time.Duration
	// HTTPClient optionally overrides the default http.Client.
	HTTPClient *http.Client
	// DefaultTraits are merged into every Identify message (per-message traits take precedence).
	DefaultTraits map[string]any
	// DefaultProperties are merged into every Track message (per-message properties take precedence).
	DefaultProperties map[string]any
	// Now optionally overrides the clock for tests.
	Now func() time.Time
}

// ResolveAPIURL resolves the normalized Dittofeed API base URL without trailing slash.
func (c Config) ResolveAPIURL() string {
	for _, candidate := range []string{c.APIURL, c.Host} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return strings.TrimRight(trimmed, "/")
		}
	}
	return DefaultAPIURL
}

// Validate checks that the configured API URL is a valid http(s) URL.
func (c Config) Validate() error {
	base := c.ResolveAPIURL()
	u, err := url.Parse(base)
	if err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") ||
		u.Hostname() == "" ||
		u.RawQuery != "" ||
		u.ForceQuery ||
		u.Fragment != "" ||
		strings.Contains(base, "#") {
		return fmt.Errorf("%w: %q", ErrInvalidConfig, base)
	}
	return nil
}

// IsConfigured reports whether dispatching is enabled and a write key is set.
func (c Config) IsConfigured() bool {
	return !c.Disabled && strings.TrimSpace(c.WriteKey) != ""
}

// BuildAuthHeader formats the Dittofeed Authorization header value.
// Existing "Basic " or "Bearer " prefixes are preserved; raw keys get "Basic ".
func BuildAuthHeader(writeKey string) string {
	t := strings.TrimSpace(writeKey)
	if t == "" {
		return ""
	}
	if strings.HasPrefix(t, "Basic ") || strings.HasPrefix(t, "Bearer ") {
		return t
	}
	return "Basic " + t
}

// FormatTimestamp formats a non-zero time as RFC3339Nano UTC, or empty string if zero.
func FormatTimestamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// ParseISO8601 parses an RFC3339 / RFC3339Nano string and returns its canonical
// RFC3339Nano UTC representation, or "" if invalid.
func ParseISO8601(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC().Format(time.RFC3339Nano)
		}
	}
	return ""
}

// Client is a thread-safe Dittofeed HTTP client.
type Client struct {
	cfg        Config
	httpClient *http.Client
	now        func() time.Time
}

const maxRetryDelay = 30 * time.Second

func noRedirectPolicy(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

func cloneConfig(cfg Config) Config {
	cfg.DefaultTraits = cloneMap(cfg.DefaultTraits)
	cfg.DefaultProperties = cloneMap(cfg.DefaultProperties)
	return cfg
}

// NewClient constructs a Client from cfg.
func NewClient(cfg Config) *Client {
	cfg = cloneConfig(cfg)
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	cfg.Timeout = timeout
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = DefaultRetryBaseDelay
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	var hc *http.Client
	if cfg.HTTPClient == nil {
		hc = &http.Client{
			Timeout:       timeout,
			CheckRedirect: noRedirectPolicy,
		}
	} else {
		cp := *cfg.HTTPClient
		if cp.CheckRedirect == nil {
			cp.CheckRedirect = noRedirectPolicy
		}
		hc = &cp
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Client{
		cfg:        cfg,
		httpClient: hc,
		now:        nowFn,
	}
}

// Config returns a copy of the client's configuration.
func (c *Client) Config() Config {
	if c == nil {
		return Config{}
	}
	return cloneConfig(c.cfg)
}

// IsConfigured reports whether the client has a write key and is enabled.
func (c *Client) IsConfigured() bool {
	return c != nil && c.cfg.IsConfigured()
}

// APIURL returns the resolved base API URL.
func (c *Client) APIURL() string {
	if c == nil {
		return DefaultAPIURL
	}
	return c.cfg.ResolveAPIURL()
}

// NewIdentifyMessage converts an IdentifyRequest into a validated Message.
func NewIdentifyMessage(req IdentifyRequest) (Message, error) {
	userID := strings.TrimSpace(req.UserID)
	anonID := strings.TrimSpace(req.AnonymousID)
	if userID == "" && anonID == "" {
		return Message{}, fmt.Errorf("%w: identify requires userId or anonymousId", ErrInvalidMessage)
	}
	msgID := strings.TrimSpace(req.MessageID)
	if msgID == "" {
		msgID = MessageIDFor(req.Seed)
	}
	return Message{
		Type:        MessageTypeIdentify,
		MessageID:   msgID,
		Timestamp:   FormatTimestamp(req.Timestamp),
		UserID:      userID,
		AnonymousID: anonID,
		Traits:      cloneMap(req.Traits),
		Context:     cloneMap(req.Context),
	}, nil
}

// NewTrackMessage converts a TrackRequest into a validated Message.
func NewTrackMessage(req TrackRequest) (Message, error) {
	userID := strings.TrimSpace(req.UserID)
	anonID := strings.TrimSpace(req.AnonymousID)
	if userID == "" && anonID == "" {
		return Message{}, fmt.Errorf("%w: track requires userId or anonymousId", ErrInvalidMessage)
	}
	event := strings.TrimSpace(req.Event)
	if event == "" {
		return Message{}, fmt.Errorf("%w: track requires event name", ErrInvalidMessage)
	}
	msgID := strings.TrimSpace(req.MessageID)
	if msgID == "" {
		msgID = MessageIDFor(req.Seed)
	}
	return Message{
		Type:        MessageTypeTrack,
		MessageID:   msgID,
		Timestamp:   FormatTimestamp(req.Timestamp),
		UserID:      userID,
		AnonymousID: anonID,
		Event:       event,
		Properties:  cloneMap(req.Properties),
		Context:     cloneMap(req.Context),
	}, nil
}

// BuildLifecycleBatch constructs a deterministic identify + track message slice
// from ev. When ev.Email or ev.Traits is present, an "identify" message is
// emitted first with messageId DeterministicUUID(seed + ":identify"), followed
// by the "track" message with DeterministicUUID(seed + ":track").
func BuildLifecycleBatch(ev LifecycleEvent) ([]Message, error) {
	userID := strings.TrimSpace(ev.UserID)
	event := strings.TrimSpace(ev.Event)
	if userID == "" {
		return nil, fmt.Errorf("%w: lifecycle event requires userId", ErrInvalidMessage)
	}
	if event == "" {
		return nil, fmt.Errorf("%w: lifecycle event requires event name", ErrInvalidMessage)
	}
	seed := strings.TrimSpace(ev.Seed)
	ts := FormatTimestamp(ev.Timestamp)

	var msgs []Message
	email := strings.ToLower(strings.TrimSpace(ev.Email))
	if email != "" || len(ev.Traits) > 0 {
		traits := cloneMap(ev.Traits)
		if traits == nil {
			traits = make(map[string]any, 1)
		}
		if email != "" {
			if _, exists := traits["email"]; !exists {
				traits["email"] = email
			}
		}
		idSeed := ""
		if seed != "" {
			idSeed = seed + ":identify"
		}
		msgs = append(msgs, Message{
			Type:      MessageTypeIdentify,
			MessageID: MessageIDFor(idSeed),
			Timestamp: ts,
			UserID:    userID,
			Traits:    traits,
		})
	}

	trackSeed := ""
	if seed != "" {
		trackSeed = seed + ":track"
	}
	msgs = append(msgs, Message{
		Type:       MessageTypeTrack,
		MessageID:  MessageIDFor(trackSeed),
		Timestamp:  ts,
		UserID:     userID,
		Event:      event,
		Properties: cloneMap(ev.Properties),
	})
	return msgs, nil
}

// Identify sends a single identify message to /api/public/apps/identify.
func (c *Client) Identify(ctx context.Context, req IdentifyRequest) error {
	if c == nil || !c.cfg.IsConfigured() {
		return ErrDisabled
	}
	msg, err := NewIdentifyMessage(req)
	if err != nil {
		return err
	}
	msg.Traits = mergeMaps(c.cfg.DefaultTraits, msg.Traits)
	return c.postJSON(ctx, "/api/public/apps/identify", msg)
}

// Track sends a single track message to /api/public/apps/track.
func (c *Client) Track(ctx context.Context, req TrackRequest) error {
	if c == nil || !c.cfg.IsConfigured() {
		return ErrDisabled
	}
	msg, err := NewTrackMessage(req)
	if err != nil {
		return err
	}
	msg.Properties = mergeMaps(c.cfg.DefaultProperties, msg.Properties)
	return c.postJSON(ctx, "/api/public/apps/track", msg)
}

// IdentifyAndTrack sends an identify and track message together in a single
// /api/public/apps/batch call.
func (c *Client) IdentifyAndTrack(ctx context.Context, id IdentifyRequest, tr TrackRequest) error {
	if c == nil || !c.cfg.IsConfigured() {
		return ErrDisabled
	}
	if seed := strings.TrimSpace(id.Seed); seed != "" &&
		seed == strings.TrimSpace(tr.Seed) &&
		strings.TrimSpace(id.MessageID) == "" &&
		strings.TrimSpace(tr.MessageID) == "" {
		id.Seed = seed + ":identify"
		tr.Seed = seed + ":track"
	}
	idMsg, err := NewIdentifyMessage(id)
	if err != nil {
		return err
	}
	trMsg, err := NewTrackMessage(tr)
	if err != nil {
		return err
	}
	return c.Batch(ctx, []Message{idMsg, trMsg})
}

// Batch sends one or more messages to /api/public/apps/batch.
// Missing MessageIDs are populated automatically with RandomUUID().
func (c *Client) Batch(ctx context.Context, messages []Message) error {
	if c == nil || !c.cfg.IsConfigured() {
		return ErrDisabled
	}
	if len(messages) == 0 {
		return ErrEmptyBatch
	}
	normalized := make([]Message, len(messages))
	for i, m := range messages {
		if err := normalizeMessage(&m, c.cfg.DefaultTraits, c.cfg.DefaultProperties); err != nil {
			return fmt.Errorf("dittofeed: batch[%d]: %w", i, err)
		}
		normalized[i] = m
	}
	return c.postJSON(ctx, "/api/public/apps/batch", BatchRequest{Batch: normalized})
}

// DispatchBatch is a best-effort wrapper around Batch returning a status token
// ("sent", "disabled", "skipped", "failed") suitable for webhook pipelines.
func (c *Client) DispatchBatch(ctx context.Context, messages []Message) DispatchStatus {
	if len(messages) == 0 {
		return StatusSkipped
	}
	if c == nil || !c.cfg.IsConfigured() {
		return StatusDisabled
	}
	if err := c.cfg.Validate(); err != nil {
		return StatusFailed
	}
	if err := c.Batch(ctx, messages); err != nil {
		return StatusFailed
	}
	return StatusSent
}

// DispatchLifecycle builds and sends a deterministic identify + track lifecycle
// batch via /api/public/apps/batch.
func (c *Client) DispatchLifecycle(ctx context.Context, ev LifecycleEvent) error {
	if c == nil || !c.cfg.IsConfigured() {
		return ErrDisabled
	}
	msgs, err := BuildLifecycleBatch(ev)
	if err != nil {
		return err
	}
	return c.Batch(ctx, msgs)
}

func normalizeMessage(m *Message, defaultTraits, defaultProps map[string]any) error {
	m.Type = strings.ToLower(strings.TrimSpace(m.Type))
	m.UserID = strings.TrimSpace(m.UserID)
	m.AnonymousID = strings.TrimSpace(m.AnonymousID)
	m.Event = strings.TrimSpace(m.Event)
	m.MessageID = strings.TrimSpace(m.MessageID)

	if m.Type == "" {
		return fmt.Errorf("%w: type is required", ErrInvalidMessage)
	}
	if m.UserID == "" && m.AnonymousID == "" {
		return fmt.Errorf("%w: userId or anonymousId is required", ErrInvalidMessage)
	}
	if m.Type == MessageTypeTrack && m.Event == "" {
		return fmt.Errorf("%w: track message requires event", ErrInvalidMessage)
	}
	if m.MessageID == "" {
		m.MessageID = RandomUUID()
	}
	if m.Type == MessageTypeIdentify {
		m.Traits = mergeMaps(defaultTraits, m.Traits)
	}
	if m.Type == MessageTypeTrack {
		m.Properties = mergeMaps(defaultProps, m.Properties)
	}
	return nil
}

func (c *Client) postJSON(ctx context.Context, path string, payload any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.cfg.Validate(); err != nil {
		return err
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("dittofeed: marshal payload: %w", err)
	}

	endpoint := c.cfg.ResolveAPIURL() + path
	authHeader := BuildAuthHeader(c.cfg.WriteKey)
	rawWriteKey := strings.TrimSpace(c.cfg.WriteKey)

	attempts := c.cfg.MaxRetries + 1
	var lastErr error

	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err, retryDelay := c.doOnce(ctx, endpoint, authHeader, rawWriteKey, bodyBytes)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		lastErr = err
		if attempt == attempts-1 || !isRetryableError(err) {
			return lastErr
		}
		delay := retryDelay
		if delay > maxRetryDelay {
			return lastErr
		}
		if delay <= 0 {
			delay = retryBackoff(c.cfg.RetryBaseDelay, attempt)
		}
		if err := sleepWithContext(ctx, delay); err != nil {
			return err
		}
	}
	return lastErr
}

func (c *Client) doOnce(ctx context.Context, endpoint, authHeader, rawWriteKey string, body []byte) (error, time.Duration) {
	reqCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dittofeed: build request: %w", err), 0
	}
	req.Header.Set("Authorization", authHeader)
	req.Header.Set("PublicWriteKey", rawWriteKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err(), 0
		}
		return fmt.Errorf("dittofeed: request failed: %w", err), 0
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil, 0
	}

	retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), c.now())
	return &APIError{
		StatusCode: resp.StatusCode,
		Endpoint:   endpoint,
		Body:       string(respBody),
		RetryAfter: retryAfter,
	}, retryAfter
}

func isRetryableError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.IsRetryable()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return dnsErr.Timeout() || dnsErr.Temporary()
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout()
	}
	return false
}

func retryBackoff(base time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = DefaultRetryBaseDelay
	}
	if base >= maxRetryDelay {
		return maxRetryDelay
	}
	d := base
	for i := 0; i < attempt; i++ {
		if d > maxRetryDelay/2 {
			return maxRetryDelay
		}
		d *= 2
	}
	return d
}

func parseRetryAfter(val string, now time.Time) time.Duration {
	v := strings.TrimSpace(val)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		const maxSecs = math.MaxInt64 / int64(time.Second)
		if secs >= maxSecs {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(secs) * time.Second
	} else if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(v, "-") {
		return time.Duration(math.MaxInt64)
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func cloneMap(src map[string]any) map[string]any {
	if len(src) == 0 {
		return nil
	}
	return maps.Clone(src)
}

func mergeMaps(defaults, overrides map[string]any) map[string]any {
	if len(defaults) == 0 {
		return cloneMap(overrides)
	}
	out := make(map[string]any, len(defaults)+len(overrides))
	maps.Copy(out, defaults)
	maps.Copy(out, overrides)
	return out
}
