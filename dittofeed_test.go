package dittofeed_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dittofeed "github.com/kitze/laravel-go-dittofeed"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

var uuidV5Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
var uuidV4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestDeterministicAndRandomUUID(t *testing.T) {
	t.Parallel()

	id1 := dittofeed.DeterministicUUID("app:polar:order.paid:ord_123:2026-12-07T00:00:00Z:track")
	id2 := dittofeed.DeterministicUUID("app:polar:order.paid:ord_123:2026-12-07T00:00:00Z:track")
	id3 := dittofeed.DeterministicUUID("app:polar:order.paid:ord_123:2026-12-07T00:00:00Z:identify")

	if id1 != id2 {
		t.Fatalf("expected identical deterministic UUIDs, got %q vs %q", id1, id2)
	}
	if id1 == id3 {
		t.Fatalf("different seeds must yield distinct UUIDs: %q", id1)
	}
	if !uuidV5Re.MatchString(id1) {
		t.Fatalf("DeterministicUUID %q does not match RFC4122 v5 format", id1)
	}

	r1 := dittofeed.RandomUUID()
	r2 := dittofeed.RandomUUID()
	if !uuidV4Re.MatchString(r1) || !uuidV4Re.MatchString(r2) {
		t.Fatalf("RandomUUID invalid format: %q / %q", r1, r2)
	}
	if r1 == r2 {
		t.Fatalf("RandomUUID returned duplicate values: %q", r1)
	}

	if got := dittofeed.MessageIDFor("my-seed"); got != dittofeed.DeterministicUUID("my-seed") {
		t.Fatalf("MessageIDFor(seed) mismatch: %q", got)
	}
	if got := dittofeed.MessageIDFor("   "); !uuidV4Re.MatchString(got) {
		t.Fatalf("MessageIDFor(blank) expected v4 UUID, got %q", got)
	}
}

func TestBuildAuthHeaderAndResolveAPIURL(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"  ", ""},
		{"df_key_123", "Basic df_key_123"},
		{"Basic already_prefixed", "Basic already_prefixed"},
		{"Bearer jwt_token", "Bearer jwt_token"},
	}
	for _, tc := range cases {
		if got := dittofeed.BuildAuthHeader(tc.in); got != tc.want {
			t.Errorf("BuildAuthHeader(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	if got := (dittofeed.Config{}).ResolveAPIURL(); got != dittofeed.DefaultAPIURL {
		t.Fatalf("default API URL = %q, want %q", got, dittofeed.DefaultAPIURL)
	}
	if got := (dittofeed.Config{Host: "https://df.example.com/"}).ResolveAPIURL(); got != "https://df.example.com" {
		t.Fatalf("host fallback = %q", got)
	}
	if got := (dittofeed.Config{APIURL: "https://primary.example.com/", Host: "https://fallback.example.com"}).ResolveAPIURL(); got != "https://primary.example.com" {
		t.Fatalf("APIURL should win over Host, got %q", got)
	}
	if err := (dittofeed.Config{APIURL: "not-a-url"}).Validate(); !errors.Is(err, dittofeed.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for bad URL, got %v", err)
	}
}

func TestIdentifyTrackAndBatchEndpoints(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var paths []string
	var authHeaders []string
	var writeKeyHeaders []string
	var payloads []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		paths = append(paths, r.URL.Path)
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		writeKeyHeaders = append(writeKeyHeaders, r.Header.Get("PublicWriteKey"))
		payloads = append(payloads, body)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:            srv.URL,
		WriteKey:          "df_live_key",
		HTTPClient:        srv.Client(),
		DefaultTraits:     map[string]any{"product": "demo"},
		DefaultProperties: map[string]any{"env": "prod"},
	})

	ts := time.Date(2026, 12, 7, 9, 30, 0, 0, time.UTC)

	if err := client.Identify(context.Background(), dittofeed.IdentifyRequest{
		UserID:    "usr_1",
		Seed:      "seed-id-1",
		Timestamp: ts,
		Traits:    map[string]any{"email": "alice@example.com"},
	}); err != nil {
		t.Fatalf("Identify failed: %v", err)
	}

	if err := client.Track(context.Background(), dittofeed.TrackRequest{
		UserID:     "usr_1",
		Event:      "SUBSCRIPTION_ACTIVE",
		Seed:       "seed-tr-1",
		Timestamp:  ts,
		Properties: map[string]any{"plan": "pro"},
	}); err != nil {
		t.Fatalf("Track failed: %v", err)
	}

	if err := client.DispatchLifecycle(context.Background(), dittofeed.LifecycleEvent{
		Seed:       "polar:order.paid:ord_99",
		UserID:     "usr_1",
		Email:      "Alice@Example.com",
		Traits:     map[string]any{"firstName": "Alice"},
		Event:      "ORDER_PAID",
		Properties: map[string]any{"amount": 4900, "currency": "USD"},
		Timestamp:  ts,
	}); err != nil {
		t.Fatalf("DispatchLifecycle failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 3 {
		t.Fatalf("expected 3 HTTP calls, got %d", len(paths))
	}
	if paths[0] != "/api/public/apps/identify" || paths[1] != "/api/public/apps/track" || paths[2] != "/api/public/apps/batch" {
		t.Fatalf("unexpected paths: %v", paths)
	}
	for i := range paths {
		if authHeaders[i] != "Basic df_live_key" || writeKeyHeaders[i] != "df_live_key" {
			t.Fatalf("call %d bad auth headers: auth=%q key=%q", i, authHeaders[i], writeKeyHeaders[i])
		}
	}

	// Verify default traits merged on identify
	idTraits := payloads[0]["traits"].(map[string]any)
	if idTraits["product"] != "demo" || idTraits["email"] != "alice@example.com" {
		t.Fatalf("unexpected identify traits: %v", idTraits)
	}
	if payloads[0]["messageId"] != dittofeed.DeterministicUUID("seed-id-1") {
		t.Fatalf("unexpected identify messageId: %v", payloads[0]["messageId"])
	}

	// Verify default properties merged on track
	trProps := payloads[1]["properties"].(map[string]any)
	if trProps["env"] != "prod" || trProps["plan"] != "pro" {
		t.Fatalf("unexpected track properties: %v", trProps)
	}

	// Verify lifecycle batch contains deterministic identify + track with lowercased email
	batch := payloads[2]["batch"].([]any)
	if len(batch) != 2 {
		t.Fatalf("expected 2 batch items, got %d", len(batch))
	}
	b0 := batch[0].(map[string]any)
	b1 := batch[1].(map[string]any)
	if b0["type"] != "identify" || b0["messageId"] != dittofeed.DeterministicUUID("polar:order.paid:ord_99:identify") {
		t.Fatalf("unexpected batch[0]: %v", b0)
	}
	if b0["traits"].(map[string]any)["email"] != "alice@example.com" {
		t.Fatalf("expected lowercased email trait, got %v", b0["traits"])
	}
	if b1["type"] != "track" || b1["event"] != "ORDER_PAID" || b1["messageId"] != dittofeed.DeterministicUUID("polar:order.paid:ord_99:track") {
		t.Fatalf("unexpected batch[1]: %v", b1)
	}
}

func TestRetriesBackoffAndNonRetryableErrors(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limited"}`))
			return
		}
		if n == 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("upstream busy"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:         srv.URL,
		WriteKey:       "df_key",
		MaxRetries:     3,
		RetryBaseDelay: 5 * time.Millisecond,
		HTTPClient:     srv.Client(),
	})

	err := client.Track(context.Background(), dittofeed.TrackRequest{
		UserID: "usr_retry",
		Event:  "TRIAL_STARTED",
	})
	if err != nil {
		t.Fatalf("expected retry to succeed on 3rd attempt, got %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	// Non-retryable 400 must fail immediately without retrying.
	var badAttempts atomic.Int32
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badAttempts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad schema"))
	}))
	defer badSrv.Close()

	badClient := dittofeed.NewClient(dittofeed.Config{
		APIURL:         badSrv.URL,
		WriteKey:       "df_key",
		MaxRetries:     3,
		RetryBaseDelay: 5 * time.Millisecond,
		HTTPClient:     badSrv.Client(),
	})
	err = badClient.Track(context.Background(), dittofeed.TrackRequest{UserID: "u", Event: "E"})
	var apiErr *dittofeed.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest || apiErr.IsRetryable() {
		t.Fatalf("expected non-retryable 400 APIError, got %v", err)
	}
	if badAttempts.Load() != 1 {
		t.Fatalf("400 should not be retried, got %d attempts", badAttempts.Load())
	}
}

func TestContextCancellationDuringRetry(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:         srv.URL,
		WriteKey:       "df_key",
		MaxRetries:     5,
		RetryBaseDelay: 2 * time.Second,
		HTTPClient:     srv.Client(),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	err := client.Track(ctx, dittofeed.TrackRequest{UserID: "u1", Event: "PING"})
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context deadline error, got %v", err)
	}
}

func TestDisabledAndValidationErrors(t *testing.T) {
	t.Parallel()

	disabled := dittofeed.NewClient(dittofeed.Config{})
	if disabled.IsConfigured() {
		t.Fatal("empty config should not be configured")
	}
	if err := disabled.Track(context.Background(), dittofeed.TrackRequest{UserID: "u", Event: "e"}); !errors.Is(err, dittofeed.ErrDisabled) {
		t.Fatalf("expected ErrDisabled, got %v", err)
	}
	if st := disabled.DispatchBatch(context.Background(), []dittofeed.Message{{Type: "track", UserID: "u", Event: "e"}}); st != dittofeed.StatusDisabled {
		t.Fatalf("expected StatusDisabled, got %q", st)
	}
	if st := disabled.DispatchBatch(context.Background(), nil); st != dittofeed.StatusSkipped {
		t.Fatalf("expected StatusSkipped on empty batch, got %q", st)
	}

	active := dittofeed.NewClient(dittofeed.Config{WriteKey: "df_k", APIURL: "https://example.com"})
	if err := active.Batch(context.Background(), nil); !errors.Is(err, dittofeed.ErrEmptyBatch) {
		t.Fatalf("expected ErrEmptyBatch, got %v", err)
	}
	if err := active.Identify(context.Background(), dittofeed.IdentifyRequest{}); !errors.Is(err, dittofeed.ErrInvalidMessage) {
		t.Fatalf("expected ErrInvalidMessage on missing userId, got %v", err)
	}
	if err := active.Track(context.Background(), dittofeed.TrackRequest{UserID: "u"}); !errors.Is(err, dittofeed.ErrInvalidMessage) {
		t.Fatalf("expected ErrInvalidMessage on missing event, got %v", err)
	}
}

func TestConcurrentBatchDispatch(t *testing.T) {
	t.Parallel()

	var count atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:     srv.URL,
		WriteKey:   "df_concurrent",
		HTTPClient: srv.Client(),
	})

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			st := client.DispatchBatch(context.Background(), []dittofeed.Message{
				{Type: dittofeed.MessageTypeTrack, UserID: "u", Event: "CONCURRENT", Properties: map[string]any{"i": idx}},
			})
			if st != dittofeed.StatusSent {
				t.Errorf("worker %d status = %q, want sent", idx, st)
			}
		}(i)
	}
	wg.Wait()
	if count.Load() != workers {
		t.Fatalf("expected %d requests, got %d", workers, count.Load())
	}
}

func TestLaravelPackageIntegration(t *testing.T) {
	t.Parallel()

	var received atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/public/apps/batch" && r.Header.Get("Authorization") == "Basic df_env_key" {
			received.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	env := config.NewEnv(map[string]string{
		"APP_ENV":             "testing",
		"APP_KEY":             "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"SESSION_DRIVER":      "memory",
		"CACHE_STORE":         "memory",
		"DITTOFEED_API_URL":   srv.URL,
		"DITTOFEED_WRITE_KEY": "df_env_key",
	})

	app, err := laravel.New(laravel.Options{
		Env:    env,
		Config: config.FromEnv(env),
		Packages: []laravel.Package{
			dittofeed.New(func(cfg *dittofeed.Config) {
				cfg.HTTPClient = srv.Client()
			}),
		},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, _ *config.Config) {
				route.Post("/notify", func(r *web.Request) *web.Response {
					pkg := dittofeed.From(r)
					cli := dittofeed.ClientFrom(r)
					if pkg == nil || cli == nil || pkg.Client() != cli {
						return web.Abort(http.StatusInternalServerError)
					}
					if err := cli.IdentifyAndTrack(r,
						dittofeed.IdentifyRequest{UserID: "u_lar", Traits: map[string]any{"email": "lar@example.com"}},
						dittofeed.TrackRequest{UserID: "u_lar", Event: "SIGNED_UP"},
					); err != nil {
						return web.Fail(err)
					}
					return web.JSON(map[string]any{"ok": true})
				})
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New failed: %v", err)
	}
	defer app.Close()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://localhost/notify", nil)
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if received.Load() != 1 {
		t.Fatalf("expected 1 batch call, got %d", received.Load())
	}
}
