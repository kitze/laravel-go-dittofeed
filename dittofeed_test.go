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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestIdentifyAndTrackSharedSeed(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var batches [][]map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Batch []map[string]any `json:"batch"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		batches = append(batches, body.Batch)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:     srv.URL,
		WriteKey:   "df_key",
		HTTPClient: srv.Client(),
	})

	for range 2 {
		if err := client.IdentifyAndTrack(context.Background(),
			dittofeed.IdentifyRequest{UserID: "u1", Seed: "order-42"},
			dittofeed.TrackRequest{UserID: "u1", Event: "PAID", Seed: "order-42"},
		); err != nil {
			t.Fatalf("IdentifyAndTrack failed: %v", err)
		}
	}

	if err := client.IdentifyAndTrack(context.Background(),
		dittofeed.IdentifyRequest{UserID: "u1", Seed: "order-42", MessageID: "explicit-id"},
		dittofeed.TrackRequest{UserID: "u1", Event: "PAID", Seed: "order-42", MessageID: "explicit-tr"},
	); err != nil {
		t.Fatalf("IdentifyAndTrack explicit failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 3 {
		t.Fatalf("expected 3 batches, got %d", len(batches))
	}
	id1, tr1 := batches[0][0]["messageId"], batches[0][1]["messageId"]
	id2, tr2 := batches[1][0]["messageId"], batches[1][1]["messageId"]
	if id1 == tr1 {
		t.Fatalf("shared seed produced duplicate messageIds: %v", id1)
	}
	if id1 != id2 || tr1 != tr2 {
		t.Fatalf("shared seed IDs not deterministic: (%v,%v) vs (%v,%v)", id1, tr1, id2, tr2)
	}
	if batches[2][0]["messageId"] != "explicit-id" || batches[2][1]["messageId"] != "explicit-tr" {
		t.Fatalf("explicit IDs were overwritten: %v", batches[2])
	}
}

func TestPerAttemptTimeoutRetriesAndParentDeadlineStops(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if attempts.Add(1) == 1 {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       http.NoBody,
				Header:     make(http.Header),
			}, nil
		}),
	}

	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:         "https://dittofeed.example.com",
		WriteKey:       "df_key",
		Timeout:        25 * time.Millisecond,
		MaxRetries:     2,
		RetryBaseDelay: 5 * time.Millisecond,
		HTTPClient:     hc,
	})

	if err := client.Track(context.Background(), dittofeed.TrackRequest{UserID: "u1", Event: "PING"}); err != nil {
		t.Fatalf("expected retry after per-attempt timeout to succeed, got %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts.Load())
	}

	// Expired parent context must not retry.
	var expiredAttempts atomic.Int32
	hc2 := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			expiredAttempts.Add(1)
			<-r.Context().Done()
			return nil, r.Context().Err()
		}),
	}
	client2 := dittofeed.NewClient(dittofeed.Config{
		APIURL:         "https://dittofeed.example.com",
		WriteKey:       "df_key",
		Timeout:        200 * time.Millisecond,
		MaxRetries:     3,
		RetryBaseDelay: 5 * time.Millisecond,
		HTTPClient:     hc2,
	})
	parentCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := client2.Track(parentCtx, dittofeed.TrackRequest{UserID: "u1", Event: "PING"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if expiredAttempts.Load() != 1 {
		t.Fatalf("expired parent context should stop after 1 attempt, got %d", expiredAttempts.Load())
	}
}

func TestClientConfigIsolation(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var gotTraits []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		if tr, ok := body["traits"].(map[string]any); ok {
			gotTraits = append(gotTraits, tr)
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	origTraits := map[string]any{"env": "prod"}
	origProps := map[string]any{"tier": "pro"}
	cfg := dittofeed.Config{
		APIURL:            srv.URL,
		WriteKey:          "df_key",
		HTTPClient:        srv.Client(),
		DefaultTraits:     origTraits,
		DefaultProperties: origProps,
	}
	client := dittofeed.NewClient(cfg)

	// Mutate original maps and returned Config() maps concurrently with dispatches.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 20 {
			origTraits["env"] = "mutated"
			origTraits["injected"] = i
			origProps["tier"] = "hacked"
			ret := client.Config()
			ret.DefaultTraits["env"] = "returned-mutated"
			ret.DefaultProperties["tier"] = "returned-mutated"
		}
	}()
	go func() {
		defer wg.Done()
		for range 10 {
			if err := client.Identify(context.Background(), dittofeed.IdentifyRequest{UserID: "u1"}); err != nil {
				t.Errorf("Identify failed: %v", err)
			}
		}
	}()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	for _, tr := range gotTraits {
		if tr["env"] != "prod" {
			t.Fatalf("client default traits were mutated: %v", tr)
		}
		if _, leaked := tr["injected"]; leaked {
			t.Fatalf("injected trait leaked into client: %v", tr)
		}
	}
}

func TestRedirectDoesNotReportDelivery(t *testing.T) {
	t.Parallel()

	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirected" {
				w.WriteHeader(http.StatusOK)
				return
			}
			http.Redirect(w, r, "/redirected", code)
		}))
		client := dittofeed.NewClient(dittofeed.Config{
			APIURL:     srv.URL,
			WriteKey:   "df_key",
			HTTPClient: srv.Client(),
		})
		err := client.Track(context.Background(), dittofeed.TrackRequest{UserID: "u1", Event: "E"})
		var apiErr *dittofeed.APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != code {
			srv.Close()
			t.Fatalf("status %d: expected APIError with %d, got %v", code, code, err)
		}
		if st := client.DispatchBatch(context.Background(), []dittofeed.Message{{Type: "track", UserID: "u1", Event: "E"}}); st != dittofeed.StatusFailed {
			srv.Close()
			t.Fatalf("status %d: expected StatusFailed, got %q", code, st)
		}
		srv.Close()
	}
}

func TestConfigValidateURLs(t *testing.T) {
	t.Parallel()

	invalid := []string{
		"not-a-url",
		"ftp://example.com",
		"https://:8080",
		"https://example.com?region=eu",
		"https://example.com?",
		"https://example.com#frag",
		"https://example.com#",
	}
	for _, u := range invalid {
		if err := (dittofeed.Config{APIURL: u}).Validate(); !errors.Is(err, dittofeed.ErrInvalidConfig) {
			t.Errorf("Validate(%q) = %v, want ErrInvalidConfig", u, err)
		}
	}
	valid := []string{
		"https://dittofeed.example.com",
		"http://localhost:3000",
		"https://dittofeed.example.com/prefix",
	}
	for _, u := range valid {
		if err := (dittofeed.Config{APIURL: u}).Validate(); err != nil {
			t.Errorf("Validate(%q) unexpected error: %v", u, err)
		}
	}
}

func TestExcessiveRetryAfterDoesNotBlockOrOverflow(t *testing.T) {
	t.Parallel()

	for _, headerVal := range []string{"99999999999999999999", "86400", "Mon, 01 Jan 2099 00:00:00 GMT"} {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set("Retry-After", headerVal)
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		client := dittofeed.NewClient(dittofeed.Config{
			APIURL:         srv.URL,
			WriteKey:       "df_key",
			MaxRetries:     3,
			RetryBaseDelay: time.Millisecond,
			HTTPClient:     srv.Client(),
		})
		start := time.Now()
		err := client.Track(context.Background(), dittofeed.TrackRequest{UserID: "u1", Event: "E"})
		elapsed := time.Since(start)
		srv.Close()

		var apiErr *dittofeed.APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("Retry-After %q: expected 429 APIError, got %v", headerVal, err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("Retry-After %q: expected 1 attempt, got %d", headerVal, attempts.Load())
		}
		if elapsed > time.Second {
			t.Fatalf("Retry-After %q: took too long (%v)", headerVal, elapsed)
		}
	}
}

func TestPermanentTransportErrorNotRetried(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	permErr := errors.New("unsupported protocol or permanent failure")
	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:         "https://dittofeed.example.com",
		WriteKey:       "df_key",
		MaxRetries:     3,
		RetryBaseDelay: time.Millisecond,
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				attempts.Add(1)
				return nil, permErr
			}),
		},
	})
	err := client.Track(context.Background(), dittofeed.TrackRequest{UserID: "u1", Event: "E"})
	if !errors.Is(err, permErr) {
		t.Fatalf("expected permanent error, got %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("permanent transport error should not be retried, got %d attempts", attempts.Load())
	}
}

func TestDispatchBatchInvalidConfigAndPackageConfigSync(t *testing.T) {
	t.Parallel()

	badClient := dittofeed.NewClient(dittofeed.Config{
		APIURL:   "https://example.com?bad=query",
		WriteKey: "df_key",
	})
	if st := badClient.DispatchBatch(context.Background(), []dittofeed.Message{{Type: "track", UserID: "u", Event: "E"}}); st != dittofeed.StatusFailed {
		t.Fatalf("malformed config on enabled client should return StatusFailed, got %q", st)
	}

	env := config.NewEnv(map[string]string{
		"APP_ENV":               "testing",
		"APP_KEY":               "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"SESSION_DRIVER":        "memory",
		"CACHE_STORE":           "memory",
		"DITTOFEED_API_URL":     "https://dittofeed.example.com",
		"DITTOFEED_WRITE_KEY":   "df_env_key",
		"DITTOFEED_MAX_RETRIES": "-5",
		"DITTOFEED_TIMEOUT_MS":  "0",
	})
	pkg := dittofeed.New()
	app, err := laravel.New(laravel.Options{
		Env:      env,
		Config:   config.FromEnv(env),
		Packages: []laravel.Package{pkg},
	})
	if err != nil {
		t.Fatalf("laravel.New failed: %v", err)
	}
	defer app.Close()

	pCfg := pkg.Config()
	cCfg := pkg.Client().Config()
	if pCfg.Timeout != cCfg.Timeout || pCfg.RetryBaseDelay != cCfg.RetryBaseDelay || pCfg.MaxRetries != cCfg.MaxRetries {
		t.Fatalf("Package.Config() %+v != Client.Config() %+v", pCfg, cCfg)
	}
	if pCfg.Timeout != dittofeed.DefaultTimeout || pCfg.RetryBaseDelay != dittofeed.DefaultRetryBaseDelay || pCfg.MaxRetries != 0 {
		t.Fatalf("expected normalized defaults, got %+v", pCfg)
	}
}
