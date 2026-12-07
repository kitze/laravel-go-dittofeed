# laravel-go-dittofeed

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-dittofeed.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-dittofeed)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Lightweight Dittofeed HTTP client (`Identify`, `Track`, `Batch`, `IdentifyAndTrack`, `DispatchLifecycle`) with deterministic UUIDv5 message IDs, context-aware exponential backoff retries, and Laravel for Go (`go.laravel.com`) package integration.

## Installation

```bash
go get github.com/kitze/laravel-go-dittofeed
```

## Key Features

- **Zero-bloat dependencies:** Standard library HTTP client plus optional `go.laravel.com` service container integration.
- **Deterministic UUIDv5 `messageId`s:** `DeterministicUUID(seed)` ensures webhook retries and replayed lifecycle events deduplicate cleanly in Dittofeed.
- **Full ingestion API:** `Identify`, `Track`, `Batch` (`/api/public/apps/batch`), atomic `IdentifyAndTrack`, and `DispatchLifecycle`.
- **Resilient retries:** Context-aware exponential backoff on transient network failures, HTTP `408`, `429` (honoring `Retry-After`), and `5xx` responses; never retries `4xx` validation errors.
- **Laravel for Go integration:** Reads `DITTOFEED_API_URL`, `DITTOFEED_HOST`, `DITTOFEED_WRITE_KEY`, `DITTOFEED_TIMEOUT_MS`, and `DITTOFEED_MAX_RETRIES`, registering `*dittofeed.Package` and `*dittofeed.Client`.

## Quick Start

### Standalone Go

```go
package main

import (
	"context"
	"log"
	"time"

	dittofeed "github.com/kitze/laravel-go-dittofeed"
)

func main() {
	client := dittofeed.NewClient(dittofeed.Config{
		APIURL:     "https://dittofeed.example.com",
		WriteKey:   "your-public-write-key",
		MaxRetries: 2,
	})

	err := client.DispatchLifecycle(context.Background(), dittofeed.LifecycleEvent{
		Seed:       "polar:order.paid:ord_123:2026-12-07T00:00:00Z",
		UserID:     "user_42",
		Email:      "alice@example.com",
		Traits:     map[string]any{"firstName": "Alice"},
		Event:      "ORDER_PAID",
		Properties: map[string]any{"amount": 4900, "currency": "USD"},
		Timestamp:  time.Now().UTC(),
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

### Laravel for Go Integration

Register the package in your `bootstrap/app.go`:

```go
package bootstrap

import (
	dittofeed "github.com/kitze/laravel-go-dittofeed"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			dittofeed.New(),
		},
	}
}

// Retrieve inside any Laravel handler:
// client := dittofeed.ClientFrom(r)
```

## API Overview

| Symbol | Purpose |
| --- | --- |
| `NewClient(cfg Config) *Client` | Constructs a thread-safe Dittofeed client |
| `(*Client).Identify(ctx, IdentifyRequest) error` | Sends an identify call to `/api/public/apps/identify` |
| `(*Client).Track(ctx, TrackRequest) error` | Sends a track event to `/api/public/apps/track` |
| `(*Client).Batch(ctx, []Message) error` | Sends a batch to `/api/public/apps/batch` |
| `(*Client).IdentifyAndTrack(ctx, IdentifyRequest, TrackRequest) error` | Sends identify + track atomically in one batch |
| `(*Client).DispatchLifecycle(ctx, LifecycleEvent) error` | Builds deterministic `:identify` + `:track` UUIDv5 messages and sends them |
| `(*Client).DispatchBatch(ctx, []Message) DispatchStatus` | Best-effort dispatcher returning `sent`, `disabled`, `skipped`, or `failed` |
| `DeterministicUUID(seed string) string` | SHA-256 deterministic RFC 4122 v5 UUID |
| `New(...func(*Config)) *Package` | Laravel for Go `laravel.Package` registration |
| `From(ctx) *Package` / `ClientFrom(ctx) *Client` | Resolve registered instances from a Laravel request context |

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
