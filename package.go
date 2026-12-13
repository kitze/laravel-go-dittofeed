package dittofeed

import (
	"context"
	"time"

	laravel "go.laravel.com"
)

// Package integrates the Dittofeed client into a Laravel for Go application.
type Package struct {
	configure []func(*Config)
	client    *Client
}

// New constructs a new Dittofeed Laravel package.
func New(configure ...func(*Config)) *Package {
	return &Package{configure: configure}
}

// Register reads Dittofeed environment variables, builds the client, and
// registers *Package and *Client into the Laravel service container.
func (p *Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	timeoutMS := env.Int("DITTOFEED_TIMEOUT_MS", int(DefaultTimeout/time.Millisecond))
	cfg := Config{
		Disabled:   env.Bool("DITTOFEED_DISABLED", false),
		APIURL:     env.String("DITTOFEED_API_URL", ""),
		Host:       env.String("DITTOFEED_HOST", ""),
		WriteKey:   env.String("DITTOFEED_WRITE_KEY", ""),
		Timeout:    time.Duration(timeoutMS) * time.Millisecond,
		MaxRetries: env.Int("DITTOFEED_MAX_RETRIES", 0),
	}
	for _, fn := range p.configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	p.client = NewClient(cfg)

	app.Services(p)
	app.Services(p.client)
	return nil
}

// Client returns the registered Dittofeed *Client.
func (p *Package) Client() *Client { return p.client }

// Config returns the active Dittofeed configuration.
func (p *Package) Config() Config {
	if p == nil || p.client == nil {
		return Config{}
	}
	return p.client.Config()
}

// From retrieves the registered *Package from ctx.
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// ClientFrom retrieves the registered *Client from ctx.
func ClientFrom(ctx context.Context) *Client {
	return laravel.ServicesOf[*Client](ctx)
}
