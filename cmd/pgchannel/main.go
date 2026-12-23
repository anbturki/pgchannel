// Command pgchannel serves channels, broadcast, presence and Postgres changes over WebSocket.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anbturki/pgchannel/internal/auth"
	"github.com/anbturki/pgchannel/internal/config"
	"github.com/anbturki/pgchannel/internal/setup"
)

const usage = `usage: pgchannel <command>

  serve        run the server
  setup        install the schema, logins and publication in the database
  keys         print new keys and passwords, as an .env file
  healthcheck  exit 0 while the server beside it answers
`

const (
	setupTimeout       = time.Minute
	healthcheckTimeout = 3 * time.Second
	exitUsage          = 2
)

var errUsage = errors.New("unknown command")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:])
	if errors.Is(err, errUsage) {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(exitUsage)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgchannel:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errUsage
	}
	switch args[0] {
	case "serve":
		loaded, err := config.Load(os.Getenv)
		if err != nil {
			return err
		}
		return serve(ctx, loaded, slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	case "setup":
		return runSetup(ctx)
	case "keys":
		printKeys()
		return nil
	case "healthcheck":
		return healthcheck(ctx)
	}
	return errUsage
}

// printKeys writes what the server and the example compose file need, all random.
func printKeys() {
	fmt.Println(config.Prefix + "PUBLISHABLE_KEYS=" + auth.GenerateKey(auth.KeyPublishable))
	fmt.Println(config.Prefix + "SECRET_KEYS=" + auth.GenerateKey(auth.KeySecret))
	for _, name := range []string{
		config.Prefix + "JWT_SECRET", config.Prefix + "LOGIN_PASSWORD", config.Prefix + "FEED_PASSWORD", "POSTGRES_PASSWORD",
	} {
		fmt.Println(name + "=" + auth.GenerateSecret())
	}
}

func runSetup(ctx context.Context) error {
	admin, login, feed, err := config.LoadSetup(os.Getenv)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	warnings, err := setup.Run(ctx, admin, login, feed)
	if err != nil {
		return err
	}
	for _, warning := range warnings {
		fmt.Fprintln(os.Stderr, "pgchannel: warning:", warning)
	}
	fmt.Println("pgchannel: the database is ready")
	return nil
}

func healthcheck(ctx context.Context) error {
	url, err := config.HealthURL(os.Getenv, healthPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, healthcheckTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("the server answered %d", response.StatusCode)
	}
	return nil
}
