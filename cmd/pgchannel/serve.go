package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/anbturki/pgchannel/internal/auth"
	"github.com/anbturki/pgchannel/internal/config"
	"github.com/anbturki/pgchannel/internal/realtime"
	"github.com/anbturki/pgchannel/internal/realtimepg"
	"github.com/anbturki/pgchannel/internal/realtimerepl"
	"github.com/anbturki/pgchannel/internal/realtimews"
)

const (
	healthPath    = "/healthz"
	readyPath     = "/readyz"
	headerTimeout = 10 * time.Second
	bodyTimeout   = 30 * time.Second
)

// serve runs until ctx ends, then drains: the change slot is dropped while every socket is told
// to reconnect, then open requests finish, all within DrainTimeout.
func serve(ctx context.Context, loaded config.Config, log *slog.Logger) error {
	settings := loaded.Settings
	db := realtimepg.Open(loaded.Database, loaded.PoolSize)
	defer func() { _ = db.Close() }()

	hub := realtime.NewHub(settings.MaxConnections)
	source := realtimerepl.NewSource(realtimerepl.Settings{
		Database: loaded.Replication, StatusInterval: loaded.StatusInterval, MaxRelations: loaded.MaxRelations, Now: time.Now,
	})
	feed := realtime.NewChangeFeed(realtime.ChangeFeedDeps{Source: source, Settings: settings, Channels: hub.Channels(), Log: log})
	changes, err := realtime.NewChangeSubscriptions(realtime.ChangeSubscriptionDeps{
		Feed: feed, Access: realtimepg.ChangeCheck{DB: db}, Settings: settings, Log: log, Now: time.Now,
	})
	if err != nil {
		return err
	}
	access, err := realtime.NewCachedAccess(realtimepg.PolicyCheck{DB: db}, settings, time.Now)
	if err != nil {
		return err
	}
	rates, err := realtime.NewRates(settings, time.Now())
	if err != nil {
		return err
	}
	protocol, err := realtimews.Handler(realtimews.Config{
		Hub: hub, Keys: loaded.Keys, Access: access, UserTokens: auth.NewTokens(loaded.Tokens), Changes: changes.Feature(),
		Rates: rates, AllowedOrigins: loaded.AllowedOrigins, Settings: settings, Log: log, Now: time.Now,
	})
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr: loaded.Listen, Handler: routes(protocol, hub, feed),
		ReadHeaderTimeout: headerTimeout, ReadTimeout: bodyTimeout,
	}

	feedCtx, stopFeed := context.WithCancel(context.WithoutCancel(ctx))
	defer stopFeed()
	var reading sync.WaitGroup
	reading.Go(func() { feed.Run(feedCtx) })
	reading.Go(func() { changes.Run(feedCtx) })

	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()
	log.Info("listening", "address", loaded.Listen)
	select {
	case err := <-failed:
		stopFeed()
		reading.Wait()
		return err
	case <-ctx.Done():
	}
	log.Info("draining")
	drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loaded.DrainTimeout)
	defer cancel()
	stopFeed()
	drainErr := hub.Drain(drainCtx)
	reading.Wait()
	if err := errors.Join(drainErr, server.Shutdown(drainCtx)); err != nil {
		return errors.Join(err, server.Close())
	}
	return nil
}

// readiness is what GET /readyz answers.
type readiness struct {
	Ready    bool                     `json:"ready"`
	Draining bool                     `json:"draining"`
	Changes  realtime.ChangeFeedState `json:"changes"`
}

// readinessOf counts a feed held by another server as ready: in a rolling update the old
// server lets go only once the new one is ready.
func readinessOf(hub *realtime.Hub, feed *realtime.ChangeFeed) readiness {
	draining, changes := hub.Draining(), feed.State()
	isFeedReady := changes == realtime.FeedLive || changes == realtime.FeedHeld
	return readiness{Ready: !draining && isFeedReady, Draining: draining, Changes: changes}
}

func routes(protocol http.Handler, hub *realtime.Hub, feed *realtime.ChangeFeed) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+healthPath, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET "+readyPath, func(w http.ResponseWriter, _ *http.Request) {
		state := readinessOf(hub, feed)
		w.Header().Set("Content-Type", "application/json")
		if !state.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(state)
	})
	mux.Handle("/", protocol)
	return mux
}
