// Command teastream serves Incus VM images stored as Gitea generic packages
// through a simplestreams image server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/astr0n8t/teastream/internal/gitea"
	"github.com/astr0n8t/teastream/internal/server"
	"github.com/astr0n8t/teastream/internal/stream"
)

func envString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}

	return def
}

func envBool(key string, def bool) bool {
	if v, ok := os.LookupEnv(key); ok {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}

	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		d, err := time.ParseDuration(v)
		if err == nil {
			return d
		}
	}

	return def
}

func main() {
	err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "teastream:", err)
		os.Exit(1)
	}
}

func run() error {
	fs := flag.NewFlagSet("teastream", flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: teastream [flags]\n\nServes Incus VM images stored as Gitea generic packages over simplestreams.\nEvery flag can also be set through the environment variable shown in brackets.\n\n")
		fs.PrintDefaults()
	}

	var (
		listen        = fs.String("listen", envString("TEASTREAM_LISTEN", ":8443"), "address to listen on [TEASTREAM_LISTEN]")
		tlsCert       = fs.String("tls-cert", envString("TEASTREAM_TLS_CERT", ""), "TLS certificate file; serve plain HTTP if unset [TEASTREAM_TLS_CERT]")
		tlsKey        = fs.String("tls-key", envString("TEASTREAM_TLS_KEY", ""), "TLS key file [TEASTREAM_TLS_KEY]")
		giteaURL      = fs.String("gitea-url", envString("GITEA_URL", ""), "base URL of the Gitea instance, e.g. https://git.example.com [GITEA_URL]")
		giteaToken    = fs.String("gitea-token", envString("GITEA_TOKEN", ""), "Gitea access token with read:package scope (optional for public packages) [GITEA_TOKEN]")
		owners        = fs.String("owners", envString("TEASTREAM_OWNERS", ""), "comma separated Gitea users/organizations whose packages to serve [TEASTREAM_OWNERS]")
		packageFilter = fs.String("package-filter", envString("TEASTREAM_PACKAGE_FILTER", ""), "only serve packages whose name matches this regular expression [TEASTREAM_PACKAGE_FILTER]")
		interval      = fs.Duration("refresh-interval", envDuration("TEASTREAM_REFRESH_INTERVAL", 5*time.Minute), "how often to poll Gitea; 0 disables polling [TEASTREAM_REFRESH_INTERVAL]")
		refreshSecret = fs.String("refresh-secret", envString("TEASTREAM_REFRESH_SECRET", ""), "secret required by POST /refresh (bearer token or ?secret=) [TEASTREAM_REFRESH_SECRET]")
		redirect      = fs.Bool("redirect", envBool("TEASTREAM_REDIRECT", false), "redirect image downloads to Gitea instead of proxying them (public packages only) [TEASTREAM_REDIRECT]")
		osAliases     = fs.Bool("os-aliases", envBool("TEASTREAM_OS_ALIASES", true), "add <os>/<release>[/<variant>] aliases from metadata.yaml [TEASTREAM_OS_ALIASES]")
		debug         = fs.Bool("debug", envBool("TEASTREAM_DEBUG", false), "enable debug logging [TEASTREAM_DEBUG]")
	)

	_ = fs.Parse(os.Args[1:])

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if *giteaURL == "" {
		return errors.New("-gitea-url is required")
	}

	var ownerList []string
	for _, o := range strings.Split(*owners, ",") {
		o = strings.TrimSpace(o)
		if o != "" {
			ownerList = append(ownerList, o)
		}
	}

	if len(ownerList) == 0 {
		return errors.New("-owners is required")
	}

	if (*tlsCert == "") != (*tlsKey == "") {
		return errors.New("-tls-cert and -tls-key must be set together")
	}

	var filter *regexp.Regexp
	if *packageFilter != "" {
		var err error
		filter, err = regexp.Compile(*packageFilter)
		if err != nil {
			return fmt.Errorf("invalid -package-filter: %w", err)
		}
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = time.Minute

	client, err := gitea.New(*giteaURL, *giteaToken, &http.Client{Transport: transport})
	if err != nil {
		return err
	}

	srv, err := server.New(server.Config{
		Gitea:           client,
		Owners:          ownerList,
		PackageFilter:   filter,
		RefreshInterval: *interval,
		RefreshSecret:   *refreshSecret,
		Redirect:        *redirect,
		StreamOptions:   stream.Options{OSAliases: *osAliases},
		Logger:          log,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go srv.Run(ctx)

	httpServer := &http.Server{
		Addr:              *listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 30 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("Listening", "addr", *listen, "tls", *tlsCert != "", "gitea", *giteaURL, "owners", ownerList)
		if *tlsCert != "" {
			errCh <- httpServer.ListenAndServeTLS(*tlsCert, *tlsKey)
		} else {
			errCh <- httpServer.ListenAndServe()
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	log.Info("Shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return httpServer.Shutdown(shutdownCtx)
}
