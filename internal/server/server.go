// Package server keeps a local cache of images pulled from Gitea packages in
// sync and serves it over HTTP as a simplestreams image server.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astr0n8t/teastream/internal/gitea"
	"github.com/astr0n8t/teastream/internal/imageproc"
	"github.com/astr0n8t/teastream/internal/stream"
)

const infoFileName = "info.json"

var sha256Re = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Config configures a Server.
type Config struct {
	Gitea  *gitea.Client
	Owners []string

	// PackageFilter, when set, restricts which package names are used.
	PackageFilter *regexp.Regexp

	// FilePatterns are glob patterns (path.Match syntax) selecting which
	// package files are images.
	FilePatterns []string

	CacheDir        string
	RefreshInterval time.Duration

	// RefreshSecret, when set, is required (as a bearer token or ?secret=)
	// to trigger a refresh through POST /refresh.
	RefreshSecret string

	StreamOptions stream.Options
	Logger        *slog.Logger
}

type catalog struct {
	index    []byte
	products []byte
	images   int
	files    map[string]bool // "<sha>/<name>" that may be served
}

// Server is a simplestreams server backed by Gitea packages.
type Server struct {
	cfg Config
	log *slog.Logger

	catalog atomic.Pointer[catalog]
	trigger chan struct{}

	mu      sync.Mutex
	results map[string]*imageproc.Result // keyed by source sha256
	failed  map[string]error             // processing failures, not retried until restart
}

// New prepares a Server and loads any previously processed images from the
// cache directory.
func New(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	if len(cfg.FilePatterns) == 0 {
		cfg.FilePatterns = []string{"*.tar.xz"}
	}

	for _, p := range cfg.FilePatterns {
		_, err := path.Match(p, "")
		if err != nil {
			return nil, fmt.Errorf("invalid file pattern %q: %w", p, err)
		}
	}

	for _, d := range []string{imagesDir(cfg.CacheDir), tmpDir(cfg.CacheDir)} {
		err := os.MkdirAll(d, 0o755)
		if err != nil {
			return nil, err
		}
	}

	s := &Server{
		cfg:     cfg,
		log:     cfg.Logger,
		trigger: make(chan struct{}, 1),
		results: map[string]*imageproc.Result{},
		failed:  map[string]error{},
	}

	s.publish(nil)

	return s, nil
}

func imagesDir(cache string) string { return filepath.Join(cache, "images") }
func tmpDir(cache string) string    { return filepath.Join(cache, "tmp") }

// Run syncs with Gitea immediately and then every RefreshInterval (or when
// triggered) until ctx is cancelled.
func (s *Server) Run(ctx context.Context) {
	var ticker <-chan time.Time
	if s.cfg.RefreshInterval > 0 {
		t := time.NewTicker(s.cfg.RefreshInterval)
		defer t.Stop()
		ticker = t.C
	}

	for {
		err := s.Sync(ctx)
		if err != nil && ctx.Err() == nil {
			s.log.Error("Sync failed", "err", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker:
		case <-s.trigger:
		}
	}
}

// TriggerRefresh asks Run to sync as soon as possible.
func (s *Server) TriggerRefresh() {
	select {
	case s.trigger <- struct{}{}:
	default:
	}
}

type source struct {
	pkg  gitea.Package
	file gitea.PackageFile
	sha  string
}

func (s *Server) matchesPattern(name string) bool {
	for _, p := range s.cfg.FilePatterns {
		ok, _ := path.Match(p, name)
		if ok {
			return true
		}
	}

	return false
}

// listSources returns every image file currently published in Gitea.
func (s *Server) listSources(ctx context.Context) ([]source, error) {
	var sources []source
	for _, owner := range s.cfg.Owners {
		pkgs, err := s.cfg.Gitea.ListPackages(ctx, owner, "generic")
		if err != nil {
			return nil, fmt.Errorf("listing packages of %q: %w", owner, err)
		}

		for _, pkg := range pkgs {
			if pkg.Type != "generic" {
				continue
			}

			if s.cfg.PackageFilter != nil && !s.cfg.PackageFilter.MatchString(pkg.Name) {
				continue
			}

			files, err := s.cfg.Gitea.ListFiles(ctx, pkg)
			if err != nil {
				return nil, fmt.Errorf("listing files of %s/%s@%s: %w", owner, pkg.Name, pkg.Version, err)
			}

			for _, f := range files {
				if !s.matchesPattern(f.Name) {
					continue
				}

				sha := strings.ToLower(f.SHA256)
				if !sha256Re.MatchString(sha) {
					s.log.Warn("Skipping file without a valid sha256", "owner", owner, "package", pkg.Name, "version", pkg.Version, "file", f.Name)
					continue
				}

				sources = append(sources, source{pkg: pkg, file: f, sha: sha})
			}
		}
	}

	return sources, nil
}

// Sync pulls the package list from Gitea, processes new images and
// publishes the resulting catalog.
func (s *Server) Sync(ctx context.Context) error {
	start := time.Now()

	sources, err := s.listSources(ctx)
	if err != nil {
		return err
	}

	// Oldest first so that a long initial import publishes images in a
	// sensible order.
	sort.SliceStable(sources, func(i, j int) bool {
		return sources[i].pkg.CreatedAt.Before(sources[j].pkg.CreatedAt)
	})

	wanted := map[string]bool{}
	var errs []error
	for _, src := range sources {
		wanted[src.sha] = true

		if s.result(src.sha) != nil {
			continue
		}

		s.mu.Lock()
		prevErr := s.failed[src.sha]
		s.mu.Unlock()
		if prevErr != nil {
			continue
		}

		res, err := s.loadCached(src.sha)
		if err != nil {
			s.log.Info("Importing image", "owner", src.pkg.Owner, "package", src.pkg.Name, "version", src.pkg.Version, "file", src.file.Name, "size", src.file.Size)
			t := time.Now()

			res, err = s.importImage(ctx, src)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}

				s.log.Error("Failed to import image", "owner", src.pkg.Owner, "package", src.pkg.Name, "version", src.pkg.Version, "file", src.file.Name, "err", err)
				errs = append(errs, err)
				continue
			}

			s.log.Info("Imported image", "owner", src.pkg.Owner, "package", src.pkg.Name, "version", src.pkg.Version, "file", src.file.Name, "type", res.Type, "fingerprint", res.Fingerprint, "duration", time.Since(t).Round(time.Millisecond))
		}

		s.mu.Lock()
		s.results[src.sha] = res
		s.mu.Unlock()

		// Make each image available as soon as it is ready.
		s.publish(sources)
	}

	s.publish(sources)
	s.gc(wanted)

	s.log.Info("Sync complete", "images", s.catalog.Load().images, "duration", time.Since(start).Round(time.Millisecond))

	return errors.Join(errs...)
}

func (s *Server) result(sha string) *imageproc.Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.results[sha]
}

func (s *Server) loadCached(sha string) (*imageproc.Result, error) {
	data, err := os.ReadFile(filepath.Join(imagesDir(s.cfg.CacheDir), sha, infoFileName))
	if err != nil {
		return nil, err
	}

	res := &imageproc.Result{}
	err = json.Unmarshal(data, res)
	if err != nil {
		return nil, err
	}

	return res, nil
}

// importImage downloads a package file, verifies it and splits it into the
// cache directory.
func (s *Server) importImage(ctx context.Context, src source) (*imageproc.Result, error) {
	work, err := os.MkdirTemp(tmpDir(s.cfg.CacheDir), src.sha+"-")
	if err != nil {
		return nil, err
	}

	defer func() { _ = os.RemoveAll(work) }()

	outDir := filepath.Join(work, "out")
	err = os.Mkdir(outDir, 0o755)
	if err != nil {
		return nil, err
	}

	srcPath := filepath.Join(work, "source")
	err = s.download(ctx, src, srcPath)
	if err != nil {
		return nil, err
	}

	res, err := imageproc.Process(ctx, srcPath, outDir)
	if err != nil {
		if ctx.Err() == nil {
			s.mu.Lock()
			s.failed[src.sha] = err
			s.mu.Unlock()
		}

		return nil, fmt.Errorf("processing %s: %w", src.file.Name, err)
	}

	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return nil, err
	}

	err = os.WriteFile(filepath.Join(outDir, infoFileName), data, 0o644)
	if err != nil {
		return nil, err
	}

	final := filepath.Join(imagesDir(s.cfg.CacheDir), src.sha)
	_ = os.RemoveAll(final)

	err = os.Rename(outDir, final)
	if err != nil {
		return nil, err
	}

	return res, nil
}

func (s *Server) download(ctx context.Context, src source, dst string) error {
	rc, err := s.cfg.Gitea.Download(ctx, src.pkg, src.file.Name)
	if err != nil {
		return err
	}

	defer func() { _ = rc.Close() }()

	f, err := os.Create(dst)
	if err != nil {
		return err
	}

	defer func() { _ = f.Close() }()

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), rc)
	if err != nil {
		return fmt.Errorf("downloading %s: %w", src.file.Name, err)
	}

	err = f.Close()
	if err != nil {
		return err
	}

	sum := hex.EncodeToString(h.Sum(nil))
	if sum != src.sha {
		return fmt.Errorf("downloading %s: sha256 mismatch (got %s, expected %s, %d bytes)", src.file.Name, sum, src.sha, n)
	}

	return nil
}

// publish rebuilds the simplestreams documents from the processed images.
func (s *Server) publish(sources []source) {
	var images []stream.Image
	files := map[string]bool{}
	for _, src := range sources {
		res := s.result(src.sha)
		if res == nil {
			continue
		}

		images = append(images, stream.Image{
			Owner:          src.pkg.Owner,
			Package:        src.pkg.Name,
			PackageVersion: src.pkg.Version,
			FileName:       src.file.Name,
			CreatedAt:      src.pkg.CreatedAt,
			URLDir:         "images/" + src.sha,
			Result:         *res,
		})

		files[src.sha+"/"+res.Meta.Name] = true
		if res.Root != nil {
			files[src.sha+"/"+res.Root.Name] = true
		}
	}

	opts := s.cfg.StreamOptions
	if len(s.cfg.Owners) > 1 {
		opts.OwnerAliases = true
	}

	index, products, errs := stream.Build(images, opts)
	for _, err := range errs {
		s.log.Warn("Skipping image", "err", err)
	}

	indexJSON, err := json.Marshal(index)
	if err != nil {
		s.log.Error("Failed to encode index", "err", err)
		return
	}

	productsJSON, err := json.Marshal(products)
	if err != nil {
		s.log.Error("Failed to encode products", "err", err)
		return
	}

	s.catalog.Store(&catalog{index: indexJSON, products: productsJSON, images: len(images) - len(errs), files: files})
}

// gc removes cached images that are no longer published in Gitea.
func (s *Server) gc(wanted map[string]bool) {
	entries, err := os.ReadDir(imagesDir(s.cfg.CacheDir))
	if err != nil {
		s.log.Error("Failed to list cache", "err", err)
		return
	}

	for _, e := range entries {
		if wanted[e.Name()] {
			continue
		}

		s.log.Info("Removing image no longer in Gitea", "sha256", e.Name())
		err := os.RemoveAll(filepath.Join(imagesDir(s.cfg.CacheDir), e.Name()))
		if err != nil {
			s.log.Error("Failed to remove cached image", "sha256", e.Name(), "err", err)
		}

		s.mu.Lock()
		delete(s.results, e.Name())
		s.mu.Unlock()
	}

	s.mu.Lock()
	for sha := range s.failed {
		if !wanted[sha] {
			delete(s.failed, sha)
		}
	}
	s.mu.Unlock()
}

// CleanTemp removes leftovers of interrupted imports. It must only be
// called when no sync is running.
func (s *Server) CleanTemp() error {
	entries, err := os.ReadDir(tmpDir(s.cfg.CacheDir))
	if err != nil {
		return err
	}

	for _, e := range entries {
		err = os.RemoveAll(filepath.Join(tmpDir(s.cfg.CacheDir), e.Name()))
		if err != nil {
			return err
		}
	}

	return nil
}

// Handler returns the HTTP handler serving the simplestreams tree.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /"+stream.IndexPath, func(w http.ResponseWriter, r *http.Request) {
		serveJSON(w, r, s.catalog.Load().index)
	})

	mux.HandleFunc("GET /"+stream.ProductsPath, func(w http.ResponseWriter, r *http.Request) {
		serveJSON(w, r, s.catalog.Load().products)
	})

	mux.HandleFunc("GET /images/{sha}/{name}", s.serveImageFile)

	mux.HandleFunc("POST /refresh", func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.RefreshSecret != "" {
			given := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if given == "" {
				given = r.URL.Query().Get("secret")
			}

			if subtle.ConstantTimeCompare([]byte(given), []byte(s.cfg.RefreshSecret)) != 1 {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}

		s.TriggerRefresh()
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "refresh scheduled\n")
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = fmt.Fprintf(w, "ok, %d images\n", s.catalog.Load().images)
	})

	return logRequests(s.log, mux)
}

func serveJSON(w http.ResponseWriter, r *http.Request, data []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeContent(w, r, "", time.Time{}, strings.NewReader(string(data)))
}

func (s *Server) serveImageFile(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("sha")
	name := r.PathValue("name")

	if !sha256Re.MatchString(sha) || !s.catalog.Load().files[sha+"/"+name] {
		http.NotFound(w, r)
		return
	}

	f, err := os.Open(filepath.Join(imagesDir(s.cfg.CacheDir), sha, filepath.Base(name)))
	if err != nil {
		http.NotFound(w, r)
		return
	}

	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	// Files are content addressed and never change.
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	http.ServeContent(w, r, name, fi.ModTime(), f)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func logRequests(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r)
		log.Debug("Request", "method", r.Method, "path", r.URL.Path, "status", rec.status, "remote", r.RemoteAddr, "duration", time.Since(start).Round(time.Millisecond))
	})
}
