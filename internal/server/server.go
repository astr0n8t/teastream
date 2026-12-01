// Package server publishes split Incus VM images stored as Gitea generic
// packages through a simplestreams image server.
//
// Each image is three files in one package version:
//
//	[<prefix>]incus.tar.xz        metadata tarball (metadata.yaml, templates/)
//	[<prefix>]disk-kvm.img        qcow2 root disk
//	[<prefix>]fingerprint.sha256  sha256 of incus.tar.xz followed by disk-kvm.img
//
// Only the metadata tarball and the fingerprint are downloaded by the
// server; image files are streamed from Gitea when Incus requests them.
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astr0n8t/teastream/internal/gitea"
	"github.com/astr0n8t/teastream/internal/metadata"
	"github.com/astr0n8t/teastream/internal/stream"
)

// File name suffixes making up an image.
const (
	MetaSuffix        = "incus.tar.xz"
	RootSuffix        = "disk-kvm.img"
	FingerprintSuffix = "fingerprint.sha256"
)

const maxFingerprintFile = 4096

var sha256Re = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Config configures a Server.
type Config struct {
	Gitea  *gitea.Client
	Owners []string

	// PackageFilter, when set, restricts which package names are used.
	PackageFilter *regexp.Regexp

	RefreshInterval time.Duration

	// RefreshSecret, when set, is required (as a bearer token or ?secret=)
	// to trigger a refresh through POST /refresh.
	RefreshSecret string

	// Redirect makes file downloads redirect to Gitea instead of being
	// proxied. Only works when the packages are publicly readable.
	Redirect bool

	StreamOptions stream.Options
	Logger        *slog.Logger
}

// servedFile is a file Incus may download through this server.
type servedFile struct {
	pkg  gitea.Package
	name string
	size int64
}

type catalog struct {
	index    []byte
	products []byte
	images   int
	files    map[string]servedFile // keyed by sha256
}

// Server is a simplestreams server backed by Gitea packages.
type Server struct {
	cfg Config
	log *slog.Logger

	catalog atomic.Pointer[catalog]
	trigger chan struct{}
	syncMu  sync.Mutex

	// Caches keyed by the sha256 Gitea reports for the source file, so
	// that unchanged files are only downloaded once.
	metaCache map[string]*metadata.Metadata
	fpCache   map[string]string
}

// New returns a Server with an empty catalog. Call Sync or Run to populate
// it.
func New(cfg Config) (*Server, error) {
	if cfg.Gitea == nil {
		return nil, errors.New("no gitea client configured")
	}

	if len(cfg.Owners) == 0 {
		return nil, errors.New("no package owners configured")
	}

	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	s := &Server{
		cfg:       cfg,
		log:       cfg.Logger,
		trigger:   make(chan struct{}, 1),
		metaCache: map[string]*metadata.Metadata{},
		fpCache:   map[string]string{},
	}

	s.publish(nil)

	return s, nil
}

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
			s.log.Error("Sync finished with errors", "err", err)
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

// Sync reads the package list from Gitea and publishes a new catalog.
//
// Problems with individual images are logged, returned joined together, and
// cause that image to be left out; the rest are still published. If the
// package list itself can't be read, the previous catalog is kept.
func (s *Server) Sync(ctx context.Context) error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()

	start := time.Now()

	var (
		images []stream.Image
		files  = map[string]servedFile{}
		errs   []error
		seenFP = map[string]bool{}
		seenMD = map[string]bool{}
	)

	for _, owner := range s.cfg.Owners {
		pkgs, err := s.cfg.Gitea.ListPackages(ctx, owner, "generic")
		if err != nil {
			return fmt.Errorf("listing packages of %q: %w", owner, err)
		}

		for _, pkg := range pkgs {
			if pkg.Type != "generic" {
				continue
			}

			if s.cfg.PackageFilter != nil && !s.cfg.PackageFilter.MatchString(pkg.Name) {
				continue
			}

			pkgFiles, err := s.cfg.Gitea.ListFiles(ctx, pkg)
			if err != nil {
				return fmt.Errorf("listing files of %s/%s@%s: %w", owner, pkg.Name, pkg.Version, err)
			}

			for _, set := range groupFiles(pkgFiles) {
				img, err := s.buildImage(ctx, pkg, set)
				if err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}

					err = fmt.Errorf("%s/%s@%s: %s%s: %w", owner, pkg.Name, pkg.Version, set.prefix, MetaSuffix, err)
					s.log.Warn("Skipping image", "err", err)
					errs = append(errs, err)
					continue
				}

				seenMD[set.meta.SHA256] = true
				seenFP[set.fingerprint.SHA256] = true

				files[img.Meta.SHA256] = servedFile{pkg: pkg, name: set.meta.Name, size: set.meta.Size}
				files[img.Root.SHA256] = servedFile{pkg: pkg, name: set.root.Name, size: set.root.Size}
				images = append(images, *img)
			}
		}
	}

	// Forget about files that are gone.
	for k := range s.metaCache {
		if !seenMD[k] {
			delete(s.metaCache, k)
		}
	}

	for k := range s.fpCache {
		if !seenFP[k] {
			delete(s.fpCache, k)
		}
	}

	errs = append(errs, s.publishImages(images, files)...)

	s.log.Info("Sync complete", "images", s.catalog.Load().images, "duration", time.Since(start).Round(time.Millisecond))

	return errors.Join(errs...)
}

// fileSet is one image's files within a package version.
type fileSet struct {
	prefix      string
	meta        gitea.PackageFile
	root        gitea.PackageFile
	fingerprint gitea.PackageFile
}

// groupFiles finds complete images (metadata, disk and fingerprint sharing a
// prefix) among a package version's files.
func groupFiles(files []gitea.PackageFile) []fileSet {
	byName := map[string]gitea.PackageFile{}
	for _, f := range files {
		byName[f.Name] = f
	}

	var sets []fileSet
	for _, f := range files {
		prefix, ok := strings.CutSuffix(f.Name, MetaSuffix)
		if !ok {
			continue
		}

		root, okRoot := byName[prefix+RootSuffix]
		fp, okFP := byName[prefix+FingerprintSuffix]
		if !okRoot || !okFP {
			continue
		}

		sets = append(sets, fileSet{prefix: prefix, meta: f, root: root, fingerprint: fp})
	}

	sort.Slice(sets, func(i, j int) bool { return sets[i].prefix < sets[j].prefix })

	return sets
}

func (s *Server) buildImage(ctx context.Context, pkg gitea.Package, set fileSet) (*stream.Image, error) {
	for _, f := range []gitea.PackageFile{set.meta, set.root, set.fingerprint} {
		if !sha256Re.MatchString(strings.ToLower(f.SHA256)) {
			return nil, fmt.Errorf("gitea reported no valid sha256 for %s", f.Name)
		}
	}

	set.meta.SHA256 = strings.ToLower(set.meta.SHA256)
	set.root.SHA256 = strings.ToLower(set.root.SHA256)
	set.fingerprint.SHA256 = strings.ToLower(set.fingerprint.SHA256)

	fp, ok := s.fpCache[set.fingerprint.SHA256]
	if !ok {
		data, err := s.fetchSmall(ctx, pkg, set.fingerprint, maxFingerprintFile)
		if err != nil {
			return nil, err
		}

		fp, err = parseFingerprint(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", set.fingerprint.Name, err)
		}

		s.fpCache[set.fingerprint.SHA256] = fp
	}

	md, ok := s.metaCache[set.meta.SHA256]
	if !ok {
		rc, err := s.cfg.Gitea.Download(ctx, pkg, set.meta.Name)
		if err != nil {
			return nil, err
		}

		md, err = metadata.FromTarball(rc)
		_ = rc.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", set.meta.Name, err)
		}

		s.metaCache[set.meta.SHA256] = md
	}

	return &stream.Image{
		Owner:          pkg.Owner,
		Package:        pkg.Name,
		PackageVersion: pkg.Version,
		CreatedAt:      pkg.CreatedAt,
		Metadata:       *md,
		Meta:           stream.File{Path: filePath(set.meta), SHA256: set.meta.SHA256, Size: set.meta.Size},
		Root:           stream.File{Path: filePath(set.root), SHA256: set.root.SHA256, Size: set.root.Size},
		Fingerprint:    fp,
	}, nil
}

// filePath is the content addressed URL path of a file on this server.
func filePath(f gitea.PackageFile) string {
	return "files/" + strings.ToLower(f.SHA256) + "/" + f.Name
}

func (s *Server) fetchSmall(ctx context.Context, pkg gitea.Package, f gitea.PackageFile, limit int64) ([]byte, error) {
	rc, err := s.cfg.Gitea.Download(ctx, pkg, f.Name)
	if err != nil {
		return nil, err
	}

	defer func() { _ = rc.Close() }()

	data, err := io.ReadAll(io.LimitReader(rc, limit+1))
	if err != nil {
		return nil, err
	}

	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s is too large", f.Name)
	}

	return data, nil
}

// parseFingerprint accepts either a bare hex digest or sha256sum output.
func parseFingerprint(data []byte) (string, error) {
	fields := strings.Fields(string(data))
	if len(fields) == 0 {
		return "", errors.New("empty fingerprint file")
	}

	fp := strings.ToLower(fields[0])
	if !sha256Re.MatchString(fp) {
		return "", fmt.Errorf("invalid fingerprint %q (expected 64 hex characters)", fields[0])
	}

	return fp, nil
}

func (s *Server) publish(images []stream.Image) {
	_ = s.publishImages(images, map[string]servedFile{})
}

func (s *Server) publishImages(images []stream.Image, files map[string]servedFile) []error {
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
		return append(errs, fmt.Errorf("encoding index: %w", err))
	}

	productsJSON, err := json.Marshal(products)
	if err != nil {
		return append(errs, fmt.Errorf("encoding products: %w", err))
	}

	s.catalog.Store(&catalog{
		index:    indexJSON,
		products: productsJSON,
		images:   len(images) - len(errs),
		files:    files,
	})

	return errs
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

	mux.HandleFunc("GET /files/{sha}/{name}", s.serveFile)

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

func (s *Server) serveFile(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("sha")
	f, ok := s.catalog.Load().files[sha]
	if !ok || f.name != r.PathValue("name") {
		http.NotFound(w, r)
		return
	}

	if s.cfg.Redirect {
		http.Redirect(w, r, s.cfg.Gitea.DownloadURL(f.pkg, f.name), http.StatusFound)
		return
	}

	rc, err := s.cfg.Gitea.Download(r.Context(), f.pkg, f.name)
	if err != nil {
		s.log.Error("Failed to fetch file from Gitea", "file", f.name, "err", err)
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}

	defer func() { _ = rc.Close() }()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(f.size, 10))
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.WriteHeader(http.StatusOK)

	_, err = io.Copy(w, rc)
	if err != nil && r.Context().Err() == nil {
		s.log.Error("Failed to proxy file", "file", f.name, "err", err)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func logRequests(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r)
		log.Debug("Request", "method", r.Method, "path", r.URL.Path, "status", rec.status, "remote", r.RemoteAddr, "duration", time.Since(start).Round(time.Millisecond))
	})
}
