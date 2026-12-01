package server

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	incus "github.com/lxc/incus/v6/client"
	"github.com/ulikunitz/xz"

	"github.com/astr0n8t/teastream/internal/gitea"
	"github.com/astr0n8t/teastream/internal/stream"
)

// fakeGitea implements the parts of the Gitea packages API teastream uses.
type fakeGitea struct {
	t        *testing.T
	owner    string
	packages []gitea.Package
	files    map[string]map[string][]byte // "<name>/<version>" -> filename -> content
}

func (g *fakeGitea) add(name, version string, created time.Time, files map[string][]byte) {
	g.packages = append(g.packages, gitea.Package{ID: int64(len(g.packages) + 1), Type: "generic", Name: name, Version: version, CreatedAt: created})
	g.files[name+"/"+version] = files
}

func (g *fakeGitea) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "token secret" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	p := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	// /api/v1/packages/{owner}
	case len(p) == 4 && p[1] == "v1" && p[3] == g.owner:
		if r.URL.Query().Get("type") != "generic" {
			g.t.Errorf("unexpected type filter %q", r.URL.Query().Get("type"))
		}

		if r.URL.Query().Get("page") != "1" {
			_ = json.NewEncoder(w).Encode([]gitea.Package{})
			return
		}

		_ = json.NewEncoder(w).Encode(g.packages)

	// /api/v1/packages/{owner}/generic/{name}/{version}/files
	case len(p) == 8 && p[1] == "v1" && p[7] == "files":
		files, ok := g.files[p[5]+"/"+p[6]]
		if !ok {
			http.NotFound(w, r)
			return
		}

		var out []gitea.PackageFile
		for name, data := range files {
			sum := sha256.Sum256(data)
			out = append(out, gitea.PackageFile{Name: name, Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])})
		}

		_ = json.NewEncoder(w).Encode(out)

	// /api/packages/{owner}/generic/{name}/{version}/{file}
	case len(p) == 7 && p[1] == "packages" && p[3] == "generic":
		data, ok := g.files[p[4]+"/"+p[5]][p[6]]
		if !ok {
			http.NotFound(w, r)
			return
		}

		_, _ = w.Write(data)

	default:
		http.NotFound(w, r)
	}
}

func metaTarball(t *testing.T, md string) []byte {
	t.Helper()

	buf := &bytes.Buffer{}
	xw, err := xz.NewWriter(buf)
	if err != nil {
		t.Fatal(err)
	}

	tw := tar.NewWriter(xw)
	for _, f := range []struct{ name, data string }{
		{"metadata.yaml", md},
		{"templates/hostname.tpl", "{{ instance.name }}\n"},
	} {
		err = tw.WriteHeader(&tar.Header{Name: f.name, Mode: 0o644, Size: int64(len(f.data)), Typeflag: tar.TypeReg})
		if err != nil {
			t.Fatal(err)
		}

		_, err = tw.Write([]byte(f.data))
		if err != nil {
			t.Fatal(err)
		}
	}

	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	if err := xw.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

// image returns the three files of a split image and its fingerprint.
func image(t *testing.T, prefix, arch, release string, created int64, sha256sumFormat bool) (map[string][]byte, string) {
	t.Helper()

	meta := metaTarball(t, fmt.Sprintf(`architecture: %s
creation_date: %d
properties:
  os: Debian
  release: %s
  variant: default
  description: Debian %s
  requirements.secureboot: "false"
`, arch, created, release, release))

	root := []byte("QFI\xfb fake qcow2 for " + prefix + arch + release + strings.Repeat("x", 4096))

	h := sha256.New()
	h.Write(meta)
	h.Write(root)
	fp := hex.EncodeToString(h.Sum(nil))

	fpFile := fp + "\n"
	if sha256sumFormat {
		fpFile = fp + "  -\n"
	}

	return map[string][]byte{
		prefix + MetaSuffix:        meta,
		prefix + RootSuffix:        root,
		prefix + FingerprintSuffix: []byte(fpFile),
	}, fp
}

func merge(maps ...map[string][]byte) map[string][]byte {
	out := map[string][]byte{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}

	return out
}

func TestEndToEnd(t *testing.T) {
	g := &fakeGitea{t: t, owner: "infra", files: map[string]map[string][]byte{}}

	older, olderFP := image(t, "", "x86_64", "12", 1767225600, false) // 2026-01-01
	g.add("debian-12", "1.0.0", time.Unix(1767225600, 0), older)

	newer, newerFP := image(t, "", "x86_64", "12", 1769904000, true) // 2026-02-01
	g.add("debian-12", "1.1.0", time.Unix(1769904000, 0), newer)

	// Two architectures in one version, distinguished by prefix.
	amd, amdFP := image(t, "trixie-amd64.", "amd64", "13", 1769904000, false)
	arm, armFP := image(t, "trixie-arm64.", "aarch64", "13", 1769904000, false)
	g.add("debian-13", "20260201", time.Unix(1769904000, 0), merge(amd, arm))

	// Incomplete (no fingerprint) and broken images are skipped.
	incomplete, _ := image(t, "", "x86_64", "14", 1769904000, false)
	delete(incomplete, FingerprintSuffix)
	g.add("incomplete", "1", time.Unix(1769904000, 0), incomplete)

	broken, _ := image(t, "", "x86_64", "15", 1769904000, false)
	broken[FingerprintSuffix] = []byte("not a hash\n")
	g.add("broken", "1", time.Unix(1769904000, 0), broken)

	giteaSrv := httptest.NewServer(g)
	defer giteaSrv.Close()

	client, err := gitea.New(giteaSrv.URL, "secret", nil)
	if err != nil {
		t.Fatal(err)
	}

	srv, err := New(Config{
		Gitea:         client,
		Owners:        []string{"infra"},
		StreamOptions: stream.Options{OSAliases: true},
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	err = srv.Sync(context.Background())
	if err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("expected sync to report the broken image, got %v", err)
	}

	ts := httptest.NewTLSServer(srv.Handler())
	defer ts.Close()

	cert := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw}))

	remote, err := incus.ConnectSimpleStreams(ts.URL, &incus.ConnectionArgs{TLSServerCert: cert})
	if err != nil {
		t.Fatal(err)
	}

	images, err := remote.GetImages()
	if err != nil {
		t.Fatal(err)
	}

	got := map[string]bool{}
	for _, img := range images {
		if img.Type != "virtual-machine" {
			t.Errorf("image %s has type %q, want virtual-machine", img.Fingerprint, img.Type)
		}

		got[img.Fingerprint] = true
	}

	for name, fp := range map[string]string{"older": olderFP, "newer": newerFP, "amd64": amdFP, "arm64": armFP} {
		if !got[fp] {
			t.Errorf("%s image %s not listed", name, fp)
		}
	}

	if len(images) != 4 {
		t.Errorf("got %d images, want 4", len(images))
	}

	// Aliases point at the newest version.
	for _, alias := range []string{"debian-12/amd64", "debian/12/amd64", "debian/12/default/amd64"} {
		entry, _, err := remote.GetImageAliasType("virtual-machine", alias)
		if err != nil {
			t.Errorf("alias %s: %v", alias, err)
			continue
		}

		if entry.Target != newerFP {
			t.Errorf("alias %s points to %s, want %s", alias, entry.Target, newerFP)
		}
	}

	entry, _, err := remote.GetImageAliasType("virtual-machine", "debian-13/arm64")
	if err != nil {
		t.Fatal(err)
	}

	if entry.Target != armFP {
		t.Errorf("debian-13/arm64 points to %s, want %s", entry.Target, armFP)
	}

	img, _, err := remote.GetImage(newerFP)
	if err != nil {
		t.Fatal(err)
	}

	if img.Properties["requirements.secureboot"] != "false" {
		t.Errorf("requirements not propagated: %v", img.Properties)
	}

	// Download through the official client and check the fingerprint.
	metaFile, err := os.CreateTemp(t.TempDir(), "meta")
	if err != nil {
		t.Fatal(err)
	}

	rootFile, err := os.CreateTemp(t.TempDir(), "root")
	if err != nil {
		t.Fatal(err)
	}

	resp, err := remote.GetImageFile(newerFP, incus.ImageFileRequest{MetaFile: metaFile, RootfsFile: rootFile})
	if err != nil {
		t.Fatal(err)
	}

	if resp.MetaName != MetaSuffix || resp.RootfsName != RootSuffix {
		t.Errorf("unexpected file names %q %q", resp.MetaName, resp.RootfsName)
	}

	h := sha256.New()
	for _, f := range []*os.File{metaFile, rootFile} {
		_, _ = f.Seek(0, io.SeekStart)
		_, _ = io.Copy(h, f)
	}

	if hex.EncodeToString(h.Sum(nil)) != newerFP {
		t.Errorf("downloaded files don't match the fingerprint")
	}

	// Unknown files aren't served.
	r, err := ts.Client().Get(ts.URL + "/files/" + strings.Repeat("0", 64) + "/disk-kvm.img")
	if err != nil {
		t.Fatal(err)
	}

	_ = r.Body.Close()
	if r.StatusCode != http.StatusNotFound {
		t.Errorf("unknown file: got status %d", r.StatusCode)
	}
}

func TestParseFingerprint(t *testing.T) {
	fp := strings.Repeat("ab", 32)
	for _, in := range []string{fp, fp + "\n", fp + "  -\n", strings.ToUpper(fp) + "  image\n"} {
		got, err := parseFingerprint([]byte(in))
		if err != nil || got != fp {
			t.Errorf("parseFingerprint(%q) = %q, %v", in, got, err)
		}
	}

	for _, in := range []string{"", "abc", strings.Repeat("z", 64)} {
		_, err := parseFingerprint([]byte(in))
		if err == nil {
			t.Errorf("parseFingerprint(%q) succeeded", in)
		}
	}
}
