// Package gitea is a minimal client for the parts of the Gitea packages API
// that teastream needs: listing generic packages, listing their files and
// downloading those files.
package gitea

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Package is a single version of a package as returned by
// GET /api/v1/packages/{owner}.
type Package struct {
	ID        int64     `json:"id"`
	Type      string    `json:"type"`
	Name      string    `json:"name"`
	Version   string    `json:"version"`
	HTMLURL   string    `json:"html_url"`
	CreatedAt time.Time `json:"created_at"`

	// Owner is filled in by the client (it is the owner that was queried).
	Owner string `json:"-"`
}

// PackageFile is a file attached to a package version as returned by
// GET /api/v1/packages/{owner}/{type}/{name}/{version}/files.
type PackageFile struct {
	ID     int64  `json:"id"`
	Size   int64  `json:"size"`
	Name   string `json:"name"`
	MD5    string `json:"md5"`
	SHA1   string `json:"sha1"`
	SHA256 string `json:"sha256"`
	SHA512 string `json:"sha512"`
}

// Client talks to a Gitea instance.
type Client struct {
	baseURL *url.URL
	token   string
	http    *http.Client
}

// New returns a client for the Gitea instance at baseURL. token may be empty
// for public packages.
func New(baseURL, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil {
		return nil, fmt.Errorf("invalid gitea url %q: %w", baseURL, err)
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("invalid gitea url %q: scheme must be http or https", baseURL)
	}

	if httpClient == nil {
		httpClient = &http.Client{}
	}

	return &Client{baseURL: u, token: token, http: httpClient}, nil
}

func (c *Client) endpoint(segments ...string) string {
	escaped := make([]string, 0, len(segments))
	for _, s := range segments {
		escaped = append(escaped, url.PathEscape(s))
	}

	return c.baseURL.Scheme + "://" + c.baseURL.Host + strings.TrimRight(c.baseURL.EscapedPath(), "/") + "/" + strings.Join(escaped, "/")
}

func (c *Client) do(ctx context.Context, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}

	if c.token != "" {
		req.Header.Set("Authorization", "token "+c.token)
	}

	req.Header.Set("User-Agent", "teastream")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("GET %s: %s: %s", rawURL, resp.Status, strings.TrimSpace(string(body)))
	}

	return resp, nil
}

func (c *Client) getJSON(ctx context.Context, rawURL string, out any) error {
	resp, err := c.do(ctx, rawURL)
	if err != nil {
		return err
	}

	defer func() { _ = resp.Body.Close() }()

	err = json.NewDecoder(resp.Body).Decode(out)
	if err != nil {
		return fmt.Errorf("decoding response from %s: %w", rawURL, err)
	}

	return nil
}

// ListPackages returns every version of every package of the given type
// owned by owner (a user or an organization).
func (c *Client) ListPackages(ctx context.Context, owner, pkgType string) ([]Package, error) {
	const limit = 50

	var all []Package
	for page := 1; ; page++ {
		q := url.Values{}
		q.Set("page", strconv.Itoa(page))
		q.Set("limit", strconv.Itoa(limit))
		if pkgType != "" {
			q.Set("type", pkgType)
		}

		var pkgs []Package
		err := c.getJSON(ctx, c.endpoint("api", "v1", "packages", owner)+"?"+q.Encode(), &pkgs)
		if err != nil {
			return nil, err
		}

		for i := range pkgs {
			pkgs[i].Owner = owner
		}

		all = append(all, pkgs...)

		if len(pkgs) < limit {
			return all, nil
		}
	}
}

// ListFiles returns the files attached to a package version.
func (c *Client) ListFiles(ctx context.Context, pkg Package) ([]PackageFile, error) {
	var files []PackageFile
	err := c.getJSON(ctx, c.endpoint("api", "v1", "packages", pkg.Owner, pkg.Type, pkg.Name, pkg.Version, "files"), &files)
	if err != nil {
		return nil, err
	}

	return files, nil
}

// DownloadURL returns the URL of a generic package file.
func (c *Client) DownloadURL(pkg Package, filename string) string {
	return c.endpoint("api", "packages", pkg.Owner, "generic", pkg.Name, pkg.Version, filename)
}

// Download opens a generic package file for reading. The caller must close
// the returned reader.
func (c *Client) Download(ctx context.Context, pkg Package, filename string) (io.ReadCloser, error) {
	if pkg.Type != "generic" {
		return nil, fmt.Errorf("unsupported package type %q (only generic packages can be downloaded)", pkg.Type)
	}

	resp, err := c.do(ctx, c.DownloadURL(pkg, filename))
	if err != nil {
		return nil, err
	}

	return resp.Body, nil
}
