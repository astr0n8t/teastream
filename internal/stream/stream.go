// Package stream builds simplestreams index and product documents for a set
// of processed images using the official Incus simplestreams types.
package stream

import (
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/lxc/incus/v6/shared/osarch"
	"github.com/lxc/incus/v6/shared/simplestreams"

	"github.com/astr0n8t/teastream/internal/imageproc"
)

// Paths of the simplestreams documents, relative to the server root.
const (
	IndexPath    = "streams/v1/index.json"
	ProductsPath = "streams/v1/images.json"
)

// Image is a processed image together with where it came from in Gitea.
type Image struct {
	Owner          string
	Package        string
	PackageVersion string
	FileName       string
	CreatedAt      time.Time

	// URLDir is the directory (relative to the server root) that the
	// image's files are served from.
	URLDir string

	Result imageproc.Result
}

// Options tweaks how products are generated.
type Options struct {
	// OwnerAliases adds "<owner>/<package>" aliases (useful when several
	// owners publish packages with the same name).
	OwnerAliases bool

	// OSAliases adds "<os>/<release>" and "<os>/<release>/<variant>"
	// aliases based on metadata.yaml properties.
	OSAliases bool
}

// debianArch maps Incus architecture names to the Debian-style names that
// image servers traditionally use in product names.
var debianArch = map[string]string{
	"x86_64":      "amd64",
	"i686":        "i386",
	"aarch64":     "arm64",
	"armv7l":      "armhf",
	"armv6l":      "armel",
	"ppc64le":     "ppc64el",
	"loongarch64": "loong64",
}

var serialRe = regexp.MustCompile(`^[0-9]{8}`)
var unsafeRe = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// ProductArchitecture returns the simplestreams architecture name for an
// image architecture as found in metadata.yaml.
func ProductArchitecture(arch string) (string, error) {
	id, err := osarch.ArchitectureID(arch)
	if err != nil {
		return "", err
	}

	name, err := osarch.ArchitectureName(id)
	if err != nil {
		return "", err
	}

	if deb, ok := debianArch[name]; ok {
		return deb, nil
	}

	return name, nil
}

func versionName(img Image) string {
	props := img.Result.Metadata.Properties

	if serial := props["serial"]; serialRe.MatchString(serial) {
		return unsafeRe.ReplaceAllString(serial, "_")
	}

	if serialRe.MatchString(img.PackageVersion) {
		return unsafeRe.ReplaceAllString(img.PackageVersion, "_")
	}

	created := img.CreatedAt
	if img.Result.Metadata.CreationDate > 0 {
		created = time.Unix(img.Result.Metadata.CreationDate, 0)
	}

	return created.UTC().Format("20060102_1504")
}

func variantOf(img Image) string {
	v := img.Result.Metadata.Properties["variant"]
	if v == "" {
		return "default"
	}

	return v
}

type productGroup struct {
	id     string
	images []Image
}

// Build returns the simplestreams index and products documents for images.
// Images whose architecture isn't known to Incus are skipped and reported in
// the returned error list.
func Build(images []Image, opts Options) (*simplestreams.Stream, *simplestreams.Products, []error) {
	var errs []error
	now := time.Now().UTC().Format(time.RFC1123)

	groups := map[string]*productGroup{}
	for _, img := range images {
		arch, err := ProductArchitecture(img.Result.Metadata.Architecture)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s/%s@%s/%s: %w", img.Owner, img.Package, img.PackageVersion, img.FileName, err))
			continue
		}

		kind := "vm"
		if img.Result.Type == imageproc.TypeContainer {
			kind = "container"
		}

		id := strings.Join([]string{img.Owner, img.Package, variantOf(img), arch, kind}, ":")
		g, ok := groups[id]
		if !ok {
			g = &productGroup{id: id}
			groups[id] = g
		}

		g.images = append(g.images, img)
	}

	products := &simplestreams.Products{
		ContentID: "images",
		DataType:  "image-downloads",
		Format:    "products:1.0",
		Products:  map[string]simplestreams.Product{},
		Updated:   now,
	}

	for id, g := range groups {
		// Newest first so that the product level fields reflect the
		// latest version.
		sort.SliceStable(g.images, func(i, j int) bool {
			return versionName(g.images[i]) > versionName(g.images[j])
		})

		latest := g.images[0]
		props := latest.Result.Metadata.Properties
		arch, _ := ProductArchitecture(latest.Result.Metadata.Architecture)
		variant := variantOf(latest)

		osName := props["os"]
		if osName == "" {
			osName = latest.Package
		}

		release := props["release"]
		if release == "" {
			release = latest.Package
		}

		product := simplestreams.Product{
			Aliases:         strings.Join(aliasesFor(latest, variant, opts), ","),
			Architecture:    arch,
			OperatingSystem: osName,
			Release:         release,
			ReleaseTitle:    release,
			Variant:         variant,
			Versions:        map[string]simplestreams.ProductVersion{},
		}

		if title := props["release_title"]; title != "" {
			product.ReleaseTitle = title
		}

		for k, v := range props {
			if key, ok := strings.CutPrefix(k, "requirements."); ok && key != "" {
				if product.Requirements == nil {
					product.Requirements = map[string]string{}
				}

				product.Requirements[key] = v
			}
		}

		for _, img := range g.images {
			name := versionName(img)
			if _, exists := product.Versions[name]; exists {
				// Two files resolve to the same serial; disambiguate.
				name = fmt.Sprintf("%s_%s", name, img.Result.Fingerprint[:12])
			}

			product.Versions[name] = productVersion(img)
		}

		products.Products[id] = product
	}

	productIDs := make([]string, 0, len(products.Products))
	for id := range products.Products {
		productIDs = append(productIDs, id)
	}

	sort.Strings(productIDs)

	index := &simplestreams.Stream{
		Format:  "index:1.0",
		Updated: now,
		Index: map[string]simplestreams.StreamIndex{
			"images": {
				DataType: "image-downloads",
				Path:     ProductsPath,
				Format:   "products:1.0",
				Updated:  now,
				Products: productIDs,
			},
		},
	}

	return index, products, errs
}

func productVersion(img Image) simplestreams.ProductVersion {
	res := img.Result
	label := img.PackageVersion

	version := simplestreams.ProductVersion{
		Label: label,
		Items: map[string]simplestreams.ProductVersionItem{},
	}

	if res.Type == imageproc.TypeContainer {
		version.Items["incus_combined.tar.gz"] = simplestreams.ProductVersionItem{
			FileType:   "incus_combined.tar.gz",
			Path:       path.Join(img.URLDir, res.Meta.Name),
			HashSha256: res.Meta.SHA256,
			Size:       res.Meta.Size,
		}

		return version
	}

	version.Items["incus.tar.xz"] = simplestreams.ProductVersionItem{
		FileType:                 "incus.tar.xz",
		Path:                     path.Join(img.URLDir, res.Meta.Name),
		HashSha256:               res.Meta.SHA256,
		Size:                     res.Meta.Size,
		CombinedSha256DiskKvmImg: res.Fingerprint,
	}

	version.Items["disk-kvm.img"] = simplestreams.ProductVersionItem{
		FileType:   "disk-kvm.img",
		Path:       path.Join(img.URLDir, res.Root.Name),
		HashSha256: res.Root.SHA256,
		Size:       res.Root.Size,
	}

	return version
}

func aliasesFor(img Image, variant string, opts Options) []string {
	var aliases []string
	add := func(a string) {
		a = strings.Trim(strings.ReplaceAll(a, ",", "_"), "/")
		if a == "" {
			return
		}

		for _, existing := range aliases {
			if existing == a {
				return
			}
		}

		aliases = append(aliases, a)
	}

	add(img.Package)
	if variant != "default" {
		add(img.Package + "/" + variant)
	}

	if opts.OwnerAliases {
		add(img.Owner + "/" + img.Package)
	}

	props := img.Result.Metadata.Properties
	if opts.OSAliases && props["os"] != "" && props["release"] != "" {
		osName := strings.ToLower(props["os"])
		if variant == "default" {
			add(osName + "/" + props["release"])
		}

		add(osName + "/" + props["release"] + "/" + variant)
	}

	return aliases
}
