# teastream

A [simplestreams](https://linuxcontainers.org/incus/docs/main/reference/remote_image_servers/)
image server for [Incus](https://linuxcontainers.org/incus/) that publishes
virtual machine images stored as [Gitea generic packages](https://docs.gitea.com/usage/packages/generic).

It polls Gitea for packages, reads each image's `metadata.yaml`, and serves
`streams/v1/index.json` and `streams/v1/images.json` built with the official
`github.com/lxc/incus/v6/shared/simplestreams` types. Image files are streamed
from Gitea when Incus downloads them, so nothing is stored on disk.

## Image layout in Gitea

Incus' simplestreams client only recognises VMs in *split* format, so each
image is three files uploaded to the same generic package version:

| File                 | Content                                                         |
| -------------------- | --------------------------------------------------------------- |
| `incus.tar.xz`       | tarball of `metadata.yaml` (and `templates/`, if any)           |
| `disk-kvm.img`       | the qcow2 root disk (what a unified image calls `rootfs.img`)   |
| `fingerprint.sha256` | `sha256(incus.tar.xz ‖ disk-kvm.img)`, the Incus image fingerprint |

To put several images (for example several architectures) in one package
version, give all three files the same prefix, e.g.
`amd64.incus.tar.xz`, `amd64.disk-kvm.img`, `amd64.fingerprint.sha256`.
Incomplete sets are ignored.

Building and uploading from a directory containing `metadata.yaml`,
`templates/` and `rootfs.img`:

```bash
tar -cJf incus.tar.xz metadata.yaml templates/
cp rootfs.img disk-kvm.img
cat incus.tar.xz disk-kvm.img | sha256sum > fingerprint.sha256

for f in incus.tar.xz disk-kvm.img fingerprint.sha256; do
  curl --fail --user "$GITEA_USER:$GITEA_TOKEN" --upload-file "$f" \
    "https://git.example.com/api/packages/$OWNER/generic/debian-12/$VERSION/$f"
done
```

`fingerprint.sha256` may contain the bare hex digest or `sha256sum` output.
The fingerprint isn't checked by teastream (that would mean downloading the
whole disk), but Incus verifies it when it downloads the image.

### How images are described

Everything comes from `metadata.yaml`:

- `architecture` sets the product architecture.
- `properties.os`, `properties.release`, `properties.variant` and
  `properties.description` set the corresponding image properties.
- `properties.requirements.*` (e.g. `requirements.secureboot: "false"`) are
  passed on as image requirements.
- The version serial is `properties.serial` if it starts with `YYYYMMDD`,
  otherwise the Gitea package version if it does, otherwise
  `creation_date` (falling back to the package's upload date).

Aliases for each image (the newest version wins):

- `<package>`, and `<package>/<variant>` for non-default variants
- `<owner>/<package>` when serving more than one owner
- `<os>/<release>` and `<os>/<release>/<variant>` (lower-cased os; disable
  with `-os-aliases=false`)

Incus also adds the `<alias>/<arch>` form of each one automatically.

## Running

```bash
go build .
./teastream \
  -gitea-url https://git.example.com \
  -gitea-token "$GITEA_TOKEN" \
  -owners infra \
  -tls-cert cert.pem -tls-key key.pem
```

| Flag                | Environment                  | Default   | Description |
| ------------------- | ---------------------------- | --------- | ----------- |
| `-listen`           | `TEASTREAM_LISTEN`           | `:8443`   | listen address |
| `-tls-cert`/`-tls-key` | `TEASTREAM_TLS_CERT`/`_KEY` |          | serve HTTPS; plain HTTP if unset |
| `-gitea-url`        | `GITEA_URL`                  |           | Gitea base URL (required) |
| `-gitea-token`      | `GITEA_TOKEN`                |           | token with `read:package` scope; optional for public packages |
| `-owners`           | `TEASTREAM_OWNERS`           |           | comma-separated users/orgs (required) |
| `-package-filter`   | `TEASTREAM_PACKAGE_FILTER`   |           | regexp package names must match |
| `-refresh-interval` | `TEASTREAM_REFRESH_INTERVAL` | `5m`      | polling interval, `0` to disable |
| `-refresh-secret`   | `TEASTREAM_REFRESH_SECRET`   |           | secret for `POST /refresh` |
| `-redirect`         | `TEASTREAM_REDIRECT`         | `false`   | redirect downloads to Gitea instead of proxying (public packages only) |
| `-os-aliases`       | `TEASTREAM_OS_ALIASES`       | `true`    | add os/release aliases |
| `-debug`            | `TEASTREAM_DEBUG`            | `false`   | debug logging |

Or with the container image (a static binary on
`gcr.io/distroless/static-debian13:nonroot`, built for amd64 and arm64 by
CI and published to `ghcr.io/astr0n8t/teastream`):

```bash
docker run -p 8443:8443 -e GITEA_URL=https://git.example.com \
  -e GITEA_TOKEN=... -e TEASTREAM_OWNERS=infra ghcr.io/astr0n8t/teastream:main
```

## CI

`.github/workflows/build.yml` runs gofmt, `go vet` and the tests on every
push and pull request, builds linux/amd64 and linux/arm64 binaries (uploaded
as workflow artifacts), and builds the multi-arch image. The image is pushed
to GHCR for pushes to `main` (`:main`, `:sha-…`) and `v*` tags (`:1.2.3`,
`:1.2`); pull requests only build it.

Incus expects simplestreams remotes on HTTPS with a certificate it trusts, so
either pass a real certificate or put teastream behind a TLS-terminating
reverse proxy.

### Instant refresh

`POST /refresh` triggers a sync immediately, which is handy as a Gitea
webhook for package events. When `-refresh-secret` is set, send it as
`Authorization: Bearer <secret>` or `?secret=<secret>`.

## Using it from Incus

```bash
incus remote add gitea https://images.example.com:8443 --protocol=simplestreams --public
incus image list gitea:
incus launch gitea:debian-12 my-vm --vm
```

Incus caches the image list for a while, so new uploads can take a few
minutes to show up there even after teastream has picked them up.

## Endpoints

- `GET /streams/v1/index.json`, `GET /streams/v1/images.json`: simplestreams
- `GET /files/<sha256>/<filename>`: image files (proxied from Gitea)
- `POST /refresh`: trigger a sync
- `GET /healthz`: health check
