# Cross-compile on the build host; the final image only receives the binary.
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /teastream .

# Static distroless: no shell or package manager, just CA certificates,
# tzdata and a nonroot user.
FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /teastream /teastream
EXPOSE 8443
ENTRYPOINT ["/teastream"]
