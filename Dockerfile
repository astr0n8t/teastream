FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /teastream .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /teastream /teastream
EXPOSE 8443
ENTRYPOINT ["/teastream"]
