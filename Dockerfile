# syntax=docker/dockerfile:1
# raftkv ships as a static binary from a distroless base: no shell, no
# package manager, nothing to CVE-scan except the two binaries themselves.

FROM golang:1.23.4-alpine3.21 AS build

WORKDIR /src

# Copy the module definition first so the layer only changes when
# dependencies change (with zero third-party deps this stays frozen).
COPY go.mod ./

COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Pure Go, static binaries; no C toolchain is needed or wanted.
ENV CGO_ENABLED=0

RUN go build -trimpath -ldflags='-s -w' -o /out/raftkv-server ./cmd/raftkv-server \
    && go build -trimpath -ldflags='-s -w' -o /out/raftkv-client ./cmd/raftkv-client


FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/raftkv-server /raftkv-server
COPY --from=build /out/raftkv-client /raftkv-client

# The distroless nonroot tag already runs as nonroot; state it explicitly so
# the intent survives someone switching the base image.
USER nonroot:nonroot

EXPOSE 7000

ENTRYPOINT ["/raftkv-server"]
