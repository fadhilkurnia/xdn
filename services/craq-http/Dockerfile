# HTTP KV frontend for the craq-cluster reference service (see main.go).
# Built INSIDE a clone of go-craq so the shim compiles against the project's
# own go.mod and transport package instead of a pinned pseudo-version.
# Build: docker build -t xdn-craq-http:test services/craq-http/
FROM golang:1.22 AS build
RUN git clone --depth 1 https://github.com/despreston/go-craq /src
WORKDIR /src
RUN mkdir -p cmd/xdnshim
COPY main.go cmd/xdnshim/main.go
RUN go mod download && CGO_ENABLED=0 go build -o /frontend ./cmd/xdnshim

FROM alpine:3.20
COPY --from=build /frontend /frontend
ENTRYPOINT ["/frontend"]
