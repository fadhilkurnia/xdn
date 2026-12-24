# HTTP KV frontend for the couch-cluster reference service (see main.go).
# Stdlib only, so the build needs no module downloads.
# Build: docker build -t xdn-couch-http:test services/couch-http/
FROM golang:1.22 AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -o /frontend .

FROM alpine:3.20
COPY --from=build /frontend /frontend
ENTRYPOINT ["/frontend"]
