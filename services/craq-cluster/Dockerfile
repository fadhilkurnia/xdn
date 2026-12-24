# go-craq (CRAQ: Chain Replication with Apportioned Queries) for XDN cluster
# mode. github.com/despreston/go-craq.
#
# Topology: ONE coordinator per chain plus one node per replica. The
# coordinator runs alongside the node on ordinal 0; every other ordinal runs
# only a node, pointed at replica-0's coordinator. Nodes announce themselves
# to the coordinator and the chain is ordered by JOIN ORDER, so the
# entrypoint staggers each ordinal's start to make the chain come out in
# ordinal order (replica-0 = head ... replica-N-1 = tail). Without the
# stagger the chain order is a race and the drawn shape would not be
# reproducible.
#
# Writes enter at the coordinator, which hands them to the head; the head
# forward-propagates down the chain and the tail commits and
# back-propagates. Reads are served by ANY node: clean reads answer locally,
# dirty reads ask the TAIL for the latest committed version. That tail
# read traffic is the CRAQ-vs-plain-chain distinction.
#
# Transport is net/rpc over HTTP (transport/netrpc), storage is bbolt.
#
# Build: docker build -t xdn-craq-cluster:test services/craq-cluster/
FROM golang:1.22 AS build
RUN git clone --depth 1 https://github.com/despreston/go-craq /src
WORKDIR /src
RUN go mod download \
 && CGO_ENABLED=0 go build -o /out/coordinator ./cmd/coordinator \
 && CGO_ENABLED=0 go build -o /out/node        ./cmd/node

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/coordinator /usr/local/bin/craq-coordinator
COPY --from=build /out/node        /usr/local/bin/craq-node
COPY entrypoint.sh /xdn-entrypoint.sh
RUN chmod +x /xdn-entrypoint.sh
ENTRYPOINT ["/xdn-entrypoint.sh"]
