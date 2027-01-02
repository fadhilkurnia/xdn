#!/bin/bash
# Runs on the driver node: builds xdn main (jar, CLI, all recorders) in /local/xdn.
set -ex
sudo mkdir -p /local /tmp/local
# the system partition can be small, so keep the build and results on the big disk
mountpoint -q /local || sudo mount --bind /tmp/local /local
sudo chown "$USER" /local
if ! command -v go; then curl -fsSL https://go.dev/dl/go1.23.4.linux-amd64.tar.gz | sudo tar -C /usr/local -xz; sudo ln -sf /usr/local/go/bin/go /usr/local/bin/go; fi
command -v cargo || { curl -fsSL https://sh.rustup.rs | sh -s -- -y -q; }
. "$HOME/.cargo/env" 2>/dev/null || true
sudo -E apt-get install -y -q clang llvm libbpf-dev libelf-dev zlib1g-dev linux-tools-common "linux-tools-$(uname -r)" || true
[ -d /local/xdn ] || git clone -q https://github.com/fadhilkurnia/xdn.git /local/xdn
cd /local/xdn; git checkout -q 9fb959c5
ant -q clean; ant -q jar
./bin/build_xdn_fuselog.sh; ./bin/build_xdn_bpflog.sh
(cd xdn-cli && CGO_ENABLED=0 go build -o /local/xdncli .)
go build -o /local/loadgen eval/get_latency_at_rate.go
ls -la jars bin/fuse* bin/bpflog*; echo BUILD_DONE
