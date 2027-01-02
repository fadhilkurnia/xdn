#!/bin/bash
# Runs on every node: packages, docker, and a spare NVMe/SSD (if any) mounted at /tmp so all systems share one disk.
set -ex
export DEBIAN_FRONTEND=noninteractive
for i in 1 2 3 4 5; do sudo apt-get update -q && break; sleep 10; done
sudo -E apt-get install -y -q ca-certificates curl git rsync fuse3 libfuse3-dev libzstd-dev liblz4-dev pkg-config build-essential openjdk-21-jdk-headless ant sqlite3 python3 jq sysstat
if ! command -v docker; then curl -fsSL https://get.docker.com | sudo sh; fi
sudo groupadd -f docker; sudo usermod -aG docker "$USER"
sudo sed -i 's/#user_allow_other/user_allow_other/' /etc/fuse.conf
sudo update-alternatives --set java "$(ls -d /usr/lib/jvm/java-21*/bin/java | head -1)" || true
sudo update-alternatives --set javac "$(ls -d /usr/lib/jvm/java-21*/bin/javac | head -1)" || true
sudo sysctl -w net.ipv4.ip_local_port_range="1024 65000" net.ipv4.tcp_tw_reuse=1
# spare disk: a whole non-rotational disk with no partitions and no filesystem; NVMe first
if ! mountpoint -q /tmp; then
  for d in $(lsblk -dnro NAME,TYPE,ROTA | awk '$2=="disk" && $3=="0"{print $1}' | sort -r); do
    if [ "$(lsblk -nro NAME /dev/$d | wc -l)" = 1 ] && [ -z "$(sudo blkid /dev/$d)" ] && [ "$(lsblk -bdnro SIZE /dev/$d)" -gt 50000000000 ]; then
      sudo mkfs.ext4 -q -F /dev/$d; sudo mount -o noatime /dev/$d /tmp; sudo chmod 1777 /tmp; break
    fi
  done
  # single-disk nodes: use the unallocated rest of the system disk (CloudLab's own tool)
  if ! mountpoint -q /tmp && [ -x /usr/local/etc/emulab/mkextrafs.pl ]; then
    sudo /usr/local/etc/emulab/mkextrafs.pl -f /tmp && sudo chmod 1777 /tmp || true
  fi
fi
sudo docker pull -q fadhilkurnia/xdn-bookcatalog-nd
sudo apt-get remove -y -q unattended-upgrades || true
java -version; docker --version; uname -r; df /tmp | tail -1; ls /sys/kernel/btf/vmlinux; [ "$(df --output=avail -BG /tmp | tail -1 | tr -dc 0-9)" -ge 100 ]; echo NODE_READY
