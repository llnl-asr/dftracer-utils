#!/bin/sh
# SPDX-License-Identifier: MIT
# Install a pinned sccache into a manylinux container; verifies the checksum.
set -eu
version=v0.18.0
name=sccache-$version-$(uname -m)-unknown-linux-musl
base=https://github.com/mozilla/sccache/releases/download/$version
cd "$(mktemp -d)"
# curl --retry skips odd HTTP codes such as 618 from the release host.
fetch() {
  for _ in 1 2 3 4 5; do
    curl -fsSL --retry 5 --retry-delay 2 --retry-connrefused -O "$1" && return 0
    sleep 5
  done
  return 1
}
fetch "$base/$name.tar.gz"
fetch "$base/$name.tar.gz.sha256"
echo "$(cut -d' ' -f1 "$name.tar.gz.sha256")  $name.tar.gz" | sha256sum -c -
tar xzf "$name.tar.gz"
install -m 0755 "$name/sccache" /usr/local/bin/sccache
sccache --version
