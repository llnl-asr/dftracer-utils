#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Turn a plain Ubuntu into a machine like GitHub's: provision.sh <uid> <gid> of the user runner
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

# It makes the first user of the image.
cloud-init status --wait >/dev/null || true
uid="$1" gid="$2"
for user in $(awk -F: -v u="$uid" '$3 == u && $1 != "runner" {print $1}' /etc/passwd); do
  userdel --remove "$user" || true
done
getent group runner >/dev/null || groupadd --non-unique --gid "$gid" runner
id runner >/dev/null 2>&1 || useradd --create-home --shell /bin/bash --uid "$uid" --gid "$gid" runner
echo 'runner ALL=(ALL) NOPASSWD:ALL' >/etc/sudoers.d/runner

# The updates of Ubuntu start at boot and lock the packages that a job installs.
systemctl mask --now apt-daily.timer apt-daily-upgrade.timer apt-daily.service \
  apt-daily-upgrade.service unattended-upgrades.service
echo 'DPkg::Lock::Timeout "600";' >/etc/apt/apt.conf.d/99ci

# The machines live for one job, so dpkg need not wait for the disk at each file.
echo force-unsafe-io >/etc/dpkg/dpkg.cfg.d/ci
apt-get update
apt-get install -y build-essential ca-certificates ccache cmake curl gdb git jq lcov libsqlite3-dev \
  ninja-build pkg-config python3 sudo unzip xz-utils zlib1g-dev
if [[ "$(gcc -dumpversion | cut -d. -f1)" -lt 12 ]]; then
  apt-get install -y gcc-12 g++-12
else
  apt-get install -y clang-18 libopenmpi-dev openmpi-bin
fi

curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
export UV_PYTHON_INSTALL_DIR=/opt/python UV_TOOL_DIR=/opt/uv-tools UV_TOOL_BIN_DIR=/usr/local/bin
for version in 3.10 3.12; do
  uv python install "$version"
  prefix="$(dirname "$(dirname "$(readlink -f "$(uv python find --managed-python "$version")")")")"
  # A user may install into the Python of setup-python.
  rm -f "$prefix"/lib/python*/EXTERNALLY-MANAGED
  chown -R runner: "$prefix"
  ln -sfn "$prefix" "/opt/python-$version"
done
# The version of GitHub's image. The one of Ubuntu 22.04 cannot read the presets.
uv tool install --python 3.12 'cmake==3.31.6'

site=https://nodejs.org/dist/latest-v24.x
cd "$(mktemp -d)"
curl -fsSL "$site/SHASUMS256.txt" | grep -E " node-v[0-9.]+-linux-$(uname -m | sed 's/x86_64/x64/; s/aarch64/arm64/')\.tar\.xz$" >sum
node="$(awk '{print $2}' sum)"
curl -fsSLO "$site/$node"
sha256sum --check sum
tar -xJf "$node" -C /usr/local --strip-components=1 --no-same-owner
rm "$node" sum

install -d -o runner -g runner /home/runner/work/dftracer-utils

# The folders that Tart shares. LXD has its own way.
if [[ "$(uname -m)" == aarch64 ]]; then
  mkdir -p /mnt/shared
  echo 'com.apple.virtio-fs.automount /mnt/shared virtiofs defaults,nofail 0 0' >>/etc/fstab
  ln -sfn /mnt/shared /home/runner/shared
fi
