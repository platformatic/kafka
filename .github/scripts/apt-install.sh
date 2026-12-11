#!/usr/bin/env bash
# Installs Ubuntu packages on GitHub hosted runners.
#
# Some ubuntu-26.04 runners boot with an empty /etc/apt/sources.list.d/ubuntu.sources
# (https://github.com/actions/runner-images/issues/15501): apt-get update then only reads
# packages.microsoft.com and every Ubuntu package has no installation candidate.
# When that happens, the Ubuntu sources are written again before installing.
set -euo pipefail

sources=/etc/apt/sources.list.d/ubuntu.sources

if [ ! -s "$sources" ]; then
  echo "::warning::$sources is empty, restoring the Ubuntu archive sources"

  . /etc/os-release

  case "$(dpkg --print-architecture)" in
    amd64 | i386)
      archive=http://archive.ubuntu.com/ubuntu/
      security=http://security.ubuntu.com/ubuntu/
      ;;
    *)
      archive=http://ports.ubuntu.com/ubuntu-ports/
      security=http://ports.ubuntu.com/ubuntu-ports/
      ;;
  esac

  sudo tee "$sources" > /dev/null <<SOURCES
Types: deb
URIs: $archive
Suites: $VERSION_CODENAME $VERSION_CODENAME-updates $VERSION_CODENAME-backports
Components: main universe restricted multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg

Types: deb
URIs: $security
Suites: $VERSION_CODENAME-security
Components: main universe restricted multiverse
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg
SOURCES
fi

sudo apt-get -o Acquire::Retries=3 update
sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 install -y "$@"
