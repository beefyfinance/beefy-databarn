#!/usr/bin/env bash
# Dev Containers feature: https://containers.dev/implementors/features/
# Into /usr/local/bin, at build time, as root (sudo is unavailable at runtime). uv installs the Python a project asks
# for (requires-python) itself, into ~/.local/share/uv/python, and caches into ~/.cache/uv: the home directory, kept
# across rebuilds (docker-compose.yml). UV_LINK_MODE=copy (containerEnv): the cache and the .venv volumes are different
# filesystems, where uv's default hard links can't go.
set -euo pipefail

VERSION="${VERSION:-0.13.10}"
case "$(uname -m)" in
  x86_64 | amd64) ARCH=x86_64 ;;
  aarch64 | arm64) ARCH=aarch64 ;;
  *) echo "uv feature: unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
ASSET="uv-${ARCH}-unknown-linux-gnu.tar.gz"
BASE="https://github.com/astral-sh/uv/releases/download/${VERSION}"
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

apt-get update
apt-get install -y --no-install-recommends ca-certificates curl
rm -rf /var/lib/apt/lists/*

curl -fsSL --connect-timeout 10 --max-time 300 --retry 3 -o "${WORK}/${ASSET}" "${BASE}/${ASSET}"
curl -fsSL --connect-timeout 10 --max-time 60 --retry 3 -o "${WORK}/${ASSET}.sha256" "${BASE}/${ASSET}.sha256"
(cd "${WORK}" && sha256sum -c "${ASSET}.sha256")
tar -xzf "${WORK}/${ASSET}" -C "${WORK}"
install -m 0755 "${WORK}/uv-${ARCH}-unknown-linux-gnu/uv" "${WORK}/uv-${ARCH}-unknown-linux-gnu/uvx" /usr/local/bin/

installed="$(uv --version)"
if [[ "${installed}" != "uv ${VERSION}"* ]]; then
  echo "uv feature: installed ${installed}, not ${VERSION}" >&2
  exit 1
fi
echo "${installed} installed at /usr/local/bin/uv"
