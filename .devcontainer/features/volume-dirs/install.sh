#!/usr/bin/env bash
# Dev Containers feature: https://containers.dev/implementors/features/
# As ../js-dependencies does for /workspace/node_modules: Docker gives a new volume the owner and mode of the image's
# directory at its mount point, even under the workspace's bind mount (root's, were there none). An owner alone isn't
# enough: updateRemoteUserUID later gives the remote user the host's UID and chowns only its home directory, and
# nothing can chown at runtime (no sudo, no-new-privileges, cap_drop ALL). So each is 1777, as /tmp.
set -euo pipefail

USERNAME="${_REMOTE_USER:-node}"
GROUP="$(id -gn "${USERNAME}")"

IFS=',' read -ra dirs <<< "${PATHS:-}"
for dir in "${dirs[@]}"; do
  dir="$(echo "${dir}" | xargs)"
  [[ -n "${dir}" ]] || continue
  install -d -m 1777 -o "${USERNAME}" -g "${GROUP}" "${dir}"
  echo "volume-dirs feature: ${dir} writable by any user"
done
