#!/usr/bin/env bash
set -euo pipefail

# Use one complete server installation on the Ubuntu runner. pg_config
# can point at a client-only installation when multiple versions coexist.
if (( EUID == 0 )); then
  echo 'initdb requires a non-root runner' >&2
  exit 1
fi
for bin in "$(pg_config --bindir)" /usr/lib/postgresql/*/bin; do
  if [[ -x "$bin/initdb" && -x "$bin/pg_ctl" && -x "$bin/postgres" ]]; then
    "$bin/postgres" --version
    echo "$bin" >> "$GITHUB_PATH"
    exit 0
  fi
done
echo 'PostgreSQL server binaries unavailable on runner' >&2
exit 1
