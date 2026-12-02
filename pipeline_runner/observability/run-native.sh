#!/usr/bin/env bash
set -euo pipefail
umask 077

here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
state="${X5_NATIVE_STATE:-${XDG_STATE_HOME:-$HOME/.local/state}/x5-observability}"
root="${X5_OBS_ROOT:-$(dirname "$(dirname "$here")")/.x5-observability}"
batch_workspace="${X5_BATCH_WORKSPACE:-$root}"
batch_workspace="${batch_workspace%/}"

private_dir() {
  local path="$1"
  if [[ "$path" != /* || -L "$path" ]]; then
    printf 'Expected an absolute path that is not a symlink: %s\n' "$path" >&2
    exit 1
  fi
  mkdir -p -m 0700 -- "$path"
  if [[ "$(stat -c '%a:%u' -- "$path")" != "700:$(id -u)" ]]; then
    printf 'Expected a directory owned by you with mode 0700: %s\n' "$path" >&2
    exit 1
  fi
}

case "${1:-}" in
  loki)
    private_dir "$state"
    export X5_LOKI_DATA_DIR="$state/loki-data"
    private_dir "$X5_LOKI_DATA_DIR"
    exec loki -config.file="$here/loki.yaml" -config.expand-env=true
    ;;
  alloy)
    private_dir "$state"
    private_dir "$root"
    private_dir "$root/loki"
    if [[ "$batch_workspace" != "$root" ]]; then
      if [[ "$batch_workspace" != /* || -L "$batch_workspace" || ! -d "$batch_workspace" ||
            "$(stat -c '%u' -- "$batch_workspace")" != "$(id -u)" ]]; then
        printf 'Expected an absolute workspace directory owned by you: %s\n' "$batch_workspace" >&2
        exit 1
      fi
    fi
    private_dir "$state/alloy"
    export X5_OBS_ROOT="$root"
    export X5_BATCH_WORKSPACE="$batch_workspace"
    exec alloy run --disable-reporting --server.http.listen-addr=127.0.0.1:12345 \
      --storage.path="$state/alloy" "$here/config.alloy"
    ;;
  grafana)
    : "${GRAFANA_HOME:?Set GRAFANA_HOME to the absolute path of the unpacked Grafana distribution}"
    private_dir "$state"
    private_dir "$state/grafana-data"
    private_dir "$state/grafana-data/plugins"
    for path in provisioning provisioning/datasources provisioning/dashboards provisioning/plugins; do
      private_dir "$state/$path"
    done
    for path in "$state/provisioning/datasources/x5.yaml" "$state/provisioning/dashboards/x5.yaml"; do
      if [[ -L "$path" ]]; then
        printf 'Refusing to overwrite a symlink: %s\n' "$path" >&2
        exit 1
      fi
    done
    install -m 0600 -- "$here/datasource.yaml" "$state/provisioning/datasources/x5.yaml"
    install -m 0600 -- "$here/dashboards.yaml" "$state/provisioning/dashboards/x5.yaml"
    password_file="$state/grafana-admin-password"
    if [[ -L "$password_file" || ! -f "$password_file" || ! -s "$password_file" ||
          "$(stat -c '%a:%u' -- "$password_file")" != "600:$(id -u)" ]]; then
      printf 'Create a nonempty password file owned by you with mode 0600: %s\n' "$password_file" >&2
      exit 1
    fi
    export GF_SECURITY_ADMIN_PASSWORD='$__file{'"$password_file"'}'
    export GF_PATHS_DATA="$state/grafana-data"
    export GF_PATHS_PLUGINS="$state/grafana-data/plugins"
    export GF_PATHS_PROVISIONING="$state/provisioning"
    export X5_DASHBOARD_DIR="$here/dashboards"
    exec "$GRAFANA_HOME/bin/grafana" server --homepath "$GRAFANA_HOME" --config "$here/grafana.ini"
    ;;
  *)
    printf 'Usage: bash %s {loki|alloy|grafana}\n' "$0" >&2
    exit 2
    ;;
esac
