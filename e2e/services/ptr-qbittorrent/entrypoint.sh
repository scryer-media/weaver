#!/bin/sh
set -eu

CONFIG_DIR="${QBITTORRENT_CONFIG_DIR:-/config}"
CONFIG_FILE="${CONFIG_DIR}/qBittorrent.conf"
CONFIG_PROFILE_DIR="${CONFIG_DIR}/qBittorrent/config"
CONFIG_PROFILE_FILE="${CONFIG_PROFILE_DIR}/qBittorrent.conf"
DOWNLOADS_DIR="${QBITTORRENT_DOWNLOADS_DIR:-/qbittorrent-downloads}"
LISTEN_PORT="${QBITTORRENT_LISTEN_PORT:-6881}"
BOOTSTRAP_PORT="${QBITTORRENT_BACKEND_PORT:-8081}"
PUBLIC_PORT="${QBITTORRENT_PUBLIC_PORT:-8080}"
PUBLIC_BIND="${QBITTORRENT_PUBLIC_BIND:-0.0.0.0}"
BOOTSTRAP_BIND="${QBITTORRENT_BOOTSTRAP_BIND:-127.0.0.1}"
WEBUI_USERNAME="${QBITTORRENT_USERNAME:-scryer}"
WEBUI_PASSWORD="${QBITTORRENT_PASSWORD:-scryer-pass}"
WEBUI_API_KEY="${QBITTORRENT_API_KEY:-}"
WEBUI_DOMAIN_LIST="${QBITTORRENT_WEBUI_DOMAIN_LIST:-localhost;127.0.0.1;qbittorrent;qbittorrent-seeder}"
# qBittorrent's host-header validation also enforces that the request's Host
# PORT equals WebUI\Port. Container-DNS callers hit :8080 (matches) so it stays
# enabled by default; host-metal reaches the WebUI via a dynamic published port
# (localhost:<hostport> != 8080), so native runs set this to false. ServerDomains
# does NOT gate the port check — only disabling host-header validation does.
WEBUI_HOST_HEADER_VALIDATION="${QBITTORRENT_WEBUI_HOST_HEADER_VALIDATION:-true}"
BOOTSTRAP_LOG="${QBITTORRENT_BOOTSTRAP_LOG:-/tmp/qbittorrent-bootstrap.log}"
# Peer-protocol knobs for the private-tracker rig. Defaults keep every existing
# suite unchanged: encryption allowed (libtorrent "enabled"), DHT/PEX/LSD off.
# QBITTORRENT_ENCRYPTION: allow|require|disable (or qBittorrent's own 0|1|2).
case "$(printf '%s' "${QBITTORRENT_ENCRYPTION:-allow}" | tr '[:upper:]' '[:lower:]')" in
  0|allow|enabled|prefer) ENCRYPTION_MODE=0 ;;
  1|require|required|forced) ENCRYPTION_MODE=1 ;;
  2|disable|disabled|off) ENCRYPTION_MODE=2 ;;
  *) echo "unknown QBITTORRENT_ENCRYPTION=${QBITTORRENT_ENCRYPTION}" >&2; exit 1 ;;
esac
bool_env() {
  case "$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')" in
    1|true|yes|on) echo true ;;
    *) echo false ;;
  esac
}
DHT_ENABLED="$(bool_env "${QBITTORRENT_DHT:-false}")"
PEX_ENABLED="$(bool_env "${QBITTORRENT_PEX:-false}")"
LSD_ENABLED="$(bool_env "${QBITTORRENT_LSD:-false}")"
# QBITTORRENT_BT_PROTOCOL: both|tcp|utp (default both, qBittorrent's own
# default). The rig pins tcp so its TCP peer-wire capture sees every peer.
case "$(printf '%s' "${QBITTORRENT_BT_PROTOCOL:-both}" | tr '[:upper:]' '[:lower:]')" in
  both) BT_PROTOCOL=Both ;;
  tcp) BT_PROTOCOL=TCP ;;
  utp) BT_PROTOCOL=UTP ;;
  *) echo "unknown QBITTORRENT_BT_PROTOCOL=${QBITTORRENT_BT_PROTOCOL}" >&2; exit 1 ;;
esac
# QBITTORRENT_RESOLVE_PEER_COUNTRIES: qBittorrent fetches a GeoIP database
# from the internet when this is on (its default). The rig turns it off.
RESOLVE_PEER_COUNTRIES="$(bool_env "${QBITTORRENT_RESOLVE_PEER_COUNTRIES:-true}")"
DEFAULT_WEBUI_USERNAME="scryer"
DEFAULT_WEBUI_PASSWORD="scryer-pass"
DEFAULT_WEBUI_PASSWORD_PBKDF2='@ByteArray(FBVuB4xpXOPxVUzCyoisCA==:1oODUCcJUamu46G1C580xwuRVrUEbBAueQUKqTSFFB2xsavQb1qQaZ/e3CY9wLgLx/p4QoeNg3vW7VPsB1jlbA==)'

mkdir -p "${CONFIG_DIR}" "${CONFIG_PROFILE_DIR}" "${DOWNLOADS_DIR}"

# Torrent queueing must stay OFF for the e2e fixtures. qBittorrent >= 5.x ships
# with the queueing system enabled by default (max_active_uploads=3,
# max_active_torrents=5, dont_count_slow_torrents=false; 4.6 shipped it off),
# and the seeder holds seven+ fixture torrents: with queueing on, only the
# first three seed and the rest sit in queuedUP forever, so any flow that pulls
# fixture #4+ stalls at 0% until the Playwright timeout.
write_bootstrap_config() {
  cat >"$1" <<EOF
[BitTorrent]
Session\Port=${LISTEN_PORT}
Session\DisableAutoTMMByDefault=false
Session\QueueingSystemEnabled=false
Session\DefaultSavePath=${DOWNLOADS_DIR}/
Session\TempPathEnabled=false
Session\LSDEnabled=${LSD_ENABLED}
Session\PeXEnabled=${PEX_ENABLED}
Session\DHTEnabled=${DHT_ENABLED}
Session\Encryption=${ENCRYPTION_MODE}
Session\BTProtocol=${BT_PROTOCOL}

[Preferences]
Connection\PortRangeMin=${LISTEN_PORT}
Downloads\SavePath=${DOWNLOADS_DIR}/
Downloads\TempPathEnabled=false
Bittorrent\DHT=${DHT_ENABLED}
Bittorrent\PeX=${PEX_ENABLED}
Bittorrent\LSD=${LSD_ENABLED}
Connection\ResolvePeerCountries=${RESOLVE_PEER_COUNTRIES}
WebUI\Address=${BOOTSTRAP_BIND}
WebUI\Port=${BOOTSTRAP_PORT}
WebUI\LocalHostAuth=false
WebUI\CSRFProtection=true
WebUI\HTTPS\Enabled=false
WebUI\AuthSubnetWhitelistEnabled=false
EOF
}

write_runtime_config() {
  cat >"$1" <<EOF
[BitTorrent]
Session\Port=${LISTEN_PORT}
Session\DisableAutoTMMByDefault=false
Session\QueueingSystemEnabled=false
Session\DefaultSavePath=${DOWNLOADS_DIR}/
Session\TempPathEnabled=false
Session\LSDEnabled=${LSD_ENABLED}
Session\PeXEnabled=${PEX_ENABLED}
Session\DHTEnabled=${DHT_ENABLED}
Session\Encryption=${ENCRYPTION_MODE}
Session\BTProtocol=${BT_PROTOCOL}

[Preferences]
Connection\PortRangeMin=${LISTEN_PORT}
Downloads\SavePath=${DOWNLOADS_DIR}/
Downloads\TempPathEnabled=false
Bittorrent\DHT=${DHT_ENABLED}
Bittorrent\PeX=${PEX_ENABLED}
Bittorrent\LSD=${LSD_ENABLED}
Connection\ResolvePeerCountries=${RESOLVE_PEER_COUNTRIES}
WebUI\Address=${PUBLIC_BIND}
WebUI\Port=${PUBLIC_PORT}
WebUI\LocalHostAuth=true
WebUI\CSRFProtection=true
WebUI\HostHeaderValidation=${WEBUI_HOST_HEADER_VALIDATION}
WebUI\HTTPS\Enabled=false
WebUI\AuthSubnetWhitelistEnabled=false
WebUI\ServerDomains="${WEBUI_DOMAIN_LIST}"
WebUI\Username=${WEBUI_USERNAME}
WebUI\Password_PBKDF2="${DEFAULT_WEBUI_PASSWORD_PBKDF2}"
EOF

  if [ -n "${WEBUI_API_KEY}" ]; then
    printf 'WebUI\\APIKey=%s\n' "${WEBUI_API_KEY}" >>"$1"
  fi
}

write_bootstrap_config "${CONFIG_FILE}"
write_bootstrap_config "${CONFIG_PROFILE_FILE}"

wait_for_webui() {
  webui_url="$1"
  attempts=0
  while [ "${attempts}" -lt 60 ]; do
    if curl -fsS "${webui_url}/api/v2/app/webapiVersion" >/dev/null 2>&1; then
      return 0
    fi
    attempts=$((attempts + 1))
    sleep 1
  done
  return 1
}

bootstrap_qbittorrent() {
  bootstrap_url="http://${BOOTSTRAP_BIND}:${BOOTSTRAP_PORT}"
  qbittorrent-nox --profile="${CONFIG_DIR}" --webui-port="${BOOTSTRAP_PORT}" >"${BOOTSTRAP_LOG}" 2>&1 &
  BOOTSTRAP_PID=$!

  if ! wait_for_webui "${bootstrap_url}"; then
    cat "${BOOTSTRAP_LOG}" >&2 || true
    return 1
  fi

  payload=$(cat <<EOF
{"web_ui_username":"${WEBUI_USERNAME}","web_ui_password":"${WEBUI_PASSWORD}","web_ui_address":"${PUBLIC_BIND}","web_ui_port":${PUBLIC_PORT},"bypass_local_auth":false,"web_ui_csrf_protection_enabled":true,"web_ui_host_header_validation_enabled":true,"web_ui_domain_list":"${WEBUI_DOMAIN_LIST}"}
EOF
)

  curl -fsS \
    -H "Referer: ${bootstrap_url}" \
    -H "Origin: ${bootstrap_url}" \
    --data-urlencode "json=${payload}" \
    "${bootstrap_url}/api/v2/app/setPreferences" >/dev/null

  curl -fsS \
    -X POST \
    -H "Referer: ${bootstrap_url}" \
    -H "Origin: ${bootstrap_url}" \
    "${bootstrap_url}/api/v2/app/shutdown" >/dev/null || true

  wait "${BOOTSTRAP_PID}"
}

if [ "${WEBUI_USERNAME}" = "${DEFAULT_WEBUI_USERNAME}" ] && [ "${WEBUI_PASSWORD}" = "${DEFAULT_WEBUI_PASSWORD}" ]; then
  write_runtime_config "${CONFIG_FILE}"
  write_runtime_config "${CONFIG_PROFILE_FILE}"
else
  write_bootstrap_config "${CONFIG_FILE}"
  write_bootstrap_config "${CONFIG_PROFILE_FILE}"
  bootstrap_qbittorrent
fi

qbittorrent-nox --profile="${CONFIG_DIR}" --webui-port="${PUBLIC_PORT}" &
QBIT_PID=$!

cleanup() {
  kill "${QBIT_PID}" 2>/dev/null || true
  wait "${QBIT_PID}" 2>/dev/null || true
}

trap cleanup INT TERM EXIT

wait "${QBIT_PID}"
