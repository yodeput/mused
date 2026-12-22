#!/bin/sh
# Cross-platform POSIX installer for mused (Linux / macOS).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh -s -- --canary
#   curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh -s -- --version v0.1.0

set -eu

REPO="yodeput/mused"
GITHUB_API_BASE="https://api.github.com/repos/${REPO}"
CANARY_SPEC="git+https://github.com/${REPO}@main"
UV_INSTALL_URL="https://astral.sh/uv/install.sh"
USER_AGENT="mused-installer"

CANARY=0
VERSION_TAG=""
DRY_RUN=0
ASSUME_YES=0
TMP_DIR=""
WHEEL_NAME=""
WHEEL_URL=""
CHECKSUMS_URL=""
RELEASE_TAG=""

log() {
    printf '%s\n' "$*"
}

err() {
    printf 'Error: %s\n' "$*" >&2
}

die() {
    err "$*"
    exit 1
}

cleanup() {
    if [ -n "${TMP_DIR:-}" ] && [ -d "$TMP_DIR" ]; then
        rm -rf "$TMP_DIR"
    fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

usage() {
    cat <<EOF
mused installer (Linux / macOS)

Usage:
  install.sh [OPTIONS]

Options:
  --canary           Install latest development build from main (${CANARY_SPEC})
  --version <tag>    Install a specific GitHub Release tag (for example: v0.1.0)
  --dry-run          Print planned installation steps without modifying the system
  -y, --yes          Accept the unofficial Meta AI / Muse disclaimer without prompting
  -h, --help         Show this help message and exit

Environment variables:
  GITHUB_TOKEN            Optional GitHub token sent only to GitHub API requests
  MUSED_ACCEPT_DISCLAIMER Set to 1 to accept the disclaimer non-interactively
EOF
}

print_banner() {
    cat <<'EOF'
███    ███ ██    ██ ███████ ███████ ██████  
████  ████ ██    ██ ██      ██      ██   ██ 
██ ████ ██ ██    ██ ███████ █████   ██   ██ 
██  ██  ██ ██    ██      ██ ██      ██   ██ 
██      ██  ██████  ███████ ███████ ██████  
EOF
}

print_disclaimer() {
    print_banner
    log ""
    cat <<'EOF'
DISCLAIMER:
mused is an unofficial, independent open-source project and is NOT affiliated
with, endorsed by, or officially supported by Meta AI or muse.ai.
It uses Muse's unversioned web protocol with your own authenticated session
cookies. Using unofficial third-party tools may violate Meta AI / muse.ai
terms of service and could result in account restriction or banning.
Use entirely at your own risk.
EOF
}

is_truthy() {
    _val="$(printf '%s' "${1:-}" | tr 'A-Z' 'a-z' | tr -d '[:space:]')"
    case "$_val" in
        1|true|yes|y) return 0 ;;
        *) return 1 ;;
    esac
}

confirm_disclaimer() {
    print_disclaimer
    log ""

    if [ "$ASSUME_YES" -eq 1 ] || is_truthy "${MUSED_ACCEPT_DISCLAIMER:-}"; then
        log "Disclaimer accepted."
        return 0
    fi

    _reply=""
    if [ -t 0 ]; then
        printf '%s' "Do you understand and agree to continue? [y/N]: "
        IFS= read -r _reply || _reply=""
    elif { [ -t 1 ] || [ -t 2 ]; } && ( : </dev/tty ) 2>/dev/null; then
        printf '%s' "Do you understand and agree to continue? [y/N]: " >/dev/tty
        IFS= read -r _reply </dev/tty || _reply=""
    else
        IFS= read -r _reply || _reply=""
    fi

    _reply="$(printf '%s' "$_reply" | tr 'A-Z' 'a-z' | tr -d '[:space:]')"
    case "$_reply" in
        y|yes)
            return 0
            ;;
        *)
            die "Installation aborted. You must agree to the disclaimer to continue (for non-interactive installs, pass --yes or set MUSED_ACCEPT_DISCLAIMER=1)."
            ;;
    esac
}

parse_args() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            --canary)
                CANARY=1
                shift
                ;;
            --version)
                if [ "$#" -lt 2 ] || [ -z "${2:-}" ]; then
                    err "Option --version requires a release tag argument (for example: --version v0.1.0)."
                    exit 2
                fi
                VERSION_TAG="$2"
                shift 2
                ;;
            --version=*)
                VERSION_TAG="${1#--version=}"
                if [ -z "$VERSION_TAG" ]; then
                    err "Option --version requires a non-empty release tag argument."
                    exit 2
                fi
                shift
                ;;
            --dry-run)
                DRY_RUN=1
                shift
                ;;
            -y|--yes)
                ASSUME_YES=1
                shift
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            *)
                err "Unknown option: $1"
                err "Run with --help to see supported options."
                exit 2
                ;;
        esac
    done

    if [ "$CANARY" -eq 1 ] && [ -n "$VERSION_TAG" ]; then
        err "Options --canary and --version cannot be used together."
        exit 2
    fi

    if [ -n "$VERSION_TAG" ]; then
        case "$VERSION_TAG" in
            *[!A-Za-z0-9._+-]*)
                err "Invalid release tag: ${VERSION_TAG}"
                exit 2
                ;;
        esac
    fi
}

prepend_uv_paths() {
    if [ -n "${HOME:-}" ]; then
        for _uv_dir in "$HOME/.local/bin" "$HOME/.cargo/bin"; do
            if [ -d "$_uv_dir" ]; then
                case ":$PATH:" in
                    *":$_uv_dir:"*) ;;
                    *) PATH="$_uv_dir:$PATH" ;;
                esac
            fi
        done
        export PATH
    fi
}

detect_downloader() {
    if command -v curl >/dev/null 2>&1; then
        printf '%s' "curl"
    elif command -v wget >/dev/null 2>&1; then
        printf '%s' "wget"
    else
        die "Neither curl nor wget was found on PATH. Install curl or wget and retry."
    fi
}

ensure_temp_dir() {
    if [ -z "$TMP_DIR" ]; then
        _tmp_base="${TMPDIR:-/tmp}"
        _tmp_base="${_tmp_base%/}"
        TMP_DIR="$(mktemp -d "${_tmp_base}/mused-install.XXXXXX")"
    fi
}

trim_token() {
    printf '%s' "${1:-}" | tr -d '\r\n' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//'
}

# Write a 0600 curl config file holding the Authorization header so the token
# never appears on any command line (visible to other local users via ps).
# Prints the config file path on stdout.
write_curl_auth_config() {
    _cfg_token="$1"
    case "$_cfg_token" in
        *[!A-Za-z0-9._~+/=-]*)
            die "GITHUB_TOKEN contains unsupported characters; refusing to use it."
            ;;
    esac
    ensure_temp_dir
    _cfg_file="${TMP_DIR}/curl-auth.$$.cfg"
    (
        umask 077
        : > "$_cfg_file"
    ) || die "Failed to create temporary curl config file."
    chmod 600 "$_cfg_file" 2>/dev/null || true
    printf 'header = "Authorization: Bearer %s"\n' "$_cfg_token" > "$_cfg_file" \
        || die "Failed to write temporary curl config file."
    printf '%s' "$_cfg_file"
}

# Fetch GitHub API JSON to a destination file. Sends GITHUB_TOKEN only here.
# Prints HTTP status code on stdout.
fetch_github_api() {
    _api_url="$1"
    _dest_file="$2"
    _dl="$(detect_downloader)"
    _token="$(trim_token "${GITHUB_TOKEN:-}")"

    if [ "$_dl" = "curl" ]; then
        if [ -n "$_token" ]; then
            _curl_cfg="$(write_curl_auth_config "$_token")" || exit 1
            _status="$(curl -sS -L \
                -K "$_curl_cfg" \
                -H "Accept: application/vnd.github+json" \
                -H "X-GitHub-Api-Version: 2022-11-28" \
                -H "User-Agent: ${USER_AGENT}" \
                -o "$_dest_file" \
                -w '%{http_code}' \
                "$_api_url")" || { rm -f "$_curl_cfg"; die "Failed to reach GitHub API at ${_api_url}."; }
            rm -f "$_curl_cfg"
        else
            _status="$(curl -sS -L \
                -H "Accept: application/vnd.github+json" \
                -H "X-GitHub-Api-Version: 2022-11-28" \
                -H "User-Agent: ${USER_AGENT}" \
                -o "$_dest_file" \
                -w '%{http_code}' \
                "$_api_url")" || die "Failed to reach GitHub API at ${_api_url}."
        fi
        printf '%s' "$_status"
        return 0
    fi

    # wget fallback. --max-redirect=0 guarantees custom headers (including the
    # optional Authorization header) are never forwarded across redirects.
    if [ -n "$_token" ]; then
        if wget -q \
            --max-redirect=0 \
            --header="Accept: application/vnd.github+json" \
            --header="X-GitHub-Api-Version: 2022-11-28" \
            --header="User-Agent: ${USER_AGENT}" \
            --header="Authorization: Bearer ${_token}" \
            -O "$_dest_file" \
            "$_api_url"; then
            printf '%s' "200"
        else
            printf '%s' "404"
        fi
    else
        if wget -q \
            --max-redirect=0 \
            --header="Accept: application/vnd.github+json" \
            --header="X-GitHub-Api-Version: 2022-11-28" \
            --header="User-Agent: ${USER_AGENT}" \
            -O "$_dest_file" \
            "$_api_url"; then
            printf '%s' "200"
        else
            printf '%s' "404"
        fi
    fi
}

# Download public file (release assets, SHA256SUMS.txt, uv installer).
# Never sends GITHUB_TOKEN so redirected object-storage downloads succeed cleanly.
# Pass "1" as the optional 3rd argument to show a 0%..100% progress bar.
download_file() {
    _url="$1"
    _dest="$2"
    _show_progress="${3:-0}"
    _dl="$(detect_downloader)"

    if [ "$_dl" = "curl" ]; then
        if [ "$_show_progress" -eq 1 ] && { [ -t 1 ] || [ -t 2 ]; }; then
            curl -fL --progress-bar -H "User-Agent: ${USER_AGENT}" -o "$_dest" "$_url" \
                || die "Failed to download ${_url}."
        else
            curl -fsSL -H "User-Agent: ${USER_AGENT}" -o "$_dest" "$_url" \
                || die "Failed to download ${_url}."
            if [ "$_show_progress" -eq 1 ]; then
                log "Download progress: [########################] 100%"
            fi
        fi
    else
        if [ "$_show_progress" -eq 1 ] && { [ -t 1 ] || [ -t 2 ]; }; then
            wget --progress=bar:force --header="User-Agent: ${USER_AGENT}" -O "$_dest" "$_url" \
                || die "Failed to download ${_url}."
        else
            wget -q --header="User-Agent: ${USER_AGENT}" -O "$_dest" "$_url" \
                || die "Failed to download ${_url}."
            if [ "$_show_progress" -eq 1 ]; then
                log "Download progress: [########################] 100%"
            fi
        fi
    fi
}

ensure_uv() {
    prepend_uv_paths
    if command -v uv >/dev/null 2>&1; then
        return 0
    fi

    log "uv not found on PATH. Installing uv from ${UV_INSTALL_URL}..."
    ensure_temp_dir
    _uv_script="${TMP_DIR}/uv-install.sh"
    download_file "$UV_INSTALL_URL" "$_uv_script"
    sh "$_uv_script" || die "Failed to install uv from ${UV_INSTALL_URL}."

    prepend_uv_paths
    if ! command -v uv >/dev/null 2>&1; then
        die "uv installation completed, but uv was not found on PATH. Add \$HOME/.local/bin to PATH and retry."
    fi
}

extract_release_assets() {
    _json_file="$1"
    RELEASE_TAG=""
    WHEEL_NAME=""
    WHEEL_URL=""
    CHECKSUMS_URL=""
    _fallback_name=""
    _fallback_url=""

    if command -v python3 >/dev/null 2>&1; then
        _parsed="$(python3 - "$_json_file" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    payload = json.load(fh)

if not isinstance(payload, dict):
    sys.exit(1)

tag = str(payload.get("tag_name") or "").strip()
wheel_name = ""
wheel_url = ""
fallback_name = ""
fallback_url = ""
sums_url = ""

for asset in payload.get("assets") or []:
    if not isinstance(asset, dict):
        continue
    name = str(asset.get("name") or "").strip()
    url = str(asset.get("browser_download_url") or "").strip()
    if not name or not url:
        continue
    if name == "SHA256SUMS.txt":
        sums_url = url
    elif name.endswith(".whl"):
        if "mused" in name.lower() and not wheel_name:
            wheel_name = name
            wheel_url = url
        elif not fallback_name:
            fallback_name = name
            fallback_url = url

if not wheel_name and fallback_name:
    wheel_name = fallback_name
    wheel_url = fallback_url

print(f"TAG\t{tag}")
print(f"WHEEL_NAME\t{wheel_name}")
print(f"WHEEL_URL\t{wheel_url}")
print(f"CHECKSUMS_URL\t{sums_url}")
PY
        )" || die "Failed to parse GitHub release metadata JSON."

        _old_ifs="$IFS"
        IFS='	'
        while read -r _key _val; do
            case "$_key" in
                TAG) RELEASE_TAG="$_val" ;;
                WHEEL_NAME) WHEEL_NAME="$_val" ;;
                WHEEL_URL) WHEEL_URL="$_val" ;;
                CHECKSUMS_URL) CHECKSUMS_URL="$_val" ;;
            esac
        done <<EOF
$_parsed
EOF
        IFS="$_old_ifs"
        return 0
    fi

    # Pure POSIX fallback when python3 is unavailable.
    _flat="$(tr '\n\r' '  ' < "$_json_file")"
    RELEASE_TAG="$(printf '%s\n' "$_flat" | awk '{
        if (match($0, /"tag_name"[ \t]*:[ \t]*"[^"]+"/)) {
            m = substr($0, RSTART, RLENGTH)
            sub(/^"tag_name"[ \t]*:[ \t]*"/, "", m)
            sub(/"$/, "", m)
            print m
        }
    }')"

    _urls="$(printf '%s\n' "$_flat" | awk '{
        s = $0
        while (match(s, /"browser_download_url"[ \t]*:[ \t]*"[^"]+"/)) {
            m = substr(s, RSTART, RLENGTH)
            sub(/^"browser_download_url"[ \t]*:[ \t]*"/, "", m)
            sub(/"$/, "", m)
            print m
            s = substr(s, RSTART + RLENGTH)
        }
    }')"

    while IFS= read -r _u; do
        [ -n "$_u" ] || continue
        _base="${_u##*/}"
        if [ "$_base" = "SHA256SUMS.txt" ]; then
            CHECKSUMS_URL="$_u"
        else
            case "$_base" in
                *.whl)
                    _lower_base="$(printf '%s' "$_base" | tr 'A-Z' 'a-z')"
                    case "$_lower_base" in
                        *mused*)
                            if [ -z "$WHEEL_URL" ]; then
                                WHEEL_NAME="$_base"
                                WHEEL_URL="$_u"
                            fi
                            ;;
                        *)
                            if [ -z "$_fallback_url" ]; then
                                _fallback_name="$_base"
                                _fallback_url="$_u"
                            fi
                            ;;
                    esac
                    ;;
            esac
        fi
    done <<EOF
$_urls
EOF

    if [ -z "$WHEEL_URL" ] && [ -n "$_fallback_url" ]; then
        WHEEL_NAME="$_fallback_name"
        WHEEL_URL="$_fallback_url"
    fi
}

validate_wheel_filename() {
    _name="$1"
    if [ -z "$_name" ] || [ "$_name" = "." ] || [ "$_name" = ".." ]; then
        die "Refusing unsafe release asset filename: ${_name}"
    fi
    case "$_name" in
        */*|*\\*)
            die "Refusing unsafe release asset filename: ${_name}"
            ;;
    esac
}

lookup_expected_sha256() {
    _sums_file="$1"
    _target_name="$2"

    tr -d '\r' < "$_sums_file" | awk -v target="$_target_name" '
        /^[ \t]*$/ || /^[ \t]*#/ { next }
        {
            line = $0
            sub(/^[ \t]+/, "", line)
            sub(/[ \t]+$/, "", line)
            if (match(line, /^[0-9A-Fa-f]+[ \t]+\*?/)) {
                digest = line
                sub(/[ \t]+.*$/, "", digest)
                if (length(digest) != 64) {
                    next
                }
                rest = substr(line, RLENGTH + 1)
                sub(/^[ \t]+/, "", rest)
                sub(/[ \t]+$/, "", rest)
                if (rest == target) {
                    exact = digest
                    exit 0
                }
                gsub(/\\/, "/", rest)
                n = split(rest, parts, "/")
                if (parts[n] == target) {
                    base_count++
                    base_digest = digest
                }
            }
        }
        END {
            if (exact != "") {
                print tolower(exact)
            } else if (base_count == 1) {
                print tolower(base_digest)
            }
        }
    '
}

compute_sha256() {
    _file="$1"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$_file" | awk '{print tolower($1)}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$_file" | awk '{print tolower($1)}'
    else
        die "Neither sha256sum nor shasum was found on PATH; cannot verify wheel SHA256."
    fi
}

verify_wheel_sha256() {
    _wheel_file="$1"
    _sums_file="$2"
    _target_name="$3"

    _expected="$(lookup_expected_sha256 "$_sums_file" "$_target_name")"
    if [ -z "$_expected" ]; then
        rm -f "$_wheel_file"
        die "Checksum entry for ${_target_name} was not found in SHA256SUMS.txt. Aborting installation."
    fi

    case "$_expected" in
        *[!0-9a-f]*)
            rm -f "$_wheel_file"
            die "Invalid SHA256 checksum in SHA256SUMS.txt for ${_target_name}."
            ;;
    esac
    if [ "${#_expected}" -ne 64 ]; then
        rm -f "$_wheel_file"
        die "Invalid SHA256 checksum length in SHA256SUMS.txt for ${_target_name}."
    fi

    _actual="$(compute_sha256 "$_wheel_file")"
    if [ "$_actual" != "$_expected" ]; then
        rm -f "$_wheel_file"
        die "SHA256 mismatch for ${_target_name}: expected ${_expected}, got ${_actual}. Deleted downloaded wheel and aborted."
    fi

    log "Verified SHA256 for ${_target_name}: ${_actual}"
}

run_dry_run() {
    prepend_uv_paths
    print_disclaimer
    log ""
    log "Dry run enabled. No files will be downloaded or installed."
    if [ "$ASSUME_YES" -eq 1 ] || is_truthy "${MUSED_ACCEPT_DISCLAIMER:-}"; then
        log "Step 0: Disclaimer pre-accepted via --yes / MUSED_ACCEPT_DISCLAIMER"
    else
        log "Step 0: Prompt user to accept the disclaimer before installing"
    fi
    if command -v uv >/dev/null 2>&1; then
        log "Step 1: Use existing uv at $(command -v uv)"
    else
        log "Step 1: Install uv from ${UV_INSTALL_URL}"
    fi

    if [ "$CANARY" -eq 1 ]; then
        log "Step 2: Install canary build via:"
        log "  uv tool install --force ${CANARY_SPEC}"
        return 0
    fi

    if [ -n "$VERSION_TAG" ]; then
        _planned_api="${GITHUB_API_BASE}/releases/tags/${VERSION_TAG}"
    else
        _planned_api="${GITHUB_API_BASE}/releases/latest"
    fi

    log "Step 2: Fetch release metadata from ${_planned_api}"
    log "Step 3: Download release .whl and SHA256SUMS.txt to a temporary directory"
    log "Step 4: Verify wheel SHA256 checksum against SHA256SUMS.txt"
    log "Step 5: Run: uv tool install --force <downloaded-wheel.whl>"
}

install_canary() {
    ensure_uv
    log "Installing mused canary from ${CANARY_SPEC}..."
    uv tool install --force "$CANARY_SPEC"
}

install_release() {
    ensure_uv
    ensure_temp_dir

    _release_json="${TMP_DIR}/release.json"
    if [ -n "$VERSION_TAG" ]; then
        _api_url="${GITHUB_API_BASE}/releases/tags/${VERSION_TAG}"
        log "Fetching GitHub Release metadata for tag ${VERSION_TAG}..."
        _status="$(fetch_github_api "$_api_url" "$_release_json")"
        if [ "$_status" = "404" ]; then
            case "$VERSION_TAG" in
                v*|V*) ;;
                *)
                    _alt_tag="v${VERSION_TAG}"
                    _alt_url="${GITHUB_API_BASE}/releases/tags/${_alt_tag}"
                    _alt_status="$(fetch_github_api "$_alt_url" "$_release_json")"
                    if [ "$_alt_status" -ge 200 ] 2>/dev/null && [ "$_alt_status" -lt 300 ] 2>/dev/null; then
                        _status="$_alt_status"
                        _api_url="$_alt_url"
                    fi
                    ;;
            esac
        fi
    else
        _api_url="${GITHUB_API_BASE}/releases/latest"
        log "Fetching latest GitHub Release metadata for ${REPO}..."
        _status="$(fetch_github_api "$_api_url" "$_release_json")"
    fi

    if [ "$_status" = "403" ] || [ "$_status" = "429" ]; then
        die "GitHub API request failed with HTTP ${_status} for ${_api_url}. Set GITHUB_TOKEN and retry."
    fi
    if [ "$_status" = "404" ]; then
        die "GitHub release not found (HTTP 404): ${_api_url}"
    fi
    if ! [ "$_status" -ge 200 ] 2>/dev/null || ! [ "$_status" -lt 300 ] 2>/dev/null; then
        die "GitHub API request failed with HTTP ${_status} for ${_api_url}"
    fi

    extract_release_assets "$_release_json"
    if [ -z "$WHEEL_NAME" ] || [ -z "$WHEEL_URL" ] || [ -z "$CHECKSUMS_URL" ]; then
        die "Release ${RELEASE_TAG:-$VERSION_TAG} is missing a wheel (.whl) or SHA256SUMS.txt asset; refusing unverified installation."
    fi

    validate_wheel_filename "$WHEEL_NAME"

    _sums_file="${TMP_DIR}/SHA256SUMS.txt"
    _wheel_file="${TMP_DIR}/${WHEEL_NAME}"

    log "Downloading SHA256SUMS.txt..."
    download_file "$CHECKSUMS_URL" "$_sums_file"

    log "Downloading ${WHEEL_NAME}..."
    download_file "$WHEEL_URL" "$_wheel_file" 1

    verify_wheel_sha256 "$_wheel_file" "$_sums_file" "$WHEEL_NAME"

    log "Installing ${WHEEL_NAME} with uv..."
    uv tool install --force "$_wheel_file"
}

main() {
    parse_args "$@"

    if [ "$DRY_RUN" -eq 1 ]; then
        run_dry_run
        return 0
    fi

    confirm_disclaimer

    if [ "$CANARY" -eq 1 ]; then
        install_canary
    else
        install_release
    fi

    prepend_uv_paths
    log "mused installation complete."
    if ! command -v mused >/dev/null 2>&1; then
        log "Note: mused is not yet on your current PATH. Restart your shell or run 'uv tool update-shell'."
    fi
}

main "$@"
