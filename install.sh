#!/bin/sh
# Cross-platform POSIX installer for mused (Linux / macOS).
# Installs the native prebuilt mused binary with SHA-256 verification.
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh -s -- --canary
#   curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh -s -- --version v0.2.0

set -eu

REPO="yodeput/mused"
DEFAULT_GITHUB_API_URL="https://api.github.com"
DEFAULT_RELEASES_BASE_URL="https://github.com/${REPO}/releases/download"
USER_AGENT="mused-installer"

CANARY=0
VERSION_TAG=""
DRY_RUN=0
ASSUME_YES=0
TMP_DIR=""
STAGED_BIN=""
TARGET_TRIPLE=""
INSTALL_DIR=""
ASSET_NAME=""
ASSET_URL=""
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
    if [ -n "${STAGED_BIN:-}" ] && [ -f "$STAGED_BIN" ]; then
        rm -f "$STAGED_BIN"
    fi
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
mused installer (Linux / macOS native binary)

Usage:
  install.sh [OPTIONS]

Options:
  --canary           Install latest canary pre-release build
  --version <tag>    Install a specific GitHub Release tag (for example: v0.2.0)
  --dry-run          Print planned installation steps without modifying the system
  -y, --yes          Accept the unofficial Meta AI / Muse disclaimer without prompting
  -h, --help         Show this help message and exit

Environment variables:
  GITHUB_TOKEN            Optional GitHub token sent only to GitHub API requests
  MUSED_ACCEPT_DISCLAIMER Set to 1 to accept the disclaimer non-interactively
  MUSED_INSTALL_DIR       Override installation directory (default: ~/.local/bin)
  MUSED_GITHUB_API_URL    Override GitHub API base URL (default: ${DEFAULT_GITHUB_API_URL})
  MUSED_RELEASES_BASE_URL Override release asset base URL (default: ${DEFAULT_RELEASES_BASE_URL})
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
                    err "Option --version requires a release tag argument (for example: --version v0.2.0)."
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

resolve_install_dir() {
    if [ -n "${MUSED_INSTALL_DIR:-}" ]; then
        INSTALL_DIR="${MUSED_INSTALL_DIR%/}"
    elif [ -n "${XDG_BIN_HOME:-}" ]; then
        INSTALL_DIR="${XDG_BIN_HOME%/}"
    elif [ -n "${HOME:-}" ]; then
        INSTALL_DIR="${HOME%/}/.local/bin"
    else
        die "Could not determine installation directory. Set MUSED_INSTALL_DIR or HOME."
    fi
}

detect_target_triple() {
    if [ -n "${MUSED_TARGET:-}" ]; then
        TARGET_TRIPLE="$MUSED_TARGET"
        return 0
    fi

    _os="$(uname -s 2>/dev/null || printf 'unknown')"
    _arch="$(uname -m 2>/dev/null || printf 'unknown')"

    case "$_arch" in
        x86_64|amd64) _arch="x86_64" ;;
        aarch64|arm64) _arch="aarch64" ;;
        *)
            die "Unsupported CPU architecture: ${_arch}. Supported: x86_64, aarch64."
            ;;
    esac

    case "$_os" in
        Linux)
            TARGET_TRIPLE="${_arch}-unknown-linux-musl"
            ;;
        Darwin)
            TARGET_TRIPLE="${_arch}-apple-darwin"
            ;;
        *)
            die "Unsupported operating system: ${_os}. Supported: Linux, Darwin (use install.ps1 on Windows)."
            ;;
    esac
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

get_github_api_base() {
    _base="${MUSED_GITHUB_API_URL:-$DEFAULT_GITHUB_API_URL}"
    _base="${_base%/}"
    printf '%s/repos/%s' "$_base" "$REPO"
}

rewrite_download_url() {
    _orig_url="$1"
    if [ -n "${MUSED_RELEASES_BASE_URL:-}" ]; then
        _override="${MUSED_RELEASES_BASE_URL%/}"
        case "$_orig_url" in
            "${DEFAULT_RELEASES_BASE_URL}"/*)
                _suffix="${_orig_url#"${DEFAULT_RELEASES_BASE_URL}"}"
                printf '%s%s' "$_override" "$_suffix"
                return 0
                ;;
        esac
    fi
    printf '%s' "$_orig_url"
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

# Download public file (release archives, SHA256SUMS.txt).
# Never sends GITHUB_TOKEN so redirected object-storage downloads succeed cleanly.
# Pass "1" as the optional 3rd argument to show a plain-ASCII 0%..100% progress bar.
download_file() {
    _url="$1"
    _dest="$2"
    _show_progress="${3:-0}"
    _dl="$(detect_downloader)"

    if [ "$_show_progress" -eq 1 ]; then
        log "Download progress: [------------------------]   0%"
    fi

    if [ "$_dl" = "curl" ]; then
        curl -fsSL -H "User-Agent: ${USER_AGENT}" -o "$_dest" "$_url" \
            || die "Failed to download ${_url}."
    else
        wget -q --max-redirect=0 --header="User-Agent: ${USER_AGENT}" -O "$_dest" "$_url" \
            || die "Failed to download ${_url}."
    fi

    if [ "$_show_progress" -eq 1 ]; then
        log "Download progress: [########################] 100%"
    fi
}

# Pure POSIX JSON extraction of tag_name and asset (name, browser_download_url) pairs.
extract_release_assets() {
    _json_file="$1"
    _target="$2"
    RELEASE_TAG=""
    ASSET_NAME=""
    ASSET_URL=""
    CHECKSUMS_URL=""

    _flat="$(tr '\n\r' '  ' < "$_json_file")"

    RELEASE_TAG="$(printf '%s\n' "$_flat" | awk '{
        if (match($0, /"tag_name"[ \t]*:[ \t]*"[^"]+"/)) {
            m = substr($0, RSTART, RLENGTH)
            sub(/^"tag_name"[ \t]*:[ \t]*"/, "", m)
            sub(/"$/, "", m)
            print m
        }
    }')"

    _clean_ver="${RELEASE_TAG#v}"
    _clean_ver="${_clean_ver#V}"
    _expected_archive="mused-${_clean_ver}-${_target}.tar.gz"

    # Extract each asset object's "name" and "browser_download_url" inside "assets": [...]
    _pairs="$(printf '%s\n' "$_flat" | awk '
    {
        s = $0
        if (!match(s, /"assets"[ \t]*:[ \t]*\[/)) {
            exit 0
        }
        s = substr(s, RSTART + RLENGTH)
        while (match(s, /\{[^{}]*"browser_download_url"[ \t]*:[ \t]*"[^"]+"[^{}]*\}/)) {
            obj = substr(s, RSTART, RLENGTH)
            s = substr(s, RSTART + RLENGTH)
            name = ""
            url = ""
            if (match(obj, /"name"[ \t]*:[ \t]*"[^"]+"/)) {
                name = substr(obj, RSTART, RLENGTH)
                sub(/^"name"[ \t]*:[ \t]*"/, "", name)
                sub(/"$/, "", name)
            }
            if (match(obj, /"browser_download_url"[ \t]*:[ \t]*"[^"]+"/)) {
                url = substr(obj, RSTART, RLENGTH)
                sub(/^"browser_download_url"[ \t]*:[ \t]*"/, "", url)
                sub(/"$/, "", url)
            }
            if (url != "") {
                print name "\t" url
            }
        }
    }')"

    _fallback_name=""
    _fallback_url=""
    _old_ifs="$IFS"
    IFS='	'
    while read -r _name _url; do
        [ -n "${_url:-}" ] || continue
        _url="$(rewrite_download_url "$_url")"
        if [ -z "${_name:-}" ]; then
            _name="${_url##*/}"
        fi
        if [ "$_name" = "SHA256SUMS.txt" ]; then
            CHECKSUMS_URL="$_url"
        elif [ "$_name" = "$_expected_archive" ]; then
            ASSET_NAME="$_name"
            ASSET_URL="$_url"
        else
            case "$_name" in
                *"-${_target}.tar.gz")
                    if [ -z "$_fallback_url" ]; then
                        _fallback_name="$_name"
                        _fallback_url="$_url"
                    fi
                    ;;
            esac
        fi
    done <<EOF
$_pairs
EOF
    IFS="$_old_ifs"

    if [ -z "$ASSET_URL" ] && [ -n "$_fallback_url" ]; then
        ASSET_NAME="$_fallback_name"
        ASSET_URL="$_fallback_url"
    fi
}

validate_asset_filename() {
    _name="$1"
    if [ -z "$_name" ] || [ "$_name" = "." ] || [ "$_name" = ".." ]; then
        die "Refusing unsafe release asset filename: ${_name}"
    fi
    case "$_name" in
        /*|*/*|*\\*|*..*)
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
        die "Neither sha256sum nor shasum was found on PATH; cannot verify archive SHA256."
    fi
}

verify_archive_sha256() {
    _archive_file="$1"
    _sums_file="$2"
    _target_name="$3"

    _expected="$(lookup_expected_sha256 "$_sums_file" "$_target_name")"
    if [ -z "$_expected" ]; then
        rm -f "$_archive_file"
        die "Checksum entry for ${_target_name} was not found in SHA256SUMS.txt. Aborting installation."
    fi

    case "$_expected" in
        *[!0-9a-f]*)
            rm -f "$_archive_file"
            die "Invalid SHA256 checksum in SHA256SUMS.txt for ${_target_name}."
            ;;
    esac
    if [ "${#_expected}" -ne 64 ]; then
        rm -f "$_archive_file"
        die "Invalid SHA256 checksum length in SHA256SUMS.txt for ${_target_name}."
    fi

    _actual="$(compute_sha256 "$_archive_file")"
    if [ "$_actual" != "$_expected" ]; then
        rm -f "$_archive_file"
        die "SHA256 mismatch for ${_target_name}: expected ${_expected}, got ${_actual}. Deleted downloaded archive and aborted."
    fi

    log "Verified SHA256 for ${_target_name}: ${_actual}"
}

validate_tar_entries() {
    _archive_file="$1"
    _entries="$(tar -tzf "$_archive_file")" || die "Failed to inspect archive ${_archive_file}."
    while IFS= read -r _entry; do
        [ -n "$_entry" ] || continue
        case "$_entry" in
            /*|*\\*|..|../*|*/../*|*/..)
                die "Refusing archive with unsafe path entry: ${_entry}"
                ;;
        esac
    done <<EOF
$_entries
EOF
}

cleanup_legacy_uv_mused() {
    if command -v uv >/dev/null 2>&1; then
        if uv tool list 2>/dev/null | grep -Eq '^mused([[:space:]]|$)'; then
            log "Removing legacy uv-managed mused installation..."
            uv tool uninstall mused >/dev/null 2>&1 || true
        fi
    fi
}

extract_and_install_binary() {
    _archive_file="$1"
    validate_tar_entries "$_archive_file"

    _extract_dir="${TMP_DIR}/extract"
    mkdir -p "$_extract_dir"
    tar -xzf "$_archive_file" -C "$_extract_dir" || die "Failed to extract ${_archive_file}."

    _bin_src=""
    if [ -f "${_extract_dir}/mused" ] && [ ! -L "${_extract_dir}/mused" ]; then
        _bin_src="${_extract_dir}/mused"
    else
        _found="$(find "$_extract_dir" -maxdepth 2 -type f -name "mused" | head -n 1 || true)"
        if [ -n "$_found" ] && [ ! -L "$_found" ]; then
            _bin_src="$_found"
        fi
    fi

    if [ -z "$_bin_src" ]; then
        die "Archive did not contain a regular 'mused' binary."
    fi

    mkdir -p "$INSTALL_DIR"
    STAGED_BIN="${INSTALL_DIR}/.mused.tmp.$$"
    cp "$_bin_src" "$STAGED_BIN" || die "Failed to stage mused binary in ${INSTALL_DIR}."
    chmod 0755 "$STAGED_BIN" || die "Failed to mark mused binary executable."
    mv -f "$STAGED_BIN" "${INSTALL_DIR}/mused" || die "Failed to atomically install ${INSTALL_DIR}/mused."
    STAGED_BIN=""
}

run_dry_run() {
    detect_target_triple
    resolve_install_dir
    _api_base="$(get_github_api_base)"
    print_disclaimer
    log ""
    log "Dry run enabled. No files will be downloaded or installed."
    if [ "$ASSUME_YES" -eq 1 ] || is_truthy "${MUSED_ACCEPT_DISCLAIMER:-}"; then
        log "Step 0: Disclaimer pre-accepted via --yes / MUSED_ACCEPT_DISCLAIMER"
    else
        log "Step 0: Prompt user to accept the disclaimer before installing"
    fi
    log "Step 1: Detected target triple: ${TARGET_TRIPLE}"
    log "Step 2: Target installation path: ${INSTALL_DIR}/mused"

    if [ "$CANARY" -eq 1 ]; then
        _planned_api="${_api_base}/releases/tags/canary"
    elif [ -n "$VERSION_TAG" ]; then
        _planned_api="${_api_base}/releases/tags/${VERSION_TAG}"
    else
        _planned_api="${_api_base}/releases/latest"
    fi

    log "Step 3: Fetch release metadata from ${_planned_api}"
    log "Step 4: Download mused-<ver>-${TARGET_TRIPLE}.tar.gz and SHA256SUMS.txt to a temporary directory"
    log "Step 5: Verify archive SHA256 checksum against SHA256SUMS.txt"
    log "Step 6: Validate tar entries and atomically install mused to ${INSTALL_DIR}/mused (mode 0755)"
}

install_release() {
    detect_target_triple
    resolve_install_dir
    ensure_temp_dir

    _api_base="$(get_github_api_base)"
    _release_json="${TMP_DIR}/release.json"

    if [ "$CANARY" -eq 1 ]; then
        _api_url="${_api_base}/releases/tags/canary"
        log "Fetching GitHub canary release metadata for ${REPO}..."
        _status="$(fetch_github_api "$_api_url" "$_release_json")"
    elif [ -n "$VERSION_TAG" ]; then
        _api_url="${_api_base}/releases/tags/${VERSION_TAG}"
        log "Fetching GitHub Release metadata for tag ${VERSION_TAG}..."
        _status="$(fetch_github_api "$_api_url" "$_release_json")"
        if [ "$_status" = "404" ]; then
            case "$VERSION_TAG" in
                v*|V*) ;;
                *)
                    _alt_tag="v${VERSION_TAG}"
                    _alt_url="${_api_base}/releases/tags/${_alt_tag}"
                    _alt_status="$(fetch_github_api "$_alt_url" "$_release_json")"
                    if [ "$_alt_status" -ge 200 ] 2>/dev/null && [ "$_alt_status" -lt 300 ] 2>/dev/null; then
                        _status="$_alt_status"
                        _api_url="$_alt_url"
                    fi
                    ;;
            esac
        fi
    else
        _api_url="${_api_base}/releases/latest"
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

    extract_release_assets "$_release_json" "$TARGET_TRIPLE"
    if [ -z "$ASSET_NAME" ] || [ -z "$ASSET_URL" ] || [ -z "$CHECKSUMS_URL" ]; then
        die "Release ${RELEASE_TAG:-$VERSION_TAG} is missing archive for ${TARGET_TRIPLE} or SHA256SUMS.txt; refusing unverified installation."
    fi

    validate_asset_filename "$ASSET_NAME"

    _sums_file="${TMP_DIR}/SHA256SUMS.txt"
    _archive_file="${TMP_DIR}/${ASSET_NAME}"

    log "Downloading SHA256SUMS.txt..."
    download_file "$CHECKSUMS_URL" "$_sums_file"

    log "Downloading ${ASSET_NAME}..."
    download_file "$ASSET_URL" "$_archive_file" 1

    verify_archive_sha256 "$_archive_file" "$_sums_file" "$ASSET_NAME"

    cleanup_legacy_uv_mused

    log "Installing mused to ${INSTALL_DIR}/mused..."
    extract_and_install_binary "$_archive_file"
}

main() {
    parse_args "$@"

    if [ "$DRY_RUN" -eq 1 ]; then
        run_dry_run
        return 0
    fi

    confirm_disclaimer
    install_release

    log "mused installation complete: ${INSTALL_DIR}/mused"
    case ":${PATH:-}:" in
        *":${INSTALL_DIR}:"*) ;;
        *)
            log "Note: ${INSTALL_DIR} is not on your current PATH. Add it to your shell profile:"
            log "  export PATH=\"${INSTALL_DIR}:\$PATH\""
            ;;
    esac
}

main "$@"
