#!/usr/bin/env bash
# Publish pyCluster through nginx on ports 80/443, optionally with TLS.
# Generated from the shared suite template (pyCluster, pyPBBS, pyAPRS use
# the same options, prompts and URL layout); edit the template, not one copy.
set -eEuo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=deploy/lib.sh
. "$SCRIPT_DIR/lib.sh"

APP_NAME="pyCluster"
APP_SLUG="pycluster"
# Public pages and the SysOp console. When both ports are the same the
# application serves /sysop itself; otherwise /sysop/ is proxied to the
# console listener with the prefix removed.
PUBLIC_PORT="${PUBLIC_PORT:-8081}"
SYSOP_PORT="${SYSOP_PORT:-8080}"

PUBLIC_HOST="${PUBLIC_HOST:-_}"
PUBLIC_ALIASES="${PUBLIC_ALIASES:-}"
SYSOP_HOST="${SYSOP_HOST:-}"
SYSOP_ALIASES="${SYSOP_ALIASES:-}"
TLS_MODE="${TLS_MODE:-self-signed}"
LETSENCRYPT_EMAIL="${LETSENCRYPT_EMAIL:-}"
NGINX_CONFIG_DIR="${NGINX_CONFIG_DIR:-/etc/nginx/conf.d}"
SSL_DIR="${SSL_DIR:-/etc/ssl/$APP_SLUG}"
ADMIN_ALLOW=()
ADMIN_BASIC_AUTH=""
INTERACTIVE=0

usage() {
  cat <<EOF
Usage: sudo ./deploy/setup-nginx.sh [options]

Options:
  --public-host HOST         Public web hostname or '_' for default catch-all
  --public-aliases HOSTS     Optional comma-separated additional public hostnames
  --sysop-host HOST          Optional separate hostname for the SysOp console
  --sysop-aliases HOSTS      Optional comma-separated additional sysop hostnames
  --tls-mode MODE            one of: none, self-signed, letsencrypt
  --email EMAIL              For letsencrypt mode; optional if this host already has a Let's Encrypt account
  --web-port PORT            Port $APP_NAME's web service listens on (sets both
                             public and SysOp ports when they are the same)
  --admin-allow CIDR         Only these addresses may reach /sysop and the API
                             (repeatable; off by default)
  --admin-basic-auth FILE    htpasswd file for /sysop and the API (off by default)
  --interactive              Prompt for nginx/TLS settings
  Older spellings still work: --domain HOST, --no-tls.

Every hostname serves the public pages at / and the SysOp console at /sysop/
(/sysop and /admin redirect there). TLS is optional: many nodes are fine on
plain HTTP or with no nginx at all.
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --public-host|--domain) PUBLIC_HOST="$2"; shift 2 ;;
    --public-aliases) PUBLIC_ALIASES="$2"; shift 2 ;;
    --sysop-host) SYSOP_HOST="$2"; shift 2 ;;
    --sysop-aliases) SYSOP_ALIASES="$2"; shift 2 ;;
    --tls-mode) TLS_MODE="$2"; shift 2 ;;
    --no-tls) TLS_MODE="none"; shift ;;
    --email) LETSENCRYPT_EMAIL="$2"; shift 2 ;;
    --web-port|--public-port|--admin-port)
      if [ "$PUBLIC_PORT" = "$SYSOP_PORT" ]; then SYSOP_PORT="$2"; fi
      PUBLIC_PORT="$2"; shift 2 ;;
    --admin-allow) ADMIN_ALLOW+=("$2"); shift 2 ;;
    --admin-basic-auth) ADMIN_BASIC_AUTH="$2"; shift 2 ;;
    --interactive) INTERACTIVE=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1" ;;
  esac
done

require_root

if [ "$INTERACTIVE" = "1" ]; then
  is_interactive_tty || die "--interactive requires a TTY"
  PUBLIC_HOST="$(prompt_value "Public hostname for the web pages (for example: node.example.net):" "${PUBLIC_HOST#_}")"
  [ -n "$PUBLIC_HOST" ] || die "public hostname is required"
  PUBLIC_ALIASES="$(prompt_value "Additional public hostnames (comma-separated, optional):" "${PUBLIC_ALIASES:-}")"
  if prompt_yes_no "Also give the SysOp console its own hostname? (/sysop/ works on every hostname anyway)" "${SYSOP_HOST:+y}"; then
    SYSOP_HOST="$(prompt_value "SysOp hostname (for example: sysop.example.net):" "${SYSOP_HOST:-}")"
    [ -n "$SYSOP_HOST" ] || die "sysop hostname is required"
    SYSOP_ALIASES="$(prompt_value "Additional SysOp hostnames (comma-separated, optional):" "${SYSOP_ALIASES:-}")"
  else
    SYSOP_HOST=""
    SYSOP_ALIASES=""
  fi
  if prompt_yes_no "Configure HTTPS on ports 80/443?" "y"; then
    if prompt_yes_no "Use Let's Encrypt certificates?" "y"; then
      TLS_MODE="letsencrypt"
      LETSENCRYPT_EMAIL="$(prompt_value "Email address for Let's Encrypt notices:" "${LETSENCRYPT_EMAIL:-}")"
      [ -n "$LETSENCRYPT_EMAIL" ] || die "letsencrypt mode requires an email address"
    else
      TLS_MODE="self-signed"
      LETSENCRYPT_EMAIL=""
    fi
  else
    TLS_MODE="none"
    LETSENCRYPT_EMAIL=""
  fi
fi

normalize_aliases() {
  local raw="$1" out="" part trimmed
  IFS=',' read -r -a parts <<<"$raw"
  for part in "${parts[@]}"; do
    trimmed="$(printf '%s' "$part" | xargs)"
    [ -n "$trimmed" ] || continue
    out="${out:+$out,}$trimmed"
  done
  printf '%s' "$out"
}

PUBLIC_ALIASES="$(normalize_aliases "$PUBLIC_ALIASES")"
SYSOP_ALIASES="$(normalize_aliases "$SYSOP_ALIASES")"

validate_hostname() {
  local host="$1"
  [ "$host" = "_" ] && return 0
  [[ "$host" =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]] || return 1
  [[ "$host" != *..* ]] || return 1
  [[ "$host" != *.-* && "$host" != *-. ]] || return 1
}

validate_host_set() {
  local primary="$1" aliases="$2" part
  validate_hostname "$primary" || die "invalid hostname: $primary"
  if [ -n "$aliases" ]; then
    IFS=',' read -r -a parts <<<"$aliases"
    for part in "${parts[@]}"; do
      validate_hostname "$part" || die "invalid hostname: $part"
    done
  fi
}

validate_host_set "$PUBLIC_HOST" "$PUBLIC_ALIASES"
if [ -n "$SYSOP_HOST" ]; then
  [ "$SYSOP_HOST" != "_" ] || die "the sysop hostname cannot be a catch-all"
  validate_host_set "$SYSOP_HOST" "$SYSOP_ALIASES"
fi
for port in "$PUBLIC_PORT" "$SYSOP_PORT"; do
  [[ "$port" =~ ^[0-9]+$ ]] && [ "$port" -ge 1 ] && [ "$port" -le 65535 ] || die "invalid port: $port"
done
if [ -n "$ADMIN_BASIC_AUTH" ]; then
  [ -r "$ADMIN_BASIC_AUTH" ] || die "basic-auth file is not readable: $ADMIN_BASIC_AUTH"
fi

build_server_names() {
  local primary="$1" aliases="$2" out="$1" part
  if [ -n "$aliases" ]; then
    IFS=',' read -r -a parts <<<"$aliases"
    for part in "${parts[@]}"; do
      case " $out " in *" $part "*) ;; *) out="$out $part" ;; esac
    done
  fi
  printf '%s' "$out"
}

build_host_array() {
  local primary="$1" aliases="$2" part
  local -a out=()
  [ "$primary" = "_" ] || out+=("$primary")
  if [ -n "$aliases" ]; then
    IFS=',' read -r -a parts <<<"$aliases"
    for part in "${parts[@]}"; do
      [ -n "$part" ] && out+=("$part")
    done
  fi
  [ "${#out[@]}" -eq 0 ] || printf '%s\n' "${out[@]}"
}

case "$TLS_MODE" in
  none|self-signed|letsencrypt) ;;
  *) die "invalid TLS mode: $TLS_MODE" ;;
esac

if [ "$TLS_MODE" = "letsencrypt" ]; then
  [ "$PUBLIC_HOST" != "_" ] || die "letsencrypt mode requires --public-host"
  # A host that already has a Let's Encrypt account (an earlier certbot run)
  # reuses it; only a first registration needs an email address.
  if [ -z "$LETSENCRYPT_EMAIL" ] && ! ls -d /etc/letsencrypt/accounts/acme-v02.api.letsencrypt.org/directory/*/ >/dev/null 2>&1; then
    die "letsencrypt mode requires --email (no Let's Encrypt account on this host yet)"
  fi
fi

ensure_base_packages
case "$(pkg_manager)" in
  apt)
    install_packages nginx openssl
    [ "$TLS_MODE" != "letsencrypt" ] || install_packages certbot python3-certbot-nginx
    ;;
  dnf|yum)
    install_packages nginx openssl
    if [ "$TLS_MODE" = "letsencrypt" ]; then
      [ "$(os_id)" = "fedora" ] || install_packages epel-release || true
      install_packages certbot python3-certbot-nginx
    fi
    ;;
esac

install -d -m 0755 "$NGINX_CONFIG_DIR"
install -d -m 0755 "$SSL_DIR"

NGINX_ROLLBACK_DIR="$(mktemp -d)"
declare -a NGINX_ROLLBACK_TARGETS=()
declare -a NGINX_ROLLBACK_PRESENT=()

backup_nginx_target() {
  local target="$1" index="${#NGINX_ROLLBACK_TARGETS[@]}"
  NGINX_ROLLBACK_TARGETS+=("$target")
  if [ -e "$target" ] || [ -L "$target" ]; then
    NGINX_ROLLBACK_PRESENT+=("1")
    cp -a "$target" "$NGINX_ROLLBACK_DIR/$index"
  else
    NGINX_ROLLBACK_PRESENT+=("0")
  fi
}

rollback_nginx_setup() {
  local rc=$? index target
  trap - ERR EXIT INT TERM
  for ((index=0; index<${#NGINX_ROLLBACK_TARGETS[@]}; index++)); do
    target="${NGINX_ROLLBACK_TARGETS[$index]}"
    rm -f "$target"
    if [ "${NGINX_ROLLBACK_PRESENT[$index]}" = "1" ]; then
      cp -a "$NGINX_ROLLBACK_DIR/$index" "$target"
    fi
  done
  if command -v nginx >/dev/null 2>&1 && nginx -t >/dev/null 2>&1; then
    systemctl reload nginx >/dev/null 2>&1 || true
  fi
  rm -rf "$NGINX_ROLLBACK_DIR"
  exit "$rc"
}

# Earlier per-app layouts (sites-enabled/<app>, <app>.conf, <app>-public)
# would serve the same hostnames twice; they are replaced, with rollback.
LEGACY_SITES=()
for name in "$APP_SLUG" "$APP_SLUG.conf" "$APP_SLUG-public" "$APP_SLUG-public.conf" "$APP_SLUG-sysop" "$APP_SLUG-sysop.conf"; do
  for dir in /etc/nginx/sites-enabled /etc/nginx/sites-available; do
    [ -e "$dir/$name" ] || [ -L "$dir/$name" ] && LEGACY_SITES+=("$dir/$name")
  done
done
for target in \
  "$NGINX_CONFIG_DIR/default.conf" \
  /etc/nginx/sites-enabled/default \
  "$NGINX_CONFIG_DIR/$APP_SLUG-public.conf" \
  "$NGINX_CONFIG_DIR/$APP_SLUG-sysop.conf" \
  "${LEGACY_SITES[@]}"
do
  backup_nginx_target "$target"
done
trap rollback_nginx_setup ERR EXIT INT TERM

rm -f "$NGINX_CONFIG_DIR/default.conf"
rm -f /etc/nginx/sites-enabled/default
for target in "${LEGACY_SITES[@]}"; do
  rm -f "$target"
  log "replaced earlier nginx site $target"
done

open_firewall() {
  if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
    firewall-cmd --permanent --add-service=http >/dev/null || true
    firewall-cmd --permanent --add-service=https >/dev/null || true
    firewall-cmd --reload >/dev/null || true
  elif command -v ufw >/dev/null 2>&1; then
    ufw allow 'Nginx Full' >/dev/null 2>&1 || true
  fi
}

port_listener_report() {
  local want_csv="$1"
  command -v ss >/dev/null 2>&1 || return 0
  ss -H -ltnp 2>/dev/null | awk -v want="$want_csv" '
    function wanted(port,   n,i,a) {
      n = split(want, a, ",")
      for (i = 1; i <= n; i++) if (port == a[i]) return 1
      return 0
    }
    { addr = $4; sub(/^.*:/, "", addr); if (wanted(addr)) print }
  '
}

require_listener_ports() {
  local want_csv="$1" report
  report="$(port_listener_report "$want_csv")"
  [ -n "$report" ] || return 0
  if printf '%s\n' "$report" | grep -viq nginx; then
    printf '%s\n' "$report" >&2
    die "ports $want_csv are already used by another service; free them before running setup-nginx.sh"
  fi
  if ! systemctl is-active --quiet nginx; then
    printf '%s\n' "$report" >&2
    die "ports $want_csv look owned by nginx, but nginx is not active under systemd"
  fi
}

selinux_for_nginx() {
  if command -v getenforce >/dev/null 2>&1 && [ "$(getenforce)" = "Enforcing" ]; then
    command -v setsebool >/dev/null 2>&1 && setsebool -P httpd_can_network_connect 1
    command -v restorecon >/dev/null 2>&1 && restorecon -RF /etc/nginx "$SSL_DIR" >/dev/null 2>&1 || true
  fi
}

# Optional extra guards for the console and API (off unless asked for).
admin_guards() {
  local cidr
  if [ "${#ADMIN_ALLOW[@]}" -gt 0 ]; then
    for cidr in "${ADMIN_ALLOW[@]}"; do
      printf '        allow %s;\n' "$cidr"
    done
    printf '        deny all;\n'
  fi
  if [ -n "$ADMIN_BASIC_AUTH" ]; then
    printf '        auth_basic "%s SysOp";\n        auth_basic_user_file %s;\n' "$APP_NAME" "$ADMIN_BASIC_AUTH"
  fi
}

proxy_block() {
  local port="$1" proto="$2" name="$3"
  cat <<EOF
        proxy_pass http://127.0.0.1:${port};
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto ${proto};
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection \$connection_upgrade_${name};
EOF
}

# The same URL layout on every hostname: / public, /sysop/ console.
site_locations() {
  local role="$1" proto="$2" name="$3" guards
  guards="$(admin_guards)"
  cat <<EOF
    location = /admin { return 302 /sysop/; }
    location /admin/ { return 302 /sysop/; }
    location = /sysop { return 302 /sysop/; }
EOF
  if [ "$PUBLIC_PORT" != "$SYSOP_PORT" ]; then
    printf '    location /sysop/ {\n%s\n        rewrite ^/sysop/(.*)$ /$1 break;\n' "$guards"
    proxy_block "$SYSOP_PORT" "$proto" "$name"
    printf '    }\n'
  elif [ -n "$guards" ]; then
    for loc in /sysop/ /api/ /ws; do
      printf '    location %s {\n%s\n' "$loc" "$guards"
      proxy_block "$PUBLIC_PORT" "$proto" "$name"
      printf '    }\n'
    done
    printf '    location = /api/health {\n'
    proxy_block "$PUBLIC_PORT" "$proto" "$name"
    printf '    }\n'
  fi
  if [ "$role" = "sysop" ]; then
    printf '    location = / { return 302 /sysop/; }\n'
  fi
  printf '    location / {\n'
  if [ "$role" = "sysop" ] && [ "$PUBLIC_PORT" != "$SYSOP_PORT" ]; then
    printf '%s\n' "$guards"
    proxy_block "$SYSOP_PORT" "$proto" "$name"
  else
    proxy_block "$PUBLIC_PORT" "$proto" "$name"
  fi
  printf '    }\n'
}

write_site_config() {
  local name="$1" role="$2" hostnames="$3" cert="${4:-}" key="${5:-}"
  local conf="$NGINX_CONFIG_DIR/$APP_SLUG-${name}.conf"
  {
    printf '# %s %s site, written by deploy/setup-nginx.sh (tls_mode=%s)\n' "$APP_NAME" "$name" "$TLS_MODE"
    printf 'map $http_upgrade $connection_upgrade_%s {\n    default upgrade;\n    %s close;\n}\n\n' "$name" "''"
    if [ -n "$cert" ]; then
      printf 'server {\n    listen 80;\n    listen [::]:80;\n    server_name %s;\n    return 301 https://$host$request_uri;\n}\n\n' "$hostnames"
      printf 'server {\n    listen 443 ssl;\n    listen [::]:443 ssl;\n    http2 on;\n    server_name %s;\n\n' "$hostnames"
      printf '    ssl_certificate %s;\n    ssl_certificate_key %s;\n' "$cert" "$key"
      printf '    ssl_session_timeout 1d;\n    ssl_session_cache shared:SSL_%s:10m;\n    ssl_session_tickets off;\n    ssl_protocols TLSv1.2 TLSv1.3;\n    ssl_prefer_server_ciphers off;\n\n' "$APP_SLUG"
      site_locations "$role" https "$name"
    else
      printf 'server {\n    listen 80;\n    listen [::]:80;\n    server_name %s;\n\n' "$hostnames"
      site_locations "$role" '$scheme' "$name"
    fi
    printf '}\n'
  } > "$conf"
}

write_sysop_placeholder_config() {
  cat > "$NGINX_CONFIG_DIR/$APP_SLUG-sysop.conf" <<EOF
# $APP_NAME has no separate SysOp hostname; the console is at /sysop/ on the
# public hostname. Re-run deploy/setup-nginx.sh with --sysop-host HOST to add one.
EOF
}

issue_self_signed() {
  local host="$1" aliases="$2" prefix="$3"
  local cert="$SSL_DIR/${prefix}.crt" key="$SSL_DIR/${prefix}.key" san_list="" item
  if [ -z "$host" ] || [ "$host" = "_" ]; then
    host="$(hostname -f 2>/dev/null || hostname)"
  fi
  while IFS= read -r item; do
    [ -n "$item" ] || continue
    san_list="${san_list:+$san_list,}DNS:${item}"
  done < <(build_host_array "$host" "$aliases")
  openssl req -x509 -nodes -newkey rsa:2048 -days 825 \
    -subj "/CN=${host}" \
    ${san_list:+-addext "subjectAltName = ${san_list}"} \
    -keyout "$key" -out "$cert" >/dev/null 2>&1
  chmod 0600 "$key"
  printf '%s\n%s\n' "$cert" "$key"
}

configure_site() {
  local name="$1" role="$2" host="$3" aliases="$4" hostnames
  local -a paths
  hostnames="$(build_server_names "$host" "$aliases")"
  case "$TLS_MODE" in
    self-signed)
      mapfile -t paths < <(issue_self_signed "$host" "$aliases" "$name")
      write_site_config "$name" "$role" "$hostnames" "${paths[0]}" "${paths[1]}"
      ;;
    none|letsencrypt)
      # certbot adds the 443 server and the redirect to this block.
      write_site_config "$name" "$role" "$hostnames"
      ;;
  esac
}

configure_site public public "$PUBLIC_HOST" "$PUBLIC_ALIASES"
if [ -n "$SYSOP_HOST" ]; then
  configure_site sysop sysop "$SYSOP_HOST" "$SYSOP_ALIASES"
else
  write_sysop_placeholder_config
fi

if [ "$TLS_MODE" = "none" ]; then
  require_listener_ports "80"
else
  require_listener_ports "80,443"
fi

open_firewall
selinux_for_nginx
nginx -t
systemctl enable nginx >/dev/null
systemctl restart nginx

if [ "$TLS_MODE" = "letsencrypt" ]; then
  for site in public sysop; do
    if [ "$site" = "public" ]; then host="$PUBLIC_HOST"; aliases="$PUBLIC_ALIASES"; else host="$SYSOP_HOST"; aliases="$SYSOP_ALIASES"; fi
    [ -n "$host" ] || continue
    certbot_cmd=(certbot --nginx --nginx-server-root /etc/nginx --non-interactive --agree-tos --redirect)
    [ -n "$LETSENCRYPT_EMAIL" ] && certbot_cmd+=(-m "$LETSENCRYPT_EMAIL")
    while IFS= read -r item; do
      [ -n "$item" ] && certbot_cmd+=(-d "$item")
    done < <(build_host_array "$host" "$aliases")
    "${certbot_cmd[@]}"
  done
  systemctl reload nginx
fi

scheme="http"; [ "$TLS_MODE" = "none" ] || scheme="https"
shown_host="$PUBLIC_HOST"; [ "$shown_host" != "_" ] || shown_host="$(hostname -f 2>/dev/null || hostname)"
log "nginx configured (tls_mode=$TLS_MODE public_host=$PUBLIC_HOST aliases=${PUBLIC_ALIASES:-none} sysop_host=${SYSOP_HOST:-none})"
log "  public pages:  ${scheme}://${shown_host}/"
log "  SysOp console: ${scheme}://${shown_host}/sysop/"
log "  $APP_NAME's own web port can now be bound to 127.0.0.1 only."

trap - ERR EXIT INT TERM
rm -rf "$NGINX_ROLLBACK_DIR"
