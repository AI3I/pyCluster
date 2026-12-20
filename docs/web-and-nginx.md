# Web Access, Ports, and nginx

pyCluster is part of a suite (pyCluster, pyPBBS, pyAPRS) that publishes its web
pages the same way. This guide is shared by all three; where pyCluster differs it
says so.

## The two web listeners

Every app in the suite runs two HTTP listeners:

| Listener | Config section | Default | Serves |
|---|---|---|---|
| SysOp console | `[web]` | `127.0.0.1:8080` | The System Operator console and its admin API |
| Public pages | `[public_web]` | `127.0.0.1:8081` | The public pages and the public API |

In pyCluster the console runs in the core service (`pycluster.service`) and
the public pages in their own service (`pyclusterweb.service`). Telnet users
connect on `[telnet]` ports (7300 by default), packet-radio users through the
RF interface (see `rf-interface.md`).

Keeping the console on its own listener means:

- the admin API never answers on the public listener, even by mistake
  (requests for it there get `404`);
- you can publish the public pages to the internet and keep the console on
  the LAN, Tailscale, or loopback, by binding the two listeners differently;
- nginx (below) can route `/sysop/` to the console and everything else to the
  public pages, so visitors only ever see ports 80 and 443.

Both listeners answer `GET /api/health` with `{"ok": true, ...}`; install and
upgrade use it to confirm the app came back (see `deploy/runtime_health.py`).

## Choosing how to reach it

There are three common layouts. Pick one per node.

### 1. Loopback only (the default)

```toml
[web]
host = "127.0.0.1"
port = 8080

[public_web]
host = "127.0.0.1"
port = 8081
```

Nothing is reachable from other machines. Use this with nginx on the same
host (layout 3), or with an SSH tunnel:
`ssh -L 8080:127.0.0.1:8080 you@node`, then open http://127.0.0.1:8080/.

### 2. Direct on the LAN or Tailscale (typical for a Raspberry Pi node)

```toml
[web]
host = "0.0.0.0"
port = 8080

[public_web]
host = "0.0.0.0"
port = 8081
```

- SysOp console: `http://<node>:8080/`
- Public pages: `http://<node>:8081/`

Opening `/sysop` on the public port sends the browser to the console port on
the same host. The console's "public page" button opens the public port. No
nginx is needed. This is how the suite's own SHARI Pi nodes run (pipbbs,
piaprs, piclus).

### 3. nginx on ports 80/443 (optional TLS)

Run `deploy/setup-nginx.sh` (next section). Then:

- `http(s)://<host>/`: public pages
- `http(s)://<host>/sysop/`: SysOp console (`/sysop` and `/admin`
  redirect here)

nginx strips the `/sysop` prefix and forwards to the console listener; the
console detects that it is being served under `/sysop/` and sends its API
calls (and, in pyPBBS, its WebSocket) there too. The app ports can then stay
on `127.0.0.1`.

Many APRS and BBS nodes never need this. It is there for nodes you publish
on the internet, or when you want HTTPS.

## deploy/setup-nginx.sh

The same script, with the same options, ships in all three apps. Run it as
root from the installed source tree. Interactive installs offer to run it at
the end; it never runs on its own.

```bash
sudo ./deploy/setup-nginx.sh --interactive
```

Options:

| Option | Meaning |
|---|---|
| `--public-host HOST` | Main hostname for the site; `_` (default) is nginx's catch-all |
| `--public-aliases A,B` | More hostnames for the same site (also go on the certificate) |
| `--sysop-host HOST` | Optional extra hostname that opens straight to the console |
| `--sysop-aliases A,B` | More hostnames for that console site |
| `--tls-mode MODE` | `none` (HTTP only), `self-signed` (default), or `letsencrypt` |
| `--email EMAIL` | For `letsencrypt`: the Let's Encrypt account address. Optional when the host already has an account from an earlier certbot run |
| `--web-port PORT` | Port of the app's listener, when it was changed from the default |
| `--admin-allow CIDR` | Only these addresses may open `/sysop/` (repeatable; off by default) |
| `--admin-basic-auth FILE` | An htpasswd file for `/sysop/` (off by default) |
| `--interactive` | Ask for the settings instead |

`--domain HOST` and `--no-tls` (older pyPBBS and pyAPRS spellings) still
work and mean `--public-host HOST` and `--tls-mode none`.

Environment overrides: `PUBLIC_PORT`, `SYSOP_PORT` (listener ports),
`NGINX_CONFIG_DIR` (default `/etc/nginx/conf.d`), `SSL_DIR` (default
`/etc/ssl/pycluster`).

### Examples

```bash
# LAN node, plain HTTP on port 80, any hostname.
sudo ./deploy/setup-nginx.sh --tls-mode none

# HTTPS with a self-signed certificate (browsers will warn; fine for a LAN).
sudo ./deploy/setup-nginx.sh --public-host node.lan --tls-mode self-signed

# Internet-facing, Let's Encrypt, two hostnames.
sudo ./deploy/setup-nginx.sh \
  --public-host cluster.example.net --public-aliases www.cluster.example.net \
  --tls-mode letsencrypt --email you@example.net

# Same, plus a separate console hostname.
sudo ./deploy/setup-nginx.sh \
  --public-host cluster.example.net --sysop-host sysop.cluster.example.net \
  --tls-mode letsencrypt --email you@example.net
```

### What it does

1. Installs `nginx` and `openssl` (and `certbot` with its nginx plugin for
   Let's Encrypt) if they are missing.
2. Backs up every nginx file it is about to touch. If anything fails, it puts
   them all back and reloads nginx, so a failed run leaves the old site
   working.
3. Removes the distribution's default site, and replaces earlier per-app
   sites that would serve the same hostnames twice
   (`sites-enabled/pycluster`, `pycluster.conf`, `pycluster-public`, ...).
4. Writes `/etc/nginx/conf.d/pycluster-public.conf` (and
   `pycluster-sysop.conf`, a placeholder unless `--sysop-host` is given).
5. Refuses to continue if something other than nginx already holds ports
   80/443.
6. Opens HTTP/HTTPS in firewalld or ufw when either is active, and sets the
   SELinux boolean nginx needs on enforcing systems.
7. Tests the configuration (`nginx -t`), enables and restarts nginx.
8. For Let's Encrypt, runs `certbot --nginx --redirect` for each site, which
   adds the 443 server and the HTTP-to-HTTPS redirect. Renewal is handled by
   certbot's own timer.

The URL layout it writes:

| Path | Goes to |
|---|---|
| `/admin`, `/admin/`, `/sysop` | `302` to `/sysop/` |
| `/sysop/...` | SysOp console listener, with `/sysop` removed |
| everything else | Public listener |
| on `--sysop-host`: `/` | `302` to `/sysop/` |

WebSocket upgrades are passed through on every path.

### After nginx is in place

Bind both listeners back to loopback if they were opened for direct access,
then restart pyCluster:

```toml
[web]
host = "127.0.0.1"

[public_web]
host = "127.0.0.1"
```

### TLS modes in short

- `none`: plain HTTP on port 80. Fine on a private LAN or Tailscale.
- `self-signed`: HTTPS with a certificate made on the spot (valid 825 days,
  in `/etc/ssl/pycluster/`). Browsers warn until you trust it.
- `letsencrypt`: a real certificate. The hostname must resolve to this host
  and port 80 must be reachable from the internet for the challenge.

### Troubleshooting

- `ports 80,443 are already used by another service`: something else (Apache,
  another proxy) holds them. Stop it or use an external proxy.
- `502 Bad Gateway`: nginx is up but pyCluster is not listening on the port it
  proxies to. Check `systemctl status pycluster pyclusterweb` and the
  `[web]`/`[public_web]` ports, or pass `--web-port`.
- The console loads but every action fails: open it at `/sysop/` (with the
  trailing slash); `/sysop` redirects there.
- Re-running the script is safe; it rewrites the same files.
- `sudo ./deploy/doctor.sh` checks both listeners and nginx.
