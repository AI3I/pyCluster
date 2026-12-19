# Node Linking

pyCluster supports direct node links and keeps compatibility-focused behavior for legacy cluster families.

## Concepts

### Transport Address

How pyCluster opens the connection.

Examples:

- `tcp://host:port`
- `pycluster://host:port?login=LOCALNODE-1&client=PEERNODE-1`
- `dxspider://host:port?login=LOCALNODE-1&client=PEERNODE-1`
- `kiss:///dev/ttyUSB0?baud=9600`
- `ax25://DESTCALL?source=MYCALL&via=DIGI1,DIGI2`
- `rf://PEERCALL-2?via=DIGI1` (packet radio through Dire Wolf; see RF Links below)

### Cluster Family

How pyCluster behaves after the connection is established.

Supported labels:

- `dxspider`
- `arcluster`
- `dxnet`
- `clx`
- `pycluster`

### Peer Account

Node linking is not only a transport setting. A peer also needs an account on the node it logs into.

For inbound links to this pyCluster node:

- create or update a local account for the remote node callsign, including SSID when used
- set that account's `node_family` to the expected cluster family, such as `pycluster` or `dxspider`
- set a password when the remote side is expected to authenticate with one
- make sure the account is not blocked and is allowed to log in through telnet/node-link access

For outbound links from this pyCluster node:

- the remote sysop must create the corresponding account for this node's login callsign
- the `login=` value in the DSN must match what the remote node expects
- the optional DSN `password=` value, or saved peer password, must match the remote account when the remote node requires authentication

A saved peer definition tells pyCluster how to connect. The peer account tells the receiving node who is allowed to connect and what node-family behavior to apply after login.

## Peer Roles

### Dial-out

Configured outbound peers.

These have:

- a transport address
- a family
- retry behavior
- optional peer password
- a matching account on the remote node for the local login callsign

### Accepted

Inbound peers that connect to the local node.

These do not require:

- a DSN/transport address on the local side
- local retry logic

They still require:

- a local account for the remote peer callsign
- a configured node family on that account
- any password or access policy required by the local node

## pyCluster DSN Example

```text
pycluster://example.net:7300?login=LOCALNODE-1&client=PEERNODE-1
```

If the remote peer requires a password:

```text
pycluster://example.net:7300?login=LOCALNODE-1&client=PEERNODE-1&password=secret
```

## DXSpider DSN Example

```text
dxspider://example.net:7300?login=LOCALNODE-1&client=PEERNODE-1
```

If the remote peer requires a password:

```text
dxspider://example.net:7300?login=LOCALNODE-1&client=PEERNODE-1&password=secret
```

Peers with the `dxspider`/`spider` cluster family receive legacy PC11 spot relay frames. pyCluster peers continue to receive PC61 relay frames.

When pyCluster sends PC18, its software field identifies `pyCluster <version>` rather than claiming to be DXSpider or borrowing DXSpider's presentation wording. The `5457` protocol field remains for wire-protocol compatibility. For outbound `dxspider://` connections, pyCluster records DXSpider's PC18 banner but does not answer with PC18 because DXSpider deliberately ignores that frame on inbound non-CC-Cluster links. The transport sends one PC20 to complete startup, followed by the legacy initialization frames.

Steady-state DXSpider liveness uses PC51 ping requests and replies. pyCluster does not send periodic PC20 frames to DXSpider peers because DXSpider interprets PC20 as completion of startup configuration and retransmits PC19/PC22 configuration in response. Native pyCluster links continue to use their existing PC20 heartbeat.

## RF Links (Dire Wolf)

pyCluster can link to other nodes over packet radio, using AX.25 connected mode
through a KISS TCP TNC such as Dire Wolf. Turn it on in the node configuration:

```toml
[rf]
enabled = true
kiss_host = "127.0.0.1"
kiss_port = 8001          # Dire Wolf KISSPORT
kiss_channel = 0
node_call = "N0CALL-2"    # callsign-SSID this node answers on RF (default: the node call)
paclen = 128
maxframe = 4
# Sent to Dire Wolf on every connect; 0 leaves Dire Wolf's own value.
txdelay_ms = 300
txtail_ms = 0
persist = 0
slottime_ms = 0
direwolf_conf = "/etc/direwolf.conf"   # read-only, for the sysop console checks
```

- **Dial-out:** give the peer a transport address `rf://PEERCALL-2`, or
  `rf://PEERCALL-2?via=DIGI1,DIGI2` through digipeaters. The cluster family works
  as on TCP links.
- **Accepted:** a station that connects to `node_call` is accepted only if its
  callsign is a registered peer account with a cluster node family; the AX.25 source
  address identifies it. Anyone else gets a short note to use Telnet and is
  disconnected.
- **Console:** Links shows an RF Links (Dire Wolf) panel. It has the KISS link state,
  the live RF links, and the timing in direwolf.conf next to what pyCluster sends.
  It also warns about problems such as a KISSPORT mismatch, a MYCALL that differs
  from this node, or no PTT. **Apply Timing Now** sends the timing without a restart.
- Dire Wolf accepts several KISS clients at once, so pyCluster can share a TNC
  with pyPBBS or pyAPRS. Give each application its own SSID.

## pyCluster Protocol Discovery

pyCluster reserves the `PY` frame family for pyCluster-to-pyCluster extensions. The feature is enabled by default through `[py_protocol].enabled` and is attempted only on an authenticated link whose configured peer family is pyCluster or whose remote PC18 positively identifies pyCluster. A System Operator can disable the protocol or any sharing category, and link policy rejects `PY` traffic on every non-pyCluster peer profile.

For links between capable pyCluster nodes, PY is the preferred protocol for every capability it defines. An explicitly configured `pycluster` peer family is treated as an authenticated operator assertion: the node sends its PC18 identity and immediately initiates PY00 without waiting for the remote PC18. The returned PY00 must still match the authenticated peer callsign and advertise compatible capabilities. Unconfigured inbound and unknown-family peers must positively identify through PC18 before PY is attempted. PC remains the fallback when PY is disabled, unsupported, or fails negotiation, and remains the operational transport for spots, announcements, chat, mail, and routing families that do not yet have a PY equivalent. pyCluster does not suppress those PC families until a negotiated PY replacement provides equivalent behavior and delivery guarantees.

Protocol version 2 begins with a direct-peer hello:

```text
PY00^2^HELLO^BASE64URL-JSON
```

`PY00` is the only bootstrap frame and is sent at most once per connection in each direction. Its canonical structured payload advertises the authenticated node callsign, pyCluster software version, a connection session UUID, implemented capabilities, UTC epoch, and frame-size, record-count, and hop limits. The receiving node validates the advertised callsign against the authenticated peer. Both sides calculate the capability intersection and use the minimum limits advertised by either peer; every other `PY` family is rejected until that reciprocal negotiation completes. `PY00` is never relayed.

PY protocol v2 begins with pyCluster 1.0.16 and deliberately does not negotiate with the experimental v1 wire format. PC protocols keep peer links operational during a rolling upgrade; richer PY exchange starts after both peers run a v2-capable release.

`PY99` carries bounded errors for unsupported or malformed post-negotiation frames when both sides advertise `py99-error`. A node does not answer malformed `PY00` or `PY99` with another error, preventing error loops.

Peers that both advertise `session-binding` carry every post-handshake family
inside a `PY11 FRAME` envelope. The envelope identifies the sender's current
PY00 session UUID and a strictly increasing connection-local sequence number.
Frames from an earlier session, duplicate or reordered sequences, nested
envelopes, and unwrapped post-handshake frames are rejected. A 1.0.16 peer does
not advertise this capability, so both sides continue using ordinary PY v2
frames and retain rolling-upgrade compatibility.

`PY01` carries a direct peer's NODEINFO record when both sides negotiate `node-info` and the sending operator enables `share_node_info`. The structured record contains the authenticated node callsign, stable installation UUID, monotonic content sequence, pyCluster version, explicitly configured public web URL, locator/QTH, configured contact, enabled-service names, capabilities, direct pyCluster neighbor calls, update time, and expiry. It contains no bind address or inferred URL. Lower sequences, changed content at the same sequence, expired records, excessive future timestamps, and callsign mismatches are rejected. A changed installation UUID is retained as a direct identity transition for operator review.

When `share_topology` is enabled and both peers negotiate `topology-digest`, `topology-records`, and `request`, topology reconciliation uses three additional frames:

- `PY02 TOPOLOGY_DIGEST` sends paged identity, sequence, content-digest, and expiry summaries rather than full records. Each exchange has a unique snapshot ID and ordered page numbers; receivers wait for the final page before requesting details and reject missing, reordered, or duplicate pages.
- `PY10 REQUEST` asks only for missing, changed-identity, newer-sequence, or conflicting-digest records.
- `PY11 FRAME` binds post-handshake traffic to the negotiated connection session when both peers support it.
- `PY03 TOPOLOGY_RECORDS` returns only requested records in batches bounded by both `max_records_per_frame` and `max_frame_bytes`.
- `PY12 PROBE` provides nonce-matched request/reply liveness and round-trip timing for the current session.
- `PY13 WITHDRAW` promptly removes a departed route. It is accepted only when the reporter is the authenticated peer and both the node ID and stored `learned_from` owner match that peer.

Each node persists its own known-node catalog and up to four independently learned routes per origin. Direct observations outrank relayed reports while the direct record remains valid; otherwise the shortest, newest live alternate is promoted without waiting for another exchange. Origin sequences cannot move backward, and changed content at the same sequence is rejected. A received relayed record increments its hop count and is dropped above `max_hops`. Records expire at their origin-provided time and are pruned locally. A node does not advertise a learned record back to the peer it came from. Digests are exchanged on connection, after learned changes, and periodically at `refresh_seconds` with per-peer jitter; rapid connection changes are debounced into one refresh and unchanged full records are never flooded. This provides eventual reported visibility without claiming a central or perfectly authoritative network view. Origin-owned direct-neighbor lists let each node derive a leased, reported connectivity graph without a registry. Clean withdrawals accelerate removal; expiry remains the fallback after abrupt failures.

Digest reconciliation is route-owner-aware. When a second peer advertises an
identical current origin record, the receiver requests it unless that exact
peer-owned candidate already exists; an advertisement from one peer never
refreshes a different peer's route lease.

The remaining implemented version 2 metadata families are direct-peer, read-only summaries:

- `PY04 HEALTH` reports aggregate node/service state and the health of the link carrying the frame. It includes bounded receive/transmit times, quiet/flapping indicators, reconnect state, and an error category, never raw errors or logs.
- `PY05 DATASETS` reports CTY.DAT, wpxloc.raw, and KEPS version/date, modification time, stale state, and availability status. It does not transfer dataset contents or local file paths.
- `PY06 RBN_STATUS` reports whether RBN is enabled, explicitly named modes, feed/connection counts, last spot time, recent one-minute ingest rate, and queue state. It never carries feed credentials, hosts, ports, commands, or spot records.
- `PY07 NOTICE` reports a dedicated operator-controlled normal, maintenance, upgrading, degraded, or testing notice with monotonic sequence, explicit active/cancel state, creation time, and expiry. It is separate from the MOTD and never forwards arbitrary local text implicitly.
- `PY08 POLICY` reports boolean registration, email-verification, MFA, and public/anonymous web availability. It contains no user-specific policy, account, or registration data.
- `PY09 CLOCK` reports UTC epoch, process uptime, and process boot time. The receiver records an observed offset; it does not adjust either node's clock.
- `PY14 NEIGHBORS` reports the callsign, software family, identified version string, and link state of the non-pyCluster cluster nodes this node links to directly. pyCluster neighbors already travel in `PY01` `direct_peers`; this covers the rest of the network a node touches, so a PY peer can see beyond the pyCluster island. Families are limited to `dxspider`, `arcluster`, `dxnet`, `clx`, and `unknown`; a peer whose PC18 banner matches nothing recognized is reported as `unknown` rather than guessed at. A PC18 observation outranks the configured peer profile, which is only an operator assertion. The frame reports only links the sender holds itself and is never relayed, so every record carries exactly one hop of provenance and no node can launder a third party's claim. It carries no transport, host, port, password, or user data.
- `PY15 SECURITY_ADVISORY` is opt-in with the `security-advisory` capability and `share_security_advisories=false` by default. Five credential or malformed-callsign failures from one public IPv4 address or IPv6 /64 within five minutes create a direct report. The frame includes origin, normalized address, service, bounded category, first/last times, count/window, sequence, creation/expiry, zero hop count, and whether the reporter has a local block. It excludes callsigns, passwords, request content, URLs, headers, logs, and private addresses. A receiving node accepts only a session-bound frame whose origin matches the authenticated peer; it does not relay reports or apply a block. Reports expire for protocol relevance within 30 minutes and are retained for 72 hours for SysOp review, subject to per-origin/address and total storage limits. Receive rate is limited to 12 reports per peer per minute in addition to the link byte cap. `GET /api/py-security-advisories` lists reports and `POST` supports explicit `block`, `unblock`, and `dismiss` actions; blocks use the local address-block mechanism and require a duration of 1–10080 minutes.

Each family has its own bilateral capability and local `share_*` control. These records are sent after negotiation and refreshed no more often than five minutes (or the lower configured `refresh_seconds`). Receivers enforce the authenticated callsign, future-time tolerance, bounded expiry, strict fields and enums, and frame/rate limits. The latest direct-peer records are persisted and exposed under the peer's `proto.py` object in the authenticated SysOp `/api/peers` response.

Inbound and outbound `PY` frames are capped by `max_frame_bytes` and `max_bytes_per_minute`. Negotiation state and rate windows reset on reconnect. Oversized, excessive, unauthenticated, disabled, profile-mismatched, and unnegotiated frames are dropped and counted in peer policy diagnostics.

The `[py_protocol]` controls provide conservative boundaries for implemented and later frame families:

- `share_node_info`, `share_topology`, `share_health`, `share_datasets`, `share_rbn_status`, `share_policy`, `share_clock`, `share_neighbors`, `share_notices`, and `share_security_advisories` govern what this node may advertise.
- `max_hops`, `max_records_per_frame`, `refresh_seconds`, and `record_ttl_seconds` constrain topology reconciliation.
- No PY frame contains passwords, tokens, private keys, users, mail, registration records, logs, private addresses, full RBN spot streams, or remote configuration mutations.

Authenticated SysOps can inspect the durable local catalog through `GET /api/py-nodes`. The response labels each record as `local`, `direct`, or `reported` and includes its source, learned-from peer, alternate-route count, hop count, first/last seen times, and expiry. It also identifies unknown neighbors and one-sided links reported by only one endpoint; these are diagnostics, not proof that either node is misconfigured.

`GET /api/py-nodes/routes?call=NODE-CALL` returns the live bounded route set for one node and marks the materialized selection. The route-detail endpoint is authenticated and does not expose the route catalog on the public web surface.

`GET /api/py-nodes/export` returns an authenticated, versioned JSON snapshot of
the live known-node catalog and every retained route. It contains only the same
bounded topology metadata available in Protocol Health and excludes peer
transport addresses, credentials, tokens, user data, logs, and runtime
configuration.

The authenticated peer API exposes connection-session frame and byte counters
by wire family. Protocol Health summarizes PY traffic and rejected-frame
reasons and assigns an explicit conformance verdict such as `pass`, `partial`,
`compatible`, `no-response`, `disabled`, `ineligible`, or `offline`. These
diagnostics describe local evidence only: silence after PY00 is never claimed
as proof that the remote operator disabled PY.

The public cluster endpoint publishes only live local links and unexpired, operator-enabled PY topology records. Saved/down peer configuration and old node-user login history remain private to the SysOp interface and are not presented as current network membership.

The SysOp Known pyCluster Nodes table also merges direct peers positively
identified by PC18. This lets an operator see that a connected peer is running
pyCluster even when the private protocol is disabled on either end. Such a row
is labeled `identified` and explicitly distinguishes locally disabled PY,
an absent or invalid `PY00` handshake, and a negotiated link that has not
supplied `PY01` NODEINFO. The PC18 software version is descriptive only: a
validated `PY00` proves private-protocol support, and its advertised capability
list is authoritative. Each connection records its own PY00 transmit and valid
receive times, preventing a successful old session from making a new session
look negotiated. Silence after a transmitted PY00 is reported as no valid
response rather than being misclassified as proof that the remote node disabled
or rejected PY. The identified-only row is
not inserted into the durable topology catalog until a validated NODEINFO
record is received.

On a later valid handshake, pyCluster compares the peer's advertised capability
set with its preceding session and reports capabilities that disappeared. A
change to the stable NODEINFO node UUID is separately retained and warned as an
identity replacement; the per-connection PY session UUID is expected to change
and does not trigger that warning.

The SysOp Node Settings > pyCluster Protocol view provides PY sharing controls, field-level NODEINFO privacy, a shared-metadata preview, and the structured network-notice editor. Protocol Health provides the Known pyCluster Nodes catalog and live protocol diagnostics. Sharing-policy changes apply locally immediately; existing links renegotiate newly enabled capabilities after reconnect.

Outbound PC92 path advertisements are sanitized when `node.public_ip_address`, `node.public_ipv6_address`, or a detected global interface address is available. Private, loopback, link-local, `localhost`, and otherwise non-public IPv4/IPv6 literals in outbound PC92 payload fields are replaced with the same-family public address before transmission. Locally generated PC61 spot and PC93 chat/bulletin relays use the same configured-or-detected public address selection for their IP fields.

RBN/skimmer reports are a local live feed and are not forwarded over cluster peer links. This applies both to reports read from a configured RBN connection and reports recognized as RBN after arriving from a peer. Ordinary human-posted cluster spots continue to follow the configured peer relay policy.

Outbound peer passwords are stored separately from transport addresses. The SysOp peer API and editor never return a saved password; they expose only whether one exists. Leaving the password field blank while editing preserves the saved secret, and Connect resolves a missing password from the saved peer record. Entering a new password replaces the saved value.

## Operator Views

Useful visibility commands:

- `show/links`
- `show/node`
- `show/connect`

Useful sysop commands:

- `sysop/peeraccount add <peer-call> <pycluster|dxspider|dxnet|arcluster|clx>`
- `sysop/peeraccount password <peer-call> <password>`
- `sysop/peeraccount show <peer-call>`
- `sysop/peer show [peer]`
- `sysop/peer add <peer> <dsn> [profile]`
- `sysop/peer delete <peer>`
- `connect <peer> <dsn>`
- `disconnect <peer>`

In the System Operator web console, the `Peers and Links` editor now exposes `Cluster Family` as an explicit selector, including `pyCluster` for pyCluster-to-pyCluster links.

## Link Health Labels

Peer role and traffic direction are separate ideas:

- `Dial-out` means this node initiated the socket
- `Accepted` means the remote node connected inbound
- `connected` and `disconnected` describe whether a live socket exists
- `bidirectional`, `receive active`, `transmit active`, `idle`, and `connected quiet` describe recent traffic direction

Protocol-health labels such as stale, degraded, or flapping are based on received PC protocol freshness and configured thresholds. They do not automatically mean the transport socket is down.

## Notes

- pyCluster avoids silently guessing peer family/version
- explicit identity learned from protocol traffic is preferred over inference
- loop suppression is surfaced in operator views and policy-drop summaries
