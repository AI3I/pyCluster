# RF Interface (Dire Wolf)

pyCluster can offer the cluster to users on packet radio. It runs AX.25 connected mode
through a KISS TCP TNC such as Dire Wolf, and a station that connects to the node's RF
callsign gets an ordinary cluster session: spots, `sh/dx`, talk, announcements and the
rest.

Cluster node links are **not** offered over RF; link nodes over the Internet.

## Logging in

- The station's AX.25 callsign is the login. No password, email or one-time-code
  prompts go over the air; they would be sent in clear text.
- Blocked and locked accounts are refused, as on Telnet.
- If the node requires registration, unregistered callsigns are told to register by
  Telnet or on the web first.
- A callsign registered as a cluster node is refused.
- **RF sessions never get SysOp rights.** An AX.25 callsign is trivially spoofed, so while
  a callsign has an RF session open, it has plain user rights whatever its account says.
- RF users follow the same access rules as Telnet users. By default an unregistered
  callsign can read spots but not post them.
- Live RBN skimmer spots are not pushed to RF users; they would swamp a 1200-baud
  channel. RF users can still look them up with commands.

## Setting it up

In the System Operator console, open **RF Interfaces**, **Dire Wolf** sub-tab. Saving there
writes the `[rf]` section of `pycluster.local.toml` and restarts the RF interface, with
no pyCluster restart needed. Changing only spot settings applies without dropping
connected users. The same settings in TOML:

```toml
[rf]
enabled = true
kiss_host = "127.0.0.1"
kiss_port = 8001          # Dire Wolf KISSPORT
kiss_channel = 0
node_call = "N0CALL-2"    # callsign-SSID users connect to (default: the node call)
paclen = 128
maxframe = 4
# Sent to Dire Wolf on every connect; 0 leaves Dire Wolf's own value.
txdelay_ms = 300
txtail_ms = 0
persist = 0
slottime_ms = 0
direwolf_conf = "/etc/direwolf.conf"   # read-only, for the console checks
# Spot pacing (see below)
spot_pacing = true
spot_batch_size = 8
spot_max_wait = 90
spot_min_gap = 60
spot_max_age = 300
spot_yield = true
spot_yield_seconds = 20
```

The console panel also shows:
- the KISS connection state and the connected RF users;
- the timing in direwolf.conf next to what pyCluster sends;
- warnings for problems such as a KISSPORT mismatch, a MYCALL that differs from this
  node, or no PTT.

**Apply Timing Now** sends the timing without a restart. Dire Wolf accepts several KISS
clients at once, so pyCluster can share a TNC with pyPBBS or pyAPRS. Give each
application its own SSID.

## Spot pacing

A busy cluster produces spots faster than a 1200-baud channel should carry them, and
other stations need the channel too. pyCluster rations the live spots it sends to RF
users:

- **Bursts:** spots wait until `spot_batch_size` are queued for any user, or until the
  oldest has waited `spot_max_wait` seconds. Then every RF user's queued spots go out
  back to back, so the channel has one busy period instead of one per user. Each user's
  batch is one write, so AX.25 packs several spots into each frame and sends up to
  MAXFRAME frames per key-up.
- **Quiet gaps:** at most one burst every `spot_min_gap` seconds.
- **Yield to traffic:** while the channel has carried other traffic within
  `spot_yield_seconds`, bursts hold off. That includes users' commands, and data,
  connects or disconnects from any station. When the channel goes quiet, the held spots
  go out in one batch of up to twice the normal size. Acknowledgements of pyCluster's
  own frames do not count as traffic.
- **Stale spots:** a spot that has waited longer than `spot_max_age` seconds is dropped,
  not sent late. A backlog would tie up the channel long after a pileup ends.

Command replies are never held back. While pacing is on, its settings have minimums:
batch 2, waits and gaps 15 s, yield 5 s, age 60 s. Setting `spot_pacing = false` gives
broadcast mode: every spot goes to every RF user as it arrives, with only the stale-spot
limit still applied. The console shows a warning while pacing is off.
