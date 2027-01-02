# consolenode

**CONSOLE full node, built-in Stratum pool and JSON RPC server**, written in [Blood](https://github.com/anomalyco/blood).

CONSOLE is a proof-of-work cryptocurrency secured by **RandomX**. This repository is the chain node: it maintains the UTXO ledger, validates blocks and transactions with Ed25519 signatures, enforces difficulty retargeting and the emission schedule, relays blocks and transactions to peers, and serves a built-in XMRig-compatible Stratum pool for [consoleminer](https://github.com/qzjvk/consoleminer).

> Status: production-oriented reference node (v0.1.1). Reviewed for correctness; no external security audit. Run with real backups and test on a private chain before holding anything valuable.

## Chain parameters

| Parameter | Value |
|---|---|
| Ticker | `CONSOLE` (8 decimals, 1 CONSOLE = 100,000,000 atomic units) |
| Proof of work | RandomX (vendored tevador/RandomX v1.2.1, JIT + hardware AES) |
| Block target | 120 seconds |
| Difficulty retarget | every 60 blocks, clamped 0.25×–4× |
| Initial target | `0x00FF_FFFF_FFFF_FFFF` (adjustable in `spec.blood` for private chains) |
| Block subsidy | 50 CONSOLE base (halving every 500,000 blocks, tail 0.6 CONSOLE); temporary launch boost of 2,500 CONSOLE from height 621 until `SUBSIDY_BOOST_END` |
| Coinbase maturity | 10 blocks |
| Minimum relay fee | 0.0001 CONSOLE |
| Addresses | `console1` + 64-hex Ed25519 public key + 8-hex checksum (80 chars) |
| Signatures | Ed25519 over `sha256("CONSOLE-TXSIG-v1\n" + canonical tx body)` |
| RandomX seed | epoch seed = block hash at `((height-1) / 2048) * 2048` |
| Nonce position | bytes `39..43` of the 91-byte header blob (little-endian) |

### Transactions and ledger

Transparent UTXO model: each input spends a previous output and carries an Ed25519 signature from the output's address key; outputs pay an address an integer amount. `txid = sha256("CONSOLE-TX-v1\n" + canonical body)`. Double spends, immature coinbase spends, invalid signatures, below-minimum fees and duplicate inputs are rejected. Mempool admission also rejects input conflicts against pending transactions.

## Features

- **Full chain validation**: genesis, headers, PoW target, RandomX hash, seed hash, tx_root, coinbase reward (subsidy + fees), per-tx UTXO/signature/fee checks and maturity.
- **Durable storage**: atomic `chain.json` (tip, UTXO set, mempool, header index) plus `blocks/<height>.json`; crash-safe write ordering (block then chain).
- **Built-in Stratum pool** (`--stratum-port 3333`): XMRig/consoleminer compatible login/job/submit/keepalive, non-blocking multiplexed event loop (up to 128 concurrent miners), per-miner block templates, new-job pushes when the tip changes, stale-share rejection, coinbase paid to the miner's login address.
- **Swap-ready UTXOs**: conditional swap outputs encoded as `consoles1…` addresses: 2-of-2 claim/refund with absolute lock height (adaptor-signature swaps) and SHA-256 HTLC claim/refund paths; normal transactions and RandomX mining are unchanged.
- **HTTP JSON RPC + P2P** (`--port 18081`): wallet/node queries, transaction submission, block serving and peer sync.
- **Fast pending transactions**: mempool changes immediately invalidate and push fresh Stratum templates to connected miners, so new transactions enter the next block instead of waiting an extra block. Peer/mempool sync defaults to 1s.
- **Peer sync** (`--peer URL`): longest-chain pull, common-ancestor detection, automatic rollback/reorg rebuild, periodic sync, block push relay for newly accepted/mined blocks, and bidirectional mempool gossip (pending transactions are pulled from and pushed to every configured peer, so any connected node propagates submissions to miners).
- **Security headers** on all HTTP responses, loopback binds by default, bounded request bodies, strict address/amount validation.

## Quick start

Requires Linux x86-64, Blood 0.0.29 (`curl -fsSL https://blood-lang.org/install.sh | sh; export PATH="$HOME/.blood/bin:$PATH"`) and Clang 16+.

```sh
blood test
blood build --release main.blood -o bin/consolenode

# create genesis + chain state
./bin/consolenode init --data /var/lib/consolenode

# run node (HTTP RPC/P2P on 18081, Stratum pool on 3333)
./bin/consolenode run --data /var/lib/consolenode --port 18081 --stratum-port 3333

# check it
curl -s http://127.0.0.1:18081/health
./bin/consolenode status --data /var/lib/consolenode
```

Point a miner at it (wallet address must be a valid `console1…` address from consolewallet):

```sh
consoleminer -o 127.0.0.1:3333 -u console1<your-address> -t 8 --light
```

Remote mining through Cloudflare (TLS + WebSocket, multiple concurrent miners):

```sh
consoleminer -o wss://console.qzjvk.link -u console1<your-address> -t 4 --light
curl -s https://console.qzjvk.link/health
```

`deploy/stratum-ws-bridge.py` is a stdlib-only bridge listening on loopback; `cloudflared` exposes it at `console.qzjvk.link` (ingress `http://localhost:3334`), with `console.qzjvk.link` a proxied CNAME to the tunnel. It proxies the public wallet RPC (`/health`, `/v1/*` except `/v1/peers`) to the local node and relays WebSocket upgrades to the Stratum pool. `deploy/sites-server.py` serves `miner.qzjvk.link` (browser miner from `consoleminer/web`) and `docs.qzjvk.link` (plain HTML documentation from `docs-site/`) on `127.0.0.1:3335`. Run `deploy/systemd/console-stratum-ws.service` and `deploy/systemd/console-sites.service` as user units alongside the node.

- Browser miner: https://miner.qzjvk.link
- Docs: https://docs.qzjvk.link
- Explorer (node map + chain search): https://consoleexplorer.qzjvk.link
- Launch video: https://docs.qzjvk.link/launch.mp4
- Public node RPC / Stratum WSS / service info: https://console.qzjvk.link, https://console2.qzjvk.link, https://console3.qzjvk.link

Run an independent node peering with the public network:

```sh
./bin/consolenode init --data /var/lib/consolenode
./bin/consolenode run --data /var/lib/consolenode --port 18081 --stratum-port 3333 \
  --peer https://console.qzjvk.link \
  --peer https://console2.qzjvk.link \
  --peer https://console3.qzjvk.link \
  --poll-ms 1000
```

Peers are also configured with `CONSOLE_PEERS` (comma-separated) or the local-only `POST /v1/peers` endpoint. The public bridges expose the full P2P protocol (`GET /p2p/status`, `GET /p2p/block/{height}`, `POST /p2p/block`, `POST /p2p/tx`) so external nodes can bootstrap by pulling historical blocks, propagate their mined blocks and push transactions without any special allowlist. Local peer management (`/v1/peers`) stays loopback-only.

## HTTP API

| Method | Path | Purpose |
|---|---|---|
| GET | `/health`, `/v1/status` | height, tip/genesis hashes, target, supply, mempool, peers |
| GET | `/v1/balance/{address}` | confirmed / spendable / pending atomic balance |
| GET | `/v1/utxos/{address}` | UTXOs for address (txid, index, amount, height, coinbase) |
| GET | `/v1/block/{height}` | full block JSON |
| GET | `/v1/tx/{txid}` | transaction lookup (mempool or chain) |
| GET | `/v1/address/{address}/history` | confirmed on-chain history for an address (received/spent per tx) |
| GET | `/v1/mempool` | pending txids and transactions |
| POST | `/v1/tx` | submit signed transaction JSON → `{ok, txid}` |
| GET/POST | `/v1/peers` | list peers / add `{ "url": "http://host:port" }` |
| GET | `/p2p/status` | peer status (genesis, height, tip) — public via bridge |
| GET | `/p2p/block/{height}` | block for peer sync — public via bridge |
| POST | `/p2p/block` | submit block from peer — public via bridge (up to 4 MiB) |
| POST | `/p2p/tx` | submit tx from peer — public via bridge |

All amounts are integers in atomic units (8 decimals). Errors return `{ "ok": false, "error": "..." }` with an HTTP 4xx status.

## Configuration

| Flag | Env | Default | Purpose |
|---|---|---|---|
| `--data DIR` | `CONSOLE_DATA` | `data` | chain data directory |
| `--port N` | `CONSOLE_PORT` | `18081` | HTTP RPC + P2P port |
| `--bind ADDR` | `CONSOLE_BIND` | `127.0.0.1` | `0.0.0.0` to expose RPC/P2P |
| `--stratum-port N` | `CONSOLE_STRATUM_PORT` | `3333` | Stratum pool port |
| `--stratum-bind ADDR` | `CONSOLE_STRATUM_BIND` | `127.0.0.1` | `0.0.0.0` for LAN miners |

For remote miners, keep the node's Stratum bound to loopback and run `deploy/stratum-ws-bridge.py` (`STRATUM_WS_PORT=3334`, upstream `127.0.0.1:3333`) behind Cloudflare Tunnel at `console.qzjvk.link`; miners connect with `wss://console.qzjvk.link`.
| `--peer URL` (repeat) | `CONSOLE_PEERS` (comma-separated) | — | peers to sync from |
| `--poll-ms N` | `CONSOLE_POLL_MS` | `1000` | peer/mempool sync interval |

## Stratum protocol

XMRig/consoleminer line-delimited JSON:

- **login** → response `result.id`, `result.job` (`blob`, `job_id`, `target`, `seed_hash`, `height`, `algo: "rx/0"`). `login` must be a valid `console1…` address; it receives the block reward.
- **submit** (`id`, `job_id`, `nonce`, `result`) → validates RandomX hash, target and full block; accepted shares extend the chain and get a fresh job.
- **job** notifications are pushed to connected miners when the tip changes.
- **keepalived/keepalive** → `status: "KEEPALIVED"`.

The Stratum listener multiplexes non-blocking connections in one event loop (up to 128 concurrent miners); each miner login gets its own cached block template at the current tip, and accepted shares extend the chain and push fresh jobs to every connected miner. For public/remote miners use the WebSocket bridge (`wss://console.qzjvk.link`), which keeps the raw Stratum port private on loopback and adds TLS at Cloudflare's edge.

## Deployment

See `deploy/systemd/consolenode.service`, `deploy/systemd/console-stratum-ws.service`, `deploy/consolenode.env` and `deploy/stratum-ws-bridge.py`. The production host runs consolenode and the WebSocket bridge as user systemd services; Cloudflare Tunnel maps `console.qzjvk.link` to `http://localhost:3334` (bridge) and the node stays on `127.0.0.1:18081` / `127.0.0.1:3333`. Bind raw Stratum to `0.0.0.0` only behind a firewall; the HTTP API has no authentication in this release—keep `--bind 127.0.0.1` and put a reverse proxy with auth in front if exposing it.

Additional nodes can be run for peer-sync testing with `deploy/systemd/consolenode2.service` + `deploy/consolenode2.env` (RPC `18083`, Stratum `3337`, `CONSOLE_PEERS=http://127.0.0.1:18081`) and bridge `deploy/systemd/console-stratum-ws2.service` (`3336`, mapped to `console2.qzjvk.link`), plus `deploy/systemd/consolenode3.service` + `deploy/consolenode3.env` (RPC `18085`, Stratum `3338`, `CONSOLE_PEERS=https://console.qzjvk.link,https://console2.qzjvk.link`) and bridge `deploy/systemd/console-stratum-ws3.service` (`3339`, mapped to `console3.qzjvk.link`). Node 3 intentionally peers only through the public Cloudflare endpoints to continuously exercise the same path external operators use. All bridges expose the full public P2P endpoints; a newly started node with an empty data directory bootstraps from genesis and syncs to the tip.

## Layout

```text
spec.blood        wire types, addresses, canonical hashing, emission
chain.blood       UTXO state machine, tx/block validation, difficulty
store.blood       atomic data dir persistence, genesis, rollback rebuild
pow.blood         RandomX verification with reusable epoch cache
node.blood        in-memory node state, mempool, block templates, share submit
stratum.blood     built-in Stratum pool server
rpc.blood         HTTP JSON RPC + P2P endpoints (derived http.Api)
p2p.blood         peer sync / reorg rollback loop
main.blood        CLI (init/run/status/version/help)
vendor/           vendored librandomx.a + randomx.h + RandomX BSD license
deploy/systemd/   systemd units (node + Stratum WebSocket bridge) + env template
deploy/stratum-ws-bridge.py  WebSocket-to-Stratum bridge + public RPC proxy for Cloudflare Tunnel
deploy/sites-server.py  static site + API server for miner/docs/hash/consoleexplorer sites
docs-site/          plain HTML documentation served at docs.qzjvk.link
*_tests.blood     spec, signing, UTXO, genesis, fee/maturity tests
```

## Notes and limits

- **Privacy**: this release uses transparent UTXO amounts and Ed25519 keys (auditable, simple). It is a solid PoW chain foundation; RingCT/CLSAG stealth-address privacy is future work and the existing swap whitepaper references would need an updated chain adapter.
- **Reorg depth**: sync finds the common ancestor and rebuilds UTXO state from stored blocks; very deep reorgs are possible but expensive.
- **Mempool gossip** uses periodic pull/push reconciliation between configured peers; every node should list at least one reachable peer to stay connected (multi-hop propagation works across a connected peer graph). Stratum mining supports many concurrent miners locally and through the WSS bridge.
- Blood 0.0.29 is pre-alpha; native RandomX is linked through Blood FFI (trusted dependency, BSD-3-Clause).
