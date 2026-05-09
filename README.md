# mining-rpow2

Pipelined Rust miner for [rpow2.com](https://rpow2.com). Wire-protocol-compatible with the
upstream [`rizkypujir/miner`](https://github.com/rizkypujir/miner) but optimized for higher
mints/min on a single account.

## What's optimized vs upstream

1. **Network pipeline.** While we mine challenge `N` we already have `N+1` prefetched, and
   the `mint(N)` POST runs in parallel with `prefetch(N+2)` — so CPUs never sit idle on HTTP.
2. **Tight inner SHA loop.** The atomic "found" flag is polled only every 4096 hashes
   (instead of every iteration), removing inter-thread cache-line ping-pong from the hot path.
3. **SHA-NI on supported CPUs.** The `sha2` crate runtime-detects SHA-NI; we build with
   `-C target-cpu=native` + `lto = "fat"` for maximum codegen.
4. **Per-cycle timing.** Each successful mint logs `mine=...s io=...s` so you can tell
   whether you're CPU-bound or API-bound.
5. **Server-friendly.** Mint and challenge fetch are kept strictly serial per account
   (only one of each in flight) — the rpow2 API returns 503 if you try to parallelize per
   account, so we don't.

> **Bottleneck note.** Each `/challenge` and `/mint` round-trip on the rpow2 API costs
> roughly 1.5–7 s. With 25-bit difficulty the actual SHA work is ~30–500 ms on a modern
> CPU. So the realistic ceiling per account is around 7–10 mints/min regardless of how
> fast you make the SHA loop. To go beyond, run multiple accounts in `accounts.txt`.

## Setup

Requires Rust 1.85+ (for `edition2024` in transitive deps). Install/upgrade with:

```bash
rustup update stable
```

System packages on Ubuntu/Debian:

```bash
sudo apt-get install -y build-essential pkg-config libssl-dev
```

> The default features use `rustls-tls`, so OpenSSL is not strictly required for the
> binary — but it speeds up the dependency build a bit.

## Build

```bash
RUSTFLAGS="-C target-cpu=native" cargo build --release
```

The binary lands at `./target/release/rpow2-miner-fast`.

## Usage

1. Copy the example accounts file:

   ```bash
   cp accounts.txt.example accounts.txt
   ```

2. Open `accounts.txt` and replace `YOUR_COOKIE_VALUE_HERE` with your real
   `rpow_session` cookie value (one per line, one per account). To get the cookie:

   - Login to <https://rpow2.com> via the magic link sent to your email.
   - Open DevTools (F12) → Application → Cookies → `api.rpow2.com`.
   - Copy the value of the `rpow_session` cookie.

3. Run:

   ```bash
   ./target/release/rpow2-miner-fast
   ```

`accounts.txt` is in `.gitignore` — do not commit it.

## Config

| Env var | Default | Notes |
| --- | --- | --- |
| `RPOW_ACCOUNTS` | `accounts.txt` | Path to the accounts file |
| `RPOW_THREADS` | num CPUs | Total mining threads (split evenly across accounts) |

## Sample output

```
[*] rpow2-miner-fast (pipelined)
[*] accounts: 1
[*] total threads: 4
[*] [user@example.com] starting pipelined miner (4 threads)
[+] [user@example.com] minted #1 | mine=0.460s io=4.028s diff=25 nonce=25904311
[+] [user@example.com] minted #2 | mine=1.139s io=8.359s diff=25 nonce=65152309
[+] [user@example.com] minted #3 | mine=0.463s io=6.228s diff=25 nonce=26100879
```

`mine=` is wall-clock time spent hashing for that challenge. `io=` is wall-clock time
spent in `tokio::join!(mint, await_prefetched_next_challenge)`. If `io >> mine`, you are
API-bound (which is the common case).

## Running unattended

A simple cron-based supervisor (auto-restart on crash + 1-min status logging) is shown
below. Save the cookie to `~/mining-rpow2/accounts.txt` first. Adjust paths as needed.

```bash
# ~/rpow_supervise.sh
#!/usr/bin/env bash
set -u
BIN="$HOME/mining-rpow2/target/release/rpow2-miner-fast"
PID="$HOME/.rpow_miner.pid"
LOG="$HOME/rpow_miner.log"
if [ -f "$PID" ] && kill -0 "$(cat "$PID")" 2>/dev/null; then exit 0; fi
cd "$HOME/mining-rpow2" && nohup "$BIN" >> "$LOG" 2>&1 &
echo $! > "$PID"
```

Crontab line (runs every minute):

```
* * * * * /home/youruser/rpow_supervise.sh
```

## License

MIT.
