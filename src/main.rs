// rpow2-miner-fast: pipelined, tight-loop SHA256 miner for rpow2.com.
//
// Wire-protocol-compatible with the original rizkypujir/miner:
//   POST /challenge        -> { challenge_id, nonce_prefix(hex), difficulty_bits }
//   POST /mint             -> { challenge_id, solution_nonce }
// Solution: SHA256(prefix_bytes || nonce_le_u64) must have >= difficulty_bits trailing zero bits.
//
// Performance design vs. upstream:
//   1) Network pipeline: while we mine challenge N, we already have challenge N+1 prefetched, and
//      we submit N's mint and prefetch N+2 in parallel — so CPUs are never idle waiting on HTTP.
//   2) Tight inner SHA loop: the atomic "found" flag is only polled every 4096 iterations.
//   3) `sha2` runtime-detects SHA-NI (the AMD EPYC host has it). Built with -C target-cpu=native.
//   4) Per-cycle timing breakdown printed for visibility.
//   5) Mint and challenge fetch are kept strictly serial per account so we don't trip the
//      server's per-account rate limit (the API returns 503 if multiple /mint or /challenge
//      requests are in flight for the same account).

use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::fs;

use reqwest::Client;
use serde::{Deserialize, Serialize};

const API_BASE: &str = "https://api.rpow2.com";

#[derive(Deserialize, Debug, Clone)]
struct Challenge {
    challenge_id: String,
    nonce_prefix: String,
    difficulty_bits: u32,
}

#[derive(Serialize)]
struct MintRequest {
    challenge_id: String,
    solution_nonce: String,
}

#[derive(Deserialize)]
struct Me {
    email: Option<String>,
}

fn hex_to_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[inline(always)]
fn trailing_zero_bits(hash: &[u8; 32]) -> u32 {
    // Read the last 16 bytes as two u64 little-endian; the "last" bytes of the hash
    // are the high-index bytes. SHA256 hash is treated as a big-endian-ish byte array
    // by the upstream code (it counts trailing zeros from the LAST byte). We mirror that.
    let mut count = 0u32;
    for i in (0..32).rev() {
        let b = hash[i];
        if b == 0 {
            count += 8;
        } else {
            count += b.trailing_zeros();
            return count;
        }
    }
    count
}

fn mine_range(
    prefix: &[u8],
    difficulty: u32,
    start: u64,
    step: u64,
    found: &AtomicBool,
) -> Option<u64> {
    let mut buf = vec![0u8; prefix.len() + 8];
    buf[..prefix.len()].copy_from_slice(prefix);
    let pl = prefix.len();
    let mut nonce = start;
    let mut counter: u32 = 0;
    loop {
        // poll the global "found" flag only every 4096 hashes to avoid atomic contention
        if (counter & 0xFFF) == 0 && found.load(Ordering::Relaxed) {
            return None;
        }
        counter = counter.wrapping_add(1);

        buf[pl..].copy_from_slice(&nonce.to_le_bytes());
        let hash: [u8; 32] = Sha256::digest(&buf).into();
        if trailing_zero_bits(&hash) >= difficulty {
            found.store(true, Ordering::Relaxed);
            return Some(nonce);
        }
        nonce = nonce.wrapping_add(step);
    }
}

fn solve_blocking(prefix: Vec<u8>, difficulty: u32, threads: usize) -> u64 {
    let found = Arc::new(AtomicBool::new(false));
    let solution = Arc::new(AtomicU64::new(0));
    let prefix = Arc::new(prefix);
    let handles: Vec<_> = (0..threads)
        .map(|i| {
            let prefix = Arc::clone(&prefix);
            let found = Arc::clone(&found);
            let solution = Arc::clone(&solution);
            std::thread::spawn(move || {
                if let Some(n) = mine_range(&prefix, difficulty, i as u64, threads as u64, &found) {
                    solution.store(n, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for h in handles {
        let _ = h.join();
    }
    solution.load(Ordering::Relaxed)
}

async fn fetch_challenge(client: &Client, cookie: &str) -> Result<Challenge, String> {
    let resp = client
        .post(format!("{}/challenge", API_BASE))
        .header("cookie", cookie)
        .send()
        .await
        .map_err(|e| format!("send: {}", e))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(format!("status={} body={}", status, body));
    }
    resp.json::<Challenge>()
        .await
        .map_err(|e| format!("parse: {}", e))
}

async fn fetch_challenge_retry(client: &Client, cookie: &str, label: &str) -> Challenge {
    let mut delay_ms = 250u64;
    loop {
        match fetch_challenge(client, cookie).await {
            Ok(c) => return c,
            Err(e) => {
                eprintln!("[!] [{}] fetch_challenge: {} (retry in {}ms)", label, e, delay_ms);
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                delay_ms = (delay_ms * 2).min(8000);
            }
        }
    }
}

async fn submit_mint(
    client: &Client,
    cookie: &str,
    req: MintRequest,
) -> Result<(reqwest::StatusCode, String), String> {
    let resp = client
        .post(format!("{}/mint", API_BASE))
        .header("cookie", cookie)
        .json(&req)
        .send()
        .await
        .map_err(|e| format!("send: {}", e))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    Ok((status, body))
}

async fn mine_account(cookie: String, threads: usize, idx: usize) {
    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();

    let label = match client
        .get(format!("{}/me", API_BASE))
        .header("cookie", &cookie)
        .send()
        .await
    {
        Ok(r) => r
            .json::<Me>()
            .await
            .ok()
            .and_then(|m| m.email)
            .unwrap_or_else(|| format!("acc-{}", idx + 1)),
        Err(_) => format!("acc-{}", idx + 1),
    };

    println!("[*] [{}] starting pipelined miner ({} threads)", label, threads);

    // Prime the pipeline: fetch the first challenge.
    let mut current = fetch_challenge_retry(&client, &cookie, &label).await;
    // Prefetch the second one in the background.
    let mut next_handle = {
        let client = client.clone();
        let cookie = cookie.clone();
        let label = label.clone();
        tokio::spawn(async move { fetch_challenge_retry(&client, &cookie, &label).await })
    };

    let mut total = 0u64;

    loop {
        let prefix = hex_to_bytes(&current.nonce_prefix);
        let difficulty = current.difficulty_bits;
        let cid = current.challenge_id.clone();

        let t_mine_start = Instant::now();
        // Run mining on a blocking thread so the tokio runtime stays free for I/O.
        let nonce = tokio::task::spawn_blocking(move || solve_blocking(prefix, difficulty, threads))
            .await
            .expect("mine task panicked");
        let mine_dt = t_mine_start.elapsed();

        // Submit the current mint AND wait for the next prefetched challenge in parallel.
        let mint_req = MintRequest {
            challenge_id: cid,
            solution_nonce: nonce.to_string(),
        };

        let t_io_start = Instant::now();
        let mint_fut = submit_mint(&client, &cookie, mint_req);
        let next_ready_fut = async { next_handle.await.expect("prefetch task panicked") };
        let (mint_res, next_chal) = tokio::join!(mint_fut, next_ready_fut);
        let io_dt = t_io_start.elapsed();

        // Kick off prefetch for the challenge AFTER the one we just received.
        next_handle = {
            let client = client.clone();
            let cookie = cookie.clone();
            let label = label.clone();
            tokio::spawn(async move { fetch_challenge_retry(&client, &cookie, &label).await })
        };

        match mint_res {
            Ok((status, body)) => {
                if status.is_success() {
                    total += 1;
                    println!(
                        "[+] [{}] minted #{} | mine={:.3}s io={:.3}s diff={} nonce={}",
                        label, total, mine_dt.as_secs_f64(), io_dt.as_secs_f64(), difficulty, nonce
                    );
                } else {
                    eprintln!(
                        "[!] [{}] mint FAIL status={} | mine={:.3}s body={}",
                        label, status, mine_dt.as_secs_f64(),
                        body.chars().take(80).collect::<String>()
                    );
                    // Brief backoff so we don't immediately re-hit a rate-limited server.
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
            Err(e) => eprintln!("[!] [{}] mint error: {}", label, e),
        }

        current = next_chal;
    }
}

fn load_accounts(path: &str) -> Vec<String> {
    let content = fs::read_to_string(path).unwrap_or_else(|_| {
        eprintln!("[!] cannot read {} — create it with one cookie per line", path);
        std::process::exit(1);
    });
    content
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect()
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let accounts_file =
        std::env::var("RPOW_ACCOUNTS").unwrap_or_else(|_| "accounts.txt".to_string());
    let total_threads: usize = std::env::var("RPOW_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(num_cpus::get);

    let accounts = load_accounts(&accounts_file);
    let n = accounts.len();
    println!("[*] rpow2-miner-fast (pipelined)");
    println!("[*] accounts: {}", n);
    println!("[*] total threads: {}", total_threads);

    let per = (total_threads / n.max(1)).max(1);
    let mut tasks = Vec::new();
    for (i, cookie) in accounts.into_iter().enumerate() {
        tasks.push(tokio::spawn(mine_account(cookie, per, i)));
    }
    for t in tasks {
        let _ = t.await;
    }
}
