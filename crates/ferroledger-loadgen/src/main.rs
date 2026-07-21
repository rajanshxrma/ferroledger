//! Load generator for the ferroledger transfer API. Seeds a pool of
//! accounts, then for each requested concurrency level spawns that many
//! tasks looping `POST /transactions` (random transfers within the pool)
//! for a fixed duration, merging per-task `hdrhistogram` latency
//! recordings into p50/p95/p99 + throughput + error count.

use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use hdrhistogram::Histogram;
use rand::seq::SliceRandom;
use rand::Rng;
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

/// Histogram bounds: 1 microsecond to 60 seconds, 3 significant figures.
const HIST_LOW_US: u64 = 1;
const HIST_HIGH_US: u64 = 60_000_000;
const HIST_SIG_FIGS: u8 = 3;

#[derive(Parser, Debug)]
#[command(
    name = "ferroledger-loadgen",
    about = "Load generator for the ferroledger transfer API"
)]
struct Args {
    /// Base URL of a running ferroledger server, e.g. http://127.0.0.1:8080
    #[arg(long)]
    url: String,

    /// Number of accounts to seed and transfer between.
    #[arg(long, default_value_t = 20)]
    accounts: usize,

    /// Comma-separated list of concurrency levels, e.g. "1,10,50,100,200"
    #[arg(long, value_delimiter = ',')]
    concurrency: Vec<usize>,

    /// Measurement duration per concurrency level, in seconds.
    #[arg(long, default_value_t = 15)]
    duration_secs: u64,

    /// Warmup duration per concurrency level, in seconds (results discarded).
    #[arg(long, default_value_t = 3)]
    warmup_secs: u64,
}

#[derive(Deserialize)]
struct AccountResponse {
    id: i64,
}

struct LevelResult {
    concurrency: usize,
    total_requests: u64,
    errors: u64,
    elapsed: Duration,
    histogram: Histogram<u64>,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    assert!(
        args.accounts >= 2,
        "--accounts must be at least 2 (need distinct transfer pairs)"
    );
    assert!(
        !args.concurrency.is_empty(),
        "--concurrency must list at least one level"
    );

    let client = Client::new();

    eprintln!("seeding {} accounts against {}", args.accounts, args.url);
    let account_ids = seed_accounts(&client, &args.url, args.accounts).await;
    eprintln!("seeded {} accounts", account_ids.len());

    let mut results = Vec::new();
    for &concurrency in &args.concurrency {
        eprintln!(
            "== concurrency {concurrency}: warming up for {}s ==",
            args.warmup_secs
        );
        run_phase(
            &client,
            &args.url,
            &account_ids,
            concurrency,
            Duration::from_secs(args.warmup_secs),
        )
        .await;

        eprintln!(
            "== concurrency {concurrency}: measuring for {}s ==",
            args.duration_secs
        );
        let result = run_phase(
            &client,
            &args.url,
            &account_ids,
            concurrency,
            Duration::from_secs(args.duration_secs),
        )
        .await;
        eprintln!(
            "   {} requests, {} errors, {:.1} req/s",
            result.total_requests,
            result.errors,
            result.total_requests as f64 / result.elapsed.as_secs_f64()
        );
        results.push(result);
    }

    print_markdown_table(&results);
}

async fn seed_accounts(client: &Client, base_url: &str, count: usize) -> Vec<i64> {
    let mut ids = Vec::with_capacity(count);
    for i in 0..count {
        let name = format!("loadgen-{}-{}", Uuid::new_v4(), i);
        let resp = client
            .post(format!("{base_url}/accounts"))
            .json(&json!({ "name": name }))
            .send()
            .await
            .expect("create account request failed");
        let account: AccountResponse = resp.json().await.expect("parse account response");

        // Fund the account generously so random transfers rarely fail on
        // insufficient funds during the measurement window.
        client
            .post(format!("{base_url}/transactions"))
            .json(&json!({
                "idempotency_key": Uuid::new_v4(),
                "kind": "deposit",
                "to_account_id": account.id,
                "amount_cents": 10_000_000i64,
            }))
            .send()
            .await
            .expect("seed deposit request failed");

        ids.push(account.id);
    }
    ids
}

async fn run_phase(
    client: &Client,
    base_url: &str,
    account_ids: &[i64],
    concurrency: usize,
    duration: Duration,
) -> LevelResult {
    let account_ids = Arc::new(account_ids.to_vec());
    let base_url = Arc::new(base_url.to_string());

    let phase_start = Instant::now();
    let deadline = phase_start + duration;

    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..concurrency {
        let client = client.clone();
        let account_ids = account_ids.clone();
        let base_url = base_url.clone();
        tasks.spawn(async move {
            let mut histogram =
                Histogram::<u64>::new_with_bounds(HIST_LOW_US, HIST_HIGH_US, HIST_SIG_FIGS)
                    .expect("valid histogram bounds");
            let mut total = 0u64;
            let mut errors = 0u64;

            while Instant::now() < deadline {
                // Scoped so the (non-Send) `ThreadRng` never lives across
                // the `.await` below, which would make this task's future
                // itself non-Send and reject it from `JoinSet::spawn`.
                let (from, to, amount) = {
                    let mut rng = rand::thread_rng();
                    let (from, to) = pick_distinct_pair(&account_ids, &mut rng);
                    let amount = rng.gen_range(1..=50);
                    (from, to, amount)
                };
                let request_start = Instant::now();
                let result = client
                    .post(format!("{base_url}/transactions"))
                    .json(&json!({
                        "idempotency_key": Uuid::new_v4(),
                        "kind": "transfer",
                        "from_account_id": from,
                        "to_account_id": to,
                        "amount_cents": amount,
                    }))
                    .send()
                    .await;
                let elapsed_us = request_start.elapsed().as_micros().max(1) as u64;
                total += 1;
                match result {
                    Ok(resp) if resp.status().is_success() => {
                        let _ = histogram.record(elapsed_us);
                    }
                    _ => errors += 1,
                }
            }
            (total, errors, histogram)
        });
    }

    let mut merged = Histogram::<u64>::new_with_bounds(HIST_LOW_US, HIST_HIGH_US, HIST_SIG_FIGS)
        .expect("valid histogram bounds");
    let mut total_requests = 0u64;
    let mut errors = 0u64;
    while let Some(res) = tasks.join_next().await {
        let (total, errs, hist) = res.expect("load task panicked");
        total_requests += total;
        errors += errs;
        merged.add(hist).expect("merge per-task histogram");
    }
    let elapsed = phase_start.elapsed();

    LevelResult {
        concurrency,
        total_requests,
        errors,
        elapsed,
        histogram: merged,
    }
}

fn pick_distinct_pair(account_ids: &[i64], rng: &mut impl Rng) -> (i64, i64) {
    loop {
        let a = *account_ids.choose(rng).expect("non-empty account pool");
        let b = *account_ids.choose(rng).expect("non-empty account pool");
        if a != b {
            return (a, b);
        }
    }
}

fn print_markdown_table(results: &[LevelResult]) {
    println!(
        "| Concurrency | Requests | Errors | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) |"
    );
    println!("|---|---|---|---|---|---|---|");
    for r in results {
        let throughput = r.total_requests as f64 / r.elapsed.as_secs_f64();
        let p50 = r.histogram.value_at_quantile(0.50) as f64 / 1000.0;
        let p95 = r.histogram.value_at_quantile(0.95) as f64 / 1000.0;
        let p99 = r.histogram.value_at_quantile(0.99) as f64 / 1000.0;
        println!(
            "| {} | {} | {} | {:.1} | {:.2} | {:.2} | {:.2} |",
            r.concurrency, r.total_requests, r.errors, throughput, p50, p95, p99
        );
    }
}
