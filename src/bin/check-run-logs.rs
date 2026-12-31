//! Runs the checks over logs that are already stored, and prints how many would pass.
//!
//! It only reads, unless `--remember` is given. Then the runs also get their training prints, so
//! that a copy of an older log is found too.
//!
//! Usage: check-run-logs [--remember] [how many of the newest runs, 500 by default]

#![allow(non_snake_case)]

use std::collections::BTreeMap;

use anyhow::Context;
use sqlx::postgres::PgPoolOptions;
use umamoe_ingest::{
    ingest::run_check::{replay, stored},
    r2::R2Client,
    workdir::WorkDir,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let is_remembering = arguments.iter().any(|argument| argument == "--remember");
    let count: i64 = match arguments
        .iter()
        .find(|argument| !argument.starts_with("--"))
    {
        Some(count) => count
            .parse()
            .context("the number of runs is not a number")?,
        None => 500,
    };

    let database_url = std::env::var("DATABASE_URL").context("DATABASE_URL is not set")?;
    let db = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    let r2 = R2Client::fromEnv().context("the R2 variables are not set")?;
    let work_dir = WorkDir::fromEnv();

    let mut verdicts: BTreeMap<(i32, &str), u32> = BTreeMap::new();
    let mut findings: BTreeMap<(i32, String), u32> = BTreeMap::new();
    let mut quiet: BTreeMap<i32, (u32, u32)> = BTreeMap::new();
    let mut shares: BTreeMap<i32, Vec<i32>> = BTreeMap::new();
    let mut unread = 0;
    for run in stored::newestRuns(&db, count).await? {
        let turns = match stored::readTurns(&r2, Some(&work_dir), &run).await {
            Ok(turns) if !turns.is_empty() => turns,
            Ok(_) => {
                unread += 1;
                continue;
            }
            Err(error) => {
                eprintln!("{}: {error}", run.run_id);
                unread += 1;
                continue;
            }
        };
        let replayed = replay(&turns, &run.result());
        let scenario = run.scenario_id;
        *verdicts
            .entry((scenario, replayed.verdict.asStr()))
            .or_default() += 1;
        for finding in &replayed.findings {
            *findings.entry((scenario, finding.name())).or_default() += 1;
        }
        let (exact, all) = quiet.entry(scenario).or_default();
        *exact += replayed.exact_turns;
        *all += replayed.quiet_turns;
        shares
            .entry(scenario)
            .or_default()
            .push(replayed.training_share);
        if is_remembering {
            stored::rememberPrints(&db, run.run_id, &replayed.prints).await?;
        }
    }

    for ((scenario, verdict), runs) in &verdicts {
        println!("scenario {scenario}: {runs} runs {verdict}");
    }
    for ((scenario, finding), runs) in &findings {
        println!("scenario {scenario}: {finding} in {runs} runs");
    }
    for (scenario, (exact, all)) in &quiet {
        println!("scenario {scenario}: {exact} of {all} trainings without an event gave exactly the offer");
    }
    for (scenario, shares) in &mut shares {
        shares.sort_unstable();
        let lowest = shares[shares.len() / 100];
        let middle = shares[shares.len() / 2];
        println!("scenario {scenario}: trainings gave {middle}% of all stats, and {lowest}% in the lowest runs");
    }
    if unread > 0 {
        println!("{unread} logs could not be read");
    }
    Ok(())
}
