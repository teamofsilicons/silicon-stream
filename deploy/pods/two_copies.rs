//! The test program of `two-copies.sh`. It runs in a container next to two copies of the server
//! and plays everybody else: people in rooms, the neighbours and the load balancers.
//!
//!     two-copies --list      the parts, one per line: name and what it checks
//!     two-copies PART        one part, in its own small world
//!
//! A part panics at the first thing that is wrong.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::result_large_err)]

#[path = "two_copies/api.rs"]
mod api;
#[path = "two_copies/measure.rs"]
mod measure;
#[path = "two_copies/neighbours.rs"]
mod neighbours;
#[path = "two_copies/parts.rs"]
mod parts;
#[path = "two_copies/person.rs"]
mod person;
#[path = "two_copies/slow.rs"]
mod slow;
#[path = "two_copies/world.rs"]
mod world;

use std::process::ExitCode;

use person::Way::{Quic, Ws};

/// The parts: name, with how many copies it runs, whether it needs QUIC, and what it checks.
/// `two-copies.sh` reads this file too.
const PARTS: &str = include_str!("two_copies/parts.txt");

fn main() -> ExitCode {
    let wanted = std::env::args().nth(1).unwrap_or_default();
    if wanted == "--list" {
        print!("{PARTS}");
        return ExitCode::SUCCESS;
    }
    if !PARTS
        .lines()
        .any(|line| !line.starts_with('#') && line.split(' ').next() == Some(&wanted))
    {
        eprintln!("no such part: {wanted:?}. Try --list");
        return ExitCode::from(2);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        match wanted.as_str() {
            "saved" => parts::saved().await,
            "move-data" => parts::move_data().await,
            "api" => api::every_call().await,
            "ws" => parts::everybody_gets_everything(&[Ws]).await,
            "quic" => parts::everybody_gets_everything(&[Ws, Quic]).await,
            "restart" => parts::restart(Ws).await,
            "restart-quic" => parts::restart(Quic).await,
            "race" => parts::race(&[Ws]).await,
            "race-quic" => parts::race(&[Quic, Ws]).await,
            "stop" => parts::stop(Ws).await,
            "stop-quic" => parts::stop(Quic).await,
            "limit" => parts::limit().await,
            "kill" => parts::kill(Ws).await,
            "kill-quic" => parts::kill(Quic).await,
            "pause" => parts::pause(Ws).await,
            "pause-quic" => parts::pause(Quic).await,
            "listen" => parts::listen().await,
            "inner" => parts::inner().await,
            "measure-idle" => measure::idle().await,
            "measure-sends" => measure::sends().await,
            "measure-website" => measure::website().await,
            other => panic!("{other} is in parts.txt, but nothing runs it"),
        }
    });
    println!("passed");
    // Not after `main`: the thread that waits for stdin would hold the program open.
    std::process::exit(0);
}
