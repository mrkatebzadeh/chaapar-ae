// Copyright (C) 2025 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

use chaapar_client::net::{Client, ClientBuilder, NetKind, Proto};
use chaapar_client::ReplicaSelector;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use clap::{Parser, ValueEnum};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{sleep_until, Instant};

type KvClient = Client<KEY_SIZE, VALUE_SIZE>;
type AnyError = Box<dyn Error + Send + Sync>;
const KEYS: u64 = 64;
const QUEUE_DEPTH: usize = 8;

#[derive(Clone, Copy, ValueEnum)]
enum Mix {
    A,
    B,
}

#[derive(Parser)]
struct Args {
    endpoint: String,
    #[arg(value_enum)]
    mix: Mix,
    rate: u64,
    requests: usize,
    connections: usize,
    output: PathBuf,
}

struct Request {
    index: usize,
    key: u64,
    read: bool,
    scheduled: Duration,
}

struct Sample {
    request: Request,
    status: &'static str,
    dispatched: Option<Duration>,
    completed: Duration,
}

fn value_for(key: u64) -> [u8; VALUE_SIZE] {
    std::array::from_fn(|i| (key as u8).wrapping_add(i as u8))
}

async fn connect(endpoint: &str) -> Result<KvClient, AnyError> {
    Ok(ClientBuilder::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![endpoint.to_owned()],
        ReplicaSelector::Any,
    )
    .build()
    .await?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), AnyError> {
    let args = Args::parse();
    if args.rate == 0 || args.requests == 0 || args.connections == 0 {
        return Err("rate, requests, and connections must be positive".into());
    }
    let mut clients = Vec::new();
    for _ in 0..args.connections {
        clients.push(connect(&args.endpoint).await?);
    }
    for key in 0..KEYS {
        clients[0].put(key.to_le_bytes(), value_for(key)).await?;
    }

    let start = Instant::now();
    let mut lanes = Vec::new();
    let mut workers = Vec::new();
    for client in clients {
        let (tx, mut rx) = mpsc::channel::<Request>(QUEUE_DEPTH);
        lanes.push(tx);
        workers.push(tokio::spawn(async move {
            let mut samples = Vec::new();
            while let Some(request) = rx.recv().await {
                let key = request.key.to_le_bytes();
                let expected = value_for(request.key);
                let dispatched = start.elapsed();
                let status = if request.read {
                    match client.get(&key).await {
                        Ok(Some(value)) if value == expected => "ok",
                        Ok(Some(_)) => "wrong_value",
                        Ok(None) => "missing",
                        Err(_) => "error",
                    }
                } else if client.put(key, expected).await.is_ok() {
                    "ok"
                } else {
                    "error"
                };
                samples.push(Sample {
                    request,
                    status,
                    dispatched: Some(dispatched),
                    completed: start.elapsed(),
                });
            }
            samples
        }));
    }

    let reads_per_twenty = match args.mix {
        Mix::A => 10,
        Mix::B => 19,
    };
    let mut keys = StdRng::seed_from_u64(42);
    let mut samples = Vec::new();
    for index in 0..args.requests {
        let scheduled = Duration::from_secs_f64(index as f64 / args.rate as f64);
        sleep_until(start + scheduled).await;
        let request = Request {
            index,
            key: keys.gen_range(0..KEYS),
            read: (index % 20 * 7) % 20 < reads_per_twenty,
            scheduled,
        };
        match lanes[index % lanes.len()].try_send(request) {
            Ok(()) => (),
            Err(mpsc::error::TrySendError::Full(request)) => samples.push(Sample {
                request,
                status: "dropped",
                dispatched: None,
                completed: start.elapsed(),
            }),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err("request worker exited".into()),
        }
    }
    drop(lanes);
    for worker in workers {
        samples.extend(worker.await?);
    }

    samples.sort_unstable_by_key(|sample| sample.request.index);
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(args.output)?;
    let mut out = BufWriter::new(file);
    writeln!(
        out,
        "index,key,operation,status,scheduled_us,dispatched_us,completed_us"
    )?;
    for sample in samples {
        let request = sample.request;
        writeln!(
            out,
            "{},{},{},{},{},{},{}",
            request.index,
            request.key,
            if request.read { "get" } else { "put" },
            sample.status,
            request.scheduled.as_micros(),
            sample
                .dispatched
                .map(|time| time.as_micros().to_string())
                .unwrap_or_default(),
            sample.completed.as_micros(),
        )?;
    }
    out.flush()?;
    Ok(())
}
