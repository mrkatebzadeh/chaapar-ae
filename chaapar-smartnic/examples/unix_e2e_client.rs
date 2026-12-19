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
use std::error::Error;
use std::io;
use std::time::Duration;
use tokio::time::{sleep, timeout_at, Instant};

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const READY_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const REQUEST_DEADLINE: Duration = Duration::from_secs(60);

fn key_for(index: usize) -> [u8; K] {
    (index as u64).to_le_bytes()
}

fn value_for(index: usize) -> [u8; V] {
    let mut value = [0; V];
    for (offset, byte) in value.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_add((offset as u8).wrapping_mul(31));
    }
    value
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        encoded.push(DIGITS[(byte >> 4) as usize] as char);
        encoded.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn percentile(samples: &[u64], percentile: usize) -> Option<u64> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = (sorted.len() * percentile).div_ceil(100).max(1);
    Some(sorted[rank - 1])
}

async fn connect_when_ready(
    network: NetKind,
    endpoint: String,
) -> Result<Client<K, V>, Box<dyn Error + Send + Sync>> {
    let deadline = Instant::now() + READY_TIMEOUT;
    let last_error = loop {
        let attempt_deadline = (Instant::now() + CONNECT_ATTEMPT_TIMEOUT).min(deadline);
        let result = timeout_at(
            attempt_deadline,
            ClientBuilder::<K, V>::new(
                network,
                Proto::Bincode,
                vec![endpoint.clone()],
                ReplicaSelector::Any,
            )
            .build(),
        )
        .await;
        let last_error = match result {
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) => error.to_string(),
            Err(_) => "connection attempt timed out".to_owned(),
        };
        let now = Instant::now();
        if now >= deadline {
            break last_error;
        }
        sleep(Duration::from_millis(100).min(deadline - now)).await;
    };
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        format!("endpoint {endpoint:?} was not ready within {READY_TIMEOUT:?}: {last_error}"),
    )
    .into())
}

async fn run(
    client: &Client<K, V>,
    count: usize,
) -> Result<(Vec<u64>, Vec<u64>, Duration), Box<dyn Error + Send + Sync>> {
    let mut put_latencies = Vec::with_capacity(count);
    let mut get_latencies = Vec::with_capacity(count);
    let started = Instant::now();
    let deadline = started + REQUEST_DEADLINE;

    timeout_at(deadline, async {
        for index in 0..count {
            let key = key_for(index);
            let value = value_for(index);

            let put_started = Instant::now();
            client.put(key, value).await?;
            put_latencies.push(put_started.elapsed().as_micros().min(u64::MAX as u128) as u64);

            let get_started = Instant::now();
            let actual = client.get(&key).await?;
            get_latencies.push(get_started.elapsed().as_micros().min(u64::MAX as u128) as u64);
            if actual != Some(value) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("GET verification failed for index {index}"),
                )
                .into());
            }
        }
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!("request workload exceeded {REQUEST_DEADLINE:?} deadline"),
        )
    })??;

    Ok((put_latencies, get_latencies, started.elapsed()))
}

fn report_latency(label: &str, samples: &[u64]) {
    match (percentile(samples, 50), percentile(samples, 99)) {
        (Some(p50), Some(p99)) => {
            eprintln!("{label}_latency_us_p50={p50} {label}_latency_us_p99={p99}")
        }
        _ => eprintln!("{label}_latency_us_p50=n/a {label}_latency_us_p99=n/a"),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args: Vec<_> = std::env::args_os().collect();
    let network = match (args.len(), args.get(3).and_then(|arg| arg.to_str())) {
        (3, None) => NetKind::Unix,
        (4, Some("tcp")) => NetKind::Tcp,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("usage: {} ENDPOINT COUNT [tcp]", args[0].to_string_lossy()),
            )
            .into());
        }
    };
    let endpoint = args[1].to_string_lossy().into_owned();
    let count = args[2]
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "COUNT must be UTF-8"))?
        .parse::<usize>()?;

    let client = connect_when_ready(network, endpoint).await?;
    let (put_latencies, get_latencies, elapsed) = run(&client, count).await?;

    println!("index,key_hex,value_hex");
    for index in 0..count {
        println!(
            "{index},{},{}",
            hex(&key_for(index)),
            hex(&value_for(index))
        );
    }
    report_latency("put", &put_latencies);
    report_latency("get", &get_latencies);
    let operations_per_second = if elapsed.is_zero() {
        0.0
    } else {
        (put_latencies.len() + get_latencies.len()) as f64 / elapsed.as_secs_f64()
    };
    eprintln!(
        "verified_puts={} verified_gets={} elapsed_secs={:.6} throughput_ops_per_sec={:.2}",
        put_latencies.len(),
        get_latencies.len(),
        elapsed.as_secs_f64(),
        operations_per_second
    );
    eprintln!("manifest: key=index as little-endian u64; value[i]=(index as u8 + i*31) mod 256");
    Ok(())
}
