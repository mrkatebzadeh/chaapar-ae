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

use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_host::recovery_log::RecoveryLog;
use clap::Parser;
use std::{collections::HashSet, error::Error, path::PathBuf};

/// Check a stopped experiment host's recovery log and materialization frontiers.
#[derive(Parser)]
struct Args {
    log_path: PathBuf,
    #[arg(default_value_t = 1)]
    minimum_count: usize,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    if !args.log_path.is_file() || args.minimum_count == 0 {
        return Err("expected an existing log and a positive minimum count".into());
    }
    let replay = RecoveryLog::<KEY_SIZE, VALUE_SIZE>::open(args.log_path)?.replay()?;
    let mut keys = HashSet::new();
    for op in &replay.operations {
        if replay.progress.iter().any(|frontier| {
            frontier.epoch == op.identity.epoch
                && frontier.shard == op.identity.shard
                && frontier.covers(op.identity.recovery)
        }) {
            let index = u64::from_le_bytes(op.key);
            if index < args.minimum_count as u64 {
                let expected =
                    std::array::from_fn(|i| (index as u8).wrapping_add((i as u8).wrapping_mul(31)));
                if op.value != expected {
                    return Err(
                        format!("materialized value mismatch for measured key {index}").into(),
                    );
                }
                keys.insert(op.key);
            }
        }
    }
    if keys.len() < args.minimum_count {
        return Err(format!(
            "only {} distinct materialized keys, expected at least {}",
            keys.len(),
            args.minimum_count
        )
        .into());
    }
    println!(
        "records={} distinct_materialized_keys={}",
        replay.operations.len(),
        keys.len()
    );
    Ok(())
}
