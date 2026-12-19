/* chaapar-datastore-manager.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

use chaapar_core::logging::{init, level_from_verbosity, logger_for};
use chaapar_core::net::host::HostProtocol;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_host::config::DatastoreManagerConfig;
use chaapar_host::manager;
use clap::{ArgAction, Parser};
use std::error::Error;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;

#[derive(Parser, Debug)]
#[command(version, about = "Chaapar datastore manager", long_about = None)]
struct Args {
    /// Path to datastore manager config TOML
    #[arg(short, long, default_value = "datastore.toml")]
    config: String,

    /// Verbosity level (increase with -v)
    #[arg(short = 'v', action = ArgAction::Count)]
    verbose: u8,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args = Args::parse();

    init(level_from_verbosity(args.verbose));
    let log = logger_for("datastore_manager");
    let cfg = DatastoreManagerConfig::load_from(&args.config)?;
    let bind = cfg.bind_addr()?;
    let protocol = cfg.transport();
    let transport = if cfg.protocol.as_deref() == Some("waverunner") {
        "waverunner"
    } else if cfg.unix_socket.is_some() {
        "unix"
    } else {
        protocol_name(protocol)
    };
    let address = cfg
        .unix_socket
        .as_ref()
        .cloned()
        .unwrap_or_else(|| bind.to_string());
    log.info_event(
        "startup",
        &[
            ("backend", cfg.backend.kind.clone()),
            ("transport", transport.to_owned()),
            ("address", address.clone()),
        ],
    );

    let ds = chaapar_host::datastore::from_backend_config::<K, V>(&cfg.backend)
        .await
        .map_err(|error| {
            log.error_event(
                "backend_error",
                &[
                    ("operation", "initialize".to_owned()),
                    ("error", error.to_string()),
                ],
            );
            error
        })?;
    log.info_event(
        "backend_selected",
        &[
            ("backend", cfg.backend.kind.clone()),
            ("transport", transport.to_owned()),
            ("address", address),
        ],
    );

    if cfg.protocol.as_deref() == Some("waverunner") {
        let local = chaapar_host::waverunner_manager::serve::<K, V>(bind, ds).await?;
        log.info_event(
            "listening",
            &[
                ("backend", cfg.backend.kind.clone()),
                ("transport", "waverunner".to_owned()),
                ("address", local.to_string()),
            ],
        );
        tokio::signal::ctrl_c().await?;
        log.info_event(
            "shutdown",
            &[
                ("backend", cfg.backend.kind.clone()),
                ("transport", "waverunner".to_owned()),
                ("address", local.to_string()),
            ],
        );
        return Ok(());
    }

    if let Some(path) = &cfg.unix_socket {
        let server = chaapar_host::unix_backend::spawn_unix_backend(path, ds).await?;
        log.info_event(
            "listening",
            &[
                ("backend", cfg.backend.kind.clone()),
                ("transport", "unix".to_owned()),
                ("address", path.clone()),
            ],
        );
        tokio::signal::ctrl_c().await?;
        server.shutdown().await;
        log.info_event(
            "shutdown",
            &[
                ("backend", cfg.backend.kind.clone()),
                ("transport", "unix".to_owned()),
                ("address", path.clone()),
            ],
        );
        return Ok(());
    }

    let recovery_log = cfg.recovery_log.as_deref().unwrap_or("host-recovery.log");
    let durable = manager::DurableManager::open(recovery_log, ds)?;
    let local = manager::serve_durable::<K, V>(bind, protocol, durable).await?;
    log.info_event(
        "listening",
        &[
            ("backend", cfg.backend.kind.clone()),
            ("transport", transport.to_owned()),
            ("address", local.to_string()),
        ],
    );

    tokio::signal::ctrl_c().await?;
    log.info_event(
        "shutdown",
        &[
            ("backend", cfg.backend.kind),
            ("transport", transport.to_owned()),
            ("address", local.to_string()),
        ],
    );
    Ok(())
}

fn protocol_name(protocol: HostProtocol) -> &'static str {
    match protocol {
        HostProtocol::Tcp => "tcp",
        HostProtocol::Rdma { .. } => "rdma",
    }
}

/* chaapar-datastore-manager.rs ends here */
