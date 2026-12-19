/* unix_client.rs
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

use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::semantics::{ClientRequestId, ConfigurationEpoch};
use chaapar_core::types::{ClientRequest, Key, Message, Op, Value};
use chaapar_smartnic::AppConfig;
use std::path::PathBuf;
use tokio::io::AsyncWriteExt;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;

fn key_from_str(s: &str) -> Key<K> {
    let mut key = [0u8; K];
    let bytes = s.as_bytes();
    let len = bytes.len().min(K);
    key[..len].copy_from_slice(&bytes[..len]);
    key
}

fn value_from_str(s: &str) -> Value<V> {
    let mut value = [0u8; V];
    let bytes = s.as_bytes();
    let len = bytes.len().min(V);
    value[..len].copy_from_slice(&bytes[..len]);
    value
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cfg = AppConfig::load_from(Some("chaapar.toml"));
    let path = PathBuf::from(cfg.bind());
    let proto = cfg.client_proto();
    let stream = tokio::net::UnixStream::connect(path).await?;
    if proto == "bincode" {
        run_bin(stream).await
    } else {
        run_json(stream).await
    }
}

async fn run_json(
    stream: tokio::net::UnixStream,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let (r, mut w) = tokio::io::split(stream);
    let mut lines = BufReader::new(r).lines();
    // PUT
    let put: Message<K, V> = Message::ClientRequest(ClientRequest {
        request_id: ClientRequestId {
            client: 1,
            sequence: 1,
        },
        expected_epoch: ConfigurationEpoch::ZERO,
        shard: 0,
        op: Op::Put,
        key: key_from_str("ux"),
        value: Some(value_from_str("uv")),
    });
    w.write_all(serde_json::to_string(&put)?.as_bytes()).await?;
    w.write_all(b"\n").await?;
    let _ = lines.next_line().await?; // ignore response
                                      // GET
    let get: Message<K, V> = Message::ClientRequest(ClientRequest {
        request_id: ClientRequestId {
            client: 1,
            sequence: 2,
        },
        expected_epoch: ConfigurationEpoch::ZERO,
        shard: 0,
        op: Op::Get,
        key: key_from_str("ux"),
        value: None,
    });
    w.write_all(serde_json::to_string(&get)?.as_bytes()).await?;
    w.write_all(b"\n").await?;
    if let Some(line) = lines.next_line().await? {
        println!("json resp: {}", line);
    }
    Ok(())
}

async fn run_bin(
    mut stream: tokio::net::UnixStream,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use tokio::io::AsyncReadExt;
    // PUT
    let put: Message<K, V> = Message::ClientRequest(ClientRequest {
        request_id: ClientRequestId {
            client: 1,
            sequence: 1,
        },
        expected_epoch: ConfigurationEpoch::ZERO,
        shard: 0,
        op: Op::Put,
        key: key_from_str("ux"),
        value: Some(value_from_str("uv")),
    });
    let buf = bincode::serialize(&put)?;
    stream.write_all(&(buf.len() as u32).to_le_bytes()).await?;
    stream.write_all(&buf).await?;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).await?;
    let _resp: Message<K, V> = bincode::deserialize(&body)?;
    // GET
    let get: Message<K, V> = Message::ClientRequest(ClientRequest {
        request_id: ClientRequestId {
            client: 1,
            sequence: 2,
        },
        expected_epoch: ConfigurationEpoch::ZERO,
        shard: 0,
        op: Op::Get,
        key: key_from_str("ux"),
        value: None,
    });
    let buf = bincode::serialize(&get)?;
    stream.write_all(&(buf.len() as u32).to_le_bytes()).await?;
    stream.write_all(&buf).await?;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).await?;
    let resp: Message<K, V> = bincode::deserialize(&body)?;
    println!("bincode resp: {:?}", resp);
    Ok(())
}

/* unix_client.rs ends here */
