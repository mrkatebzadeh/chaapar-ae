// Copyright (C) 2026 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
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

use super::host_channel::{WaverunnerHostClient, WaverunnerHostError};
use chaapar_core::logging::logger_for;
use chaapar_core::types::{ClientResponse, Status};
use chaapar_core::waverunner_protocol::WaverunnerHostResponse;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{oneshot, Mutex};

pub struct WaverunnerResponseRouter<const V: usize> {
    pending: HashMap<(u64, u64), oneshot::Sender<Result<ClientResponse<V>, WaverunnerHostError>>>,
}

impl<const V: usize> WaverunnerResponseRouter<V> {
    pub fn new() -> Self {
        Self {
            pending: HashMap::new(),
        }
    }

    pub fn register(
        &mut self,
        request_id: u64,
        append_index: u64,
    ) -> oneshot::Receiver<Result<ClientResponse<V>, WaverunnerHostError>> {
        let (sender, receiver) = oneshot::channel();
        self.pending.insert((request_id, append_index), sender);
        receiver
    }

    pub fn resolve(&mut self, response: WaverunnerHostResponse<V>) -> bool {
        let key = match &response {
            WaverunnerHostResponse::GetResult {
                request_id,
                append_index,
                ..
            }
            | WaverunnerHostResponse::HostError {
                request_id,
                append_index,
                ..
            } => (*request_id, *append_index),
        };
        let client_response = match response {
            WaverunnerHostResponse::GetResult { value, .. } => ClientResponse {
                status: if value.is_some() {
                    Status::Ok
                } else {
                    Status::Miss
                },
                value,
            },
            WaverunnerHostResponse::HostError { message, .. } => ClientResponse {
                status: Status::Err(message),
                value: None,
            },
        };
        self.pending
            .remove(&key)
            .map(|sender| sender.send(Ok(client_response)).is_ok())
            .unwrap_or(false)
    }

    pub fn close(&mut self) {
        for sender in self.pending.drain().map(|(_, sender)| sender) {
            let _ = sender.send(Err(WaverunnerHostError::Closed));
        }
    }
}

impl<const V: usize> Default for WaverunnerResponseRouter<V> {
    fn default() -> Self {
        Self::new()
    }
}

pub struct WaverunnerResponseBroker<const K: usize, const V: usize> {
    router: Arc<Mutex<WaverunnerResponseRouter<V>>>,
}

impl<const K: usize, const V: usize> WaverunnerResponseBroker<K, V> {
    pub fn spawn(host_channel: Arc<Mutex<WaverunnerHostClient<K, V>>>) -> Self {
        let router = Arc::new(Mutex::new(WaverunnerResponseRouter::new()));
        let broker_router = router.clone();
        tokio::spawn(async move {
            loop {
                let response = {
                    let host_channel = host_channel.lock().await;
                    host_channel.recv()
                }
                .await;
                match response {
                    Ok(response) => {
                        let description = format!("{response:?}");
                        if !broker_router.lock().await.resolve(response) {
                            logger_for("waverunner").warn(format!(
                                "unmatched Waverunner host response consumed: {description}"
                            ));
                        }
                    }
                    Err(error) => {
                        broker_router.lock().await.close();
                        logger_for("waverunner")
                            .warn(format!("Waverunner host response broker stopped: {error}"));
                        break;
                    }
                }
            }
        });
        Self { router }
    }

    pub async fn register(
        &self,
        request_id: u64,
        append_index: u64,
    ) -> oneshot::Receiver<Result<ClientResponse<V>, WaverunnerHostError>> {
        self.router.lock().await.register(request_id, append_index)
    }
}
