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

use chaapar_core::net::waverunner_host::{
    read_host_response, write_host_event, WaverunnerFrameError,
};
use chaapar_core::waverunner_protocol::{WaverunnerHostEvent, WaverunnerHostResponse};
use std::net::SocketAddr;
use std::sync::Arc;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex};

#[derive(Debug, Error)]
pub enum WaverunnerHostError {
    #[error("waverunner host channel is full")]
    Backpressure,
    #[error("waverunner host channel is closed")]
    Closed,
    #[error("waverunner host channel capacity must be positive")]
    InvalidCapacity,
    #[error("waverunner host framing failed: {0}")]
    Frame(#[from] WaverunnerFrameError),
}

pub struct WaverunnerHostClient<const K: usize, const V: usize> {
    outbound: mpsc::Sender<WaverunnerHostEvent<K, V>>,
    inbound: Arc<Mutex<mpsc::Receiver<WaverunnerHostResponse<V>>>>,
}

impl<const K: usize, const V: usize> WaverunnerHostClient<K, V> {
    pub async fn connect(addr: SocketAddr, capacity: usize) -> Result<Self, WaverunnerHostError> {
        if capacity == 0 {
            return Err(WaverunnerHostError::InvalidCapacity);
        }
        let stream = TcpStream::connect(addr)
            .await
            .map_err(chaapar_core::net::waverunner_host::WaverunnerFrameError::from)?;
        let (mut reader, mut writer) = stream.into_split();
        let (outbound, mut outbound_rx) = mpsc::channel(capacity);
        let (inbound, inbound_rx) = mpsc::channel(capacity);

        tokio::spawn(async move {
            while let Some(event) = outbound_rx.recv().await {
                if write_host_event(&mut writer, &event).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(async move {
            while let Ok(response) = read_host_response::<_, V>(&mut reader).await {
                if inbound.send(response).await.is_err() {
                    break;
                }
            }
        });

        Ok(Self {
            outbound,
            inbound: Arc::new(Mutex::new(inbound_rx)),
        })
    }

    pub async fn send(&self, event: WaverunnerHostEvent<K, V>) -> Result<(), WaverunnerHostError> {
        self.outbound.try_send(event).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => WaverunnerHostError::Backpressure,
            mpsc::error::TrySendError::Closed(_) => WaverunnerHostError::Closed,
        })
    }

    pub fn recv(
        &self,
    ) -> impl std::future::Future<Output = Result<WaverunnerHostResponse<V>, WaverunnerHostError>>
           + Send
           + 'static {
        let inbound = self.inbound.clone();
        async move {
            inbound
                .lock()
                .await
                .recv()
                .await
                .ok_or(WaverunnerHostError::Closed)
        }
    }
}
