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

use crate::framing::{read_frame, write_frame};
use crate::waverunner_protocol::{WaverunnerHostEvent, WaverunnerHostResponse};
use serde::{de::DeserializeOwned, Serialize};
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Debug, thiserror::Error)]
pub enum WaverunnerFrameError {
    #[error("host channel I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("host channel bincode failed: {0}")]
    Bincode(#[from] Box<bincode::ErrorKind>),
}

async fn write_message<W, T>(writer: &mut W, message: &T) -> Result<(), WaverunnerFrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    write_frame(writer, &bincode::serialize(message)?).await?;
    Ok(())
}

async fn read_message<R, T>(reader: &mut R) -> Result<T, WaverunnerFrameError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    Ok(bincode::deserialize(&read_frame(reader).await?)?)
}

pub async fn write_host_event<W, const K: usize, const V: usize>(
    writer: &mut W,
    event: &WaverunnerHostEvent<K, V>,
) -> Result<(), WaverunnerFrameError>
where
    W: AsyncWrite + Unpin,
{
    write_message(writer, event).await
}

pub async fn read_host_event<R, const K: usize, const V: usize>(
    reader: &mut R,
) -> Result<WaverunnerHostEvent<K, V>, WaverunnerFrameError>
where
    R: AsyncRead + Unpin,
{
    read_message(reader).await
}

pub async fn write_host_response<W, const V: usize>(
    writer: &mut W,
    response: &WaverunnerHostResponse<V>,
) -> Result<(), WaverunnerFrameError>
where
    W: AsyncWrite + Unpin,
{
    write_message(writer, response).await
}

pub async fn read_host_response<R, const V: usize>(
    reader: &mut R,
) -> Result<WaverunnerHostResponse<V>, WaverunnerFrameError>
where
    R: AsyncRead + Unpin,
{
    read_message(reader).await
}
