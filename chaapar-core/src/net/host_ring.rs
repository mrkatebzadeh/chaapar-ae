/* host_ring.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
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

use std::collections::VecDeque;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RingError {
    #[error("ring is full")]
    Full,
    #[error("ring is empty")]
    Empty,
    #[error("ring capacity must be non-zero")]
    InvalidCapacity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct RingDescriptor {
    pub sequence: u64,
    pub payload_offset: u64,
    pub payload_len: u32,
    pub generation: u32,
}

#[derive(Debug)]
pub struct HostRing<T> {
    capacity: usize,
    producer: u64,
    consumer: u64,
    entries: VecDeque<T>,
}

impl<T> HostRing<T> {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "ring capacity must be non-zero");
        Self {
            capacity,
            producer: 0,
            consumer: 0,
            entries: VecDeque::with_capacity(capacity),
        }
    }

    pub fn push(&mut self, value: T) -> Result<(), RingError> {
        if self.entries.len() == self.capacity {
            return Err(RingError::Full);
        }
        self.entries.push_back(value);
        self.producer = self.producer.wrapping_add(1);
        Ok(())
    }

    pub fn pop(&mut self) -> Option<T> {
        let value = self.entries.pop_front()?;
        self.consumer = self.consumer.wrapping_add(1);
        Some(value)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.entries.len() == self.capacity
    }

    pub fn producer(&self) -> u64 {
        self.producer
    }

    pub fn consumer(&self) -> u64 {
        self.consumer
    }
}

#[cfg(test)]
mod tests {
    use super::{HostRing, RingError};

    #[test]
    fn ring_wraparound_never_overwrites_unconsumed_entries() {
        let mut ring = HostRing::<u64>::new(2);
        ring.push(1).unwrap();
        ring.push(2).unwrap();
        assert_eq!(ring.push(3), Err(RingError::Full));
        assert_eq!(ring.pop(), Some(1));
        ring.push(3).unwrap();
        assert_eq!(ring.pop(), Some(2));
        assert_eq!(ring.pop(), Some(3));
    }
}

/* host_ring.rs ends here */
