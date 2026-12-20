#![no_std]
#![forbid(unsafe_code)]

//! Bounded, in-memory state and Sans-I/O replication.
//! Use [`Log`] on its own or give it to [`Fanout`] to serve readers.

mod fanout;
mod log;
mod ring;
mod wire;

pub use fanout::{Fanout, FanoutError, Rolling};
pub use log::{Entry, Error, Log, Slot};
pub use ring::{Reader, Ring};
pub use wire::{Cursor, Frame, HEADER, WireError};
