#![no_std]
#![forbid(unsafe_code)]

//! Bounded, in-memory state and Sans-I/O pub/sub.
//! Use [`Log`] for standalone storage or [`Topic`] to serve snapshots and live updates.

mod log;
mod ring;
mod topic;
mod wire;

pub use log::{Entry, Error, Log, Slot};
pub use topic::{Subscription, Topic, TopicError};
pub use wire::{Frame, HEADER, StreamValidator, WireError};
