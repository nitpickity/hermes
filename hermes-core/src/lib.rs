#![no_std]
#![deny(unsafe_code)]

//! Bounded, in-memory state and Sans-I/O pub/sub.
//! Drive the [client] and [broker] protocols with caller-owned buffers and transport.
//! Use [`Log`] for standalone storage or [`Topic`] to serve snapshots and live updates.

pub mod broker;
pub mod client;
mod log;
mod ring;
mod topic;
mod wire;

#[cfg(test)]
extern crate std;
pub use log::{Entry, Error, Log, Slot};
pub use topic::{Subscription, Topic, TopicError};
pub use wire::{Frame, HEADER, StreamValidator, WireError};
