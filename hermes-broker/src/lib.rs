#![no_std]
#![forbid(unsafe_code)]
//! Transport-independent broker for a single writer. The host owns the
//! topic, connection state, buffers, scheduling and clocks.

mod delivery;
mod publisher;

pub use delivery::{Action, Image, Output, Request, Snapshot, Subscriber};
pub use hermes_core::{Error as StorageError, HEADER, Slot, Subscription, Topic, TopicError};
pub use publisher::Publisher;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    InvalidCapacity,
    InvalidProgress,
    InvalidCommand,
    Closed,
    Topic(TopicError),
}

impl From<TopicError> for Error {
    fn from(error: TopicError) -> Self {
        Self::Topic(error)
    }
}
