//! How a client that is another program works with an agent: each message is one line of JSON.
//!
//! A client shows a conversation as a list of items. Each has an ID that stays the same when a new
//! process takes the session over. So a client can apply every message twice, and it loses nothing
//! when it opens the conversation again after the last position that it stored.

mod server;
mod view;
mod wire;

pub use server::serve;
pub use wire::{BesideEnd, Command, Item, Message, Setup, VERSION};
