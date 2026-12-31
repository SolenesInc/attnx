//! How a client that is another program works with an agent: each message is one line of JSON.
//!
//! Protocol 2 serves all chats of a profile (root conversations, spawned agents, and movable
//! code-mode programs) over one or more multiplexed connections. Every conversation has the same
//! `Subject::Conversation { conversation }` identity and independent lifecycle.

mod program_view;
mod registry;
mod server;
mod view;
mod wire;

pub use server::{ClientConnection, ConfigHandler, NoConfig, serve, serve_one, serve_profile};
pub use wire::{
    AuthConfig, BesideEnd, Command, EXIT_DATABASE_CORRUPT, EXIT_NEWER_SCHEMA, EXIT_STORAGE_FAILED,
    ExpectedStop, ForkSpec, Frame, HoldRef, Item, McpConfig, Message, Operation, PreviewScope,
    Retry, Setup, Subject, Unreadable, VERSION, Work, WorkOrigin, WorkPhase,
};
