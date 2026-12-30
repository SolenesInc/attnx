//! How a client that is another program works with an agent: each message is one line of JSON.
//!
//! Protocol 2 serves a whole family (`main`, subagents, and movable code-mode programs) over one
//! connection. Each subject has its own stream, cursor, holds, and target-addressed commands so a
//! child action can never fall through to `main`.

mod program_view;
mod server;
mod view;
mod wire;

pub use server::serve;
pub use wire::{
    BesideEnd, Command, Cursor, ExpectedStop, Frame, HoldRef, Item, Message, Operation,
    PreviewScope, Retry, Setup, Subject, VERSION, Work, WorkOrigin, WorkPhase,
};
