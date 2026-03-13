#![deny(unused_must_use)]

pub mod actors;
pub mod agent;
pub mod graph;
pub mod port;

pub use graph::Graph;
pub use port::{InputPort, OutputPort, connect, sink, source};
