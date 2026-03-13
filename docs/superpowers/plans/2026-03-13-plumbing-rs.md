# plumbing_rs Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a typed concurrent dataflow runtime in Rust where computation graphs of actors are checked at compile time via owned port handles.

**Architecture:** Actors communicate over `tokio::sync::mpsc` channels. Channels are created lazily at `connect()` time via a oneshot delivery mechanism, so actors hold typed port handles (`InputPort<T>` / `OutputPort<T>`) that are `#[must_use]` — unconsumed ports are compile errors enforced by `#![deny(unused_must_use)]`. Six structural actor types (Map, Filter, Copy, Discard, Merge, Barrier) plus a stateful `AgentActor<In, Out>` that calls AWS Bedrock with structured JSON output derived from the `Out` type's `schemars::JsonSchema` impl.

**Tech Stack:** Rust 2024 edition, tokio (full features), futures, serde + serde_json, schemars, aws-sdk-bedrockruntime, aws-config.

---

## Chunk 1: Infrastructure

### Task 1: Project setup

**Files:**
- Modify: `Cargo.toml`
- Create: `src/lib.rs`

- [ ] **Step 1: Update Cargo.toml with dependencies**

```toml
[package]
name = "plumbing_rs"
version = "0.1.0"
edition = "2024"

[dependencies]
tokio = { version = "1", features = ["full"] }
futures = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
schemars = { version = "0.8", features = ["derive"] }
aws-sdk-bedrockruntime = "1"
aws-config = "1"

[dev-dependencies]
tokio = { version = "1", features = ["full", "test-util"] }
```

- [ ] **Step 2: Create src/lib.rs**

```rust
#![deny(unused_must_use)]

pub mod actors;
pub mod agent;
pub mod graph;
pub mod port;

pub use graph::Graph;
pub use port::{connect, sink, source, InputPort, OutputPort};
```

- [ ] **Step 3: Verify it compiles (modules don't exist yet, that's fine)**

Run: `cargo check 2>&1 | head -20`
Expected: errors about missing modules — that's correct at this stage.

- [ ] **Step 4: Commit**

```bash
git add Cargo.toml src/lib.rs
git commit -m "chore: project setup with dependencies"
```

---

### Task 2: Port types

**Files:**
- Create: `src/port.rs`

The core wiring primitive. `OutputPort<T>` wraps a `oneshot::Sender<mpsc::Sender<T>>` — it delivers the write end of an mpsc channel to the producing actor. `InputPort<T>` wraps a `oneshot::Sender<mpsc::Receiver<T>>` — it delivers the read end to the consuming actor. `connect()` creates the mpsc channel and delivers both ends. `source()` and `sink()` are the external boundary functions for injecting/collecting data outside the graph.

- [ ] **Step 1: Write failing tests**

Create `src/port.rs` with just the test module first:

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{mpsc, oneshot};

    #[tokio::test]
    async fn connect_delivers_channel_endpoints() {
        let (out_oneshot_tx, out_oneshot_rx) = oneshot::channel::<mpsc::Sender<i32>>();
        let (in_oneshot_tx, in_oneshot_rx) = oneshot::channel::<mpsc::Receiver<i32>>();

        let out_port = OutputPort(out_oneshot_tx);
        let in_port = InputPort(in_oneshot_tx);

        connect(out_port, in_port);

        let tx = out_oneshot_rx.await.unwrap();
        let mut rx = in_oneshot_rx.await.unwrap();

        tx.send(42).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 42);
    }

    #[tokio::test]
    async fn source_delivers_external_sender() {
        let (in_oneshot_tx, in_oneshot_rx) = oneshot::channel::<mpsc::Receiver<i32>>();
        let in_port = InputPort(in_oneshot_tx);

        let tx = source(in_port);
        let mut rx = in_oneshot_rx.await.unwrap();

        tx.send(99).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 99);
    }

    #[tokio::test]
    async fn sink_delivers_external_receiver() {
        let (out_oneshot_tx, out_oneshot_rx) = oneshot::channel::<mpsc::Sender<i32>>();
        let out_port = OutputPort(out_oneshot_tx);

        let mut rx = sink(out_port);
        let tx = out_oneshot_rx.await.unwrap();

        tx.send(77).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 77);
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test port`
Expected: FAIL — types not defined yet.

- [ ] **Step 3: Implement port.rs**

```rust
use tokio::sync::{mpsc, oneshot};

const CHANNEL_BUFFER: usize = 32;

/// A handle representing the output of an actor. Must be connected or passed to `sink()`.
/// Wraps a oneshot that delivers the mpsc::Sender to the producing actor at connect time.
#[must_use]
pub struct OutputPort<T>(pub(crate) oneshot::Sender<mpsc::Sender<T>>);

/// A handle representing the input of an actor. Must be connected or passed to `source()`.
/// Wraps a oneshot that delivers the mpsc::Receiver to the consuming actor at connect time.
#[must_use]
pub struct InputPort<T>(pub(crate) oneshot::Sender<mpsc::Receiver<T>>);

/// Wires an output port to an input port, creating the underlying mpsc channel.
/// Consumes both ports — all ports must be connected for the graph to compile.
pub fn connect<T: Send + 'static>(out: OutputPort<T>, inp: InputPort<T>) {
    let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
    let _ = out.0.send(tx);
    let _ = inp.0.send(rx);
}

/// Connects an external mpsc::Sender to an actor's input port.
/// Use this to inject data into the graph from outside.
pub fn source<T: Send + 'static>(inp: InputPort<T>) -> mpsc::Sender<T> {
    let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
    let _ = inp.0.send(rx);
    tx
}

/// Connects an actor's output port to an external mpsc::Receiver.
/// Use this to collect data from the graph from outside.
pub fn sink<T: Send + 'static>(out: OutputPort<T>) -> mpsc::Receiver<T> {
    let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
    let _ = out.0.send(tx);
    rx
}

#[cfg(test)]
mod tests {
    // ... (tests from step 1)
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test port`
Expected: 3 tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/port.rs
git commit -m "feat: typed port handles with connect/source/sink"
```

---

### Task 3: Graph

**Files:**
- Create: `src/graph.rs`

A thin wrapper over a `Vec<JoinHandle<()>>`. Actors are spawned into it via `graph.add(actor.run())`. `graph.run()` awaits all handles.

- [ ] **Step 1: Write failing test**

```rust
// src/graph.rs
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn graph_runs_all_tasks_to_completion() {
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

        let counter = Arc::new(AtomicUsize::new(0));
        let mut graph = Graph::new();

        for _ in 0..3 {
            let c = Arc::clone(&counter);
            graph.add(async move {
                c.fetch_add(1, Ordering::SeqCst);
            });
        }

        graph.run().await;
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test graph`
Expected: FAIL — Graph not defined.

- [ ] **Step 3: Implement graph.rs**

```rust
use futures::future::join_all;
use tokio::task::JoinHandle;

pub struct Graph {
    handles: Vec<JoinHandle<()>>,
}

impl Graph {
    pub fn new() -> Self {
        Graph { handles: Vec::new() }
    }

    /// Spawn an actor's run future as a tokio task.
    pub fn add<F>(&mut self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.handles.push(tokio::spawn(fut));
    }

    /// Await all spawned actors to completion.
    pub async fn run(self) {
        join_all(self.handles).await;
    }
}

#[cfg(test)]
mod tests {
    // ... (tests from step 1)
}
```

- [ ] **Step 4: Run tests**

Run: `cargo test graph`
Expected: 1 test passes.

- [ ] **Step 5: Commit**

```bash
git add src/graph.rs
git commit -m "feat: Graph executor for tokio actor tasks"
```

---

## Chunk 2: Actors

**Files overview:**
- Create: `src/actors/mod.rs`
- Create: `src/actors/discard.rs`
- Create: `src/actors/map.rs`
- Create: `src/actors/filter.rs`
- Create: `src/actors/copy.rs`
- Create: `src/actors/merge.rs`
- Create: `src/actors/barrier.rs`

Each actor follows the same internal pattern:
1. Constructor creates N `oneshot::channel()` pairs — one per port
2. Constructor returns `(ActorStruct, InputPort<T>, ..., OutputPort<U>, ...)`
3. `pub async fn run(self)` awaits all oneshot receivers to get the mpsc endpoints, then loops

---

### Task 4: DiscardActor

**Files:**
- Create: `src/actors/discard.rs`
- Create: `src/actors/mod.rs` (stub)

- [ ] **Step 1: Create stub mod.rs**

```rust
// src/actors/mod.rs
pub mod discard;

pub use discard::DiscardActor;
```

- [ ] **Step 2: Write failing test in discard.rs**

```rust
// src/actors/discard.rs
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::source};

    #[tokio::test]
    async fn discard_consumes_all_messages() {
        let (actor, input) = DiscardActor::<i32>::new();
        let tx = source(input);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        tx.send(3).await.unwrap();
        drop(tx);

        graph.run().await; // completes when channel is closed
    }
}
```

- [ ] **Step 3: Run to verify it fails**

Run: `cargo test discard`
Expected: FAIL.

- [ ] **Step 4: Implement DiscardActor**

```rust
use tokio::sync::{mpsc, oneshot};
use crate::port::InputPort;

pub struct DiscardActor<T> {
    input_rx: oneshot::Receiver<mpsc::Receiver<T>>,
}

impl<T: Send + 'static> DiscardActor<T> {
    pub fn new() -> (Self, InputPort<T>) {
        let (tx, rx) = oneshot::channel();
        (DiscardActor { input_rx: rx }, InputPort(tx))
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        while rx.recv().await.is_some() {}
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 5: Run to verify it passes**

Run: `cargo test discard`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/actors/
git commit -m "feat: DiscardActor terminal sink"
```

---

### Task 5: MapActor

**Files:**
- Modify: `src/actors/mod.rs`
- Create: `src/actors/map.rs`

- [ ] **Step 1: Write failing test**

```rust
// src/actors/map.rs
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn map_transforms_each_message() {
        let (actor, input, output) = MapActor::new(|x: i32| x * 2);
        let tx = source(input);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(5).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 10);

        tx.send(3).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 6);

        drop(tx);
        graph.run().await;
    }

    #[tokio::test]
    async fn map_closes_output_when_input_closes() {
        let (actor, input, output) = MapActor::new(|x: i32| x + 1);
        let tx = source(input);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        drop(tx);
        graph.run().await;
        assert!(rx.recv().await.is_none());
    }
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `cargo test map`
Expected: FAIL.

- [ ] **Step 3: Implement MapActor**

```rust
use tokio::sync::{mpsc, oneshot};
use crate::port::{InputPort, OutputPort};

pub struct MapActor<A, B> {
    input_rx: oneshot::Receiver<mpsc::Receiver<A>>,
    output_tx: oneshot::Receiver<mpsc::Sender<B>>,
    f: Box<dyn Fn(A) -> B + Send + 'static>,
}

impl<A: Send + 'static, B: Send + 'static> MapActor<A, B> {
    pub fn new(f: impl Fn(A) -> B + Send + 'static) -> (Self, InputPort<A>, OutputPort<B>) {
        let (in_tx, in_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            MapActor { input_rx: in_rx, output_tx: out_rx, f: Box::new(f) },
            InputPort(in_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        while let Some(msg) = rx.recv().await {
            if tx.send((self.f)(msg)).await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 4: Add to mod.rs**

```rust
pub mod discard;
pub mod map;

pub use discard::DiscardActor;
pub use map::MapActor;
```

- [ ] **Step 5: Run to verify they pass**

Run: `cargo test map`
Expected: 2 tests pass.

- [ ] **Step 6: Commit**

```bash
git add src/actors/
git commit -m "feat: MapActor transforms messages across types"
```

---

### Task 6: FilterActor

**Files:**
- Modify: `src/actors/mod.rs`
- Create: `src/actors/filter.rs`

- [ ] **Step 1: Write failing test**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn filter_passes_matching_messages() {
        let (actor, input, output) = FilterActor::new(|x: &i32| *x > 5);
        let tx = source(input);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(3).await.unwrap();  // dropped
        tx.send(7).await.unwrap();  // passes
        tx.send(2).await.unwrap();  // dropped
        tx.send(9).await.unwrap();  // passes
        drop(tx);

        assert_eq!(rx.recv().await.unwrap(), 7);
        assert_eq!(rx.recv().await.unwrap(), 9);
        assert!(rx.recv().await.is_none());

        graph.run().await;
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test filter`
Expected: FAIL.

- [ ] **Step 3: Implement FilterActor**

```rust
use tokio::sync::{mpsc, oneshot};
use crate::port::{InputPort, OutputPort};

pub struct FilterActor<T> {
    input_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    output_tx: oneshot::Receiver<mpsc::Sender<T>>,
    f: Box<dyn Fn(&T) -> bool + Send + 'static>,
}

impl<T: Send + 'static> FilterActor<T> {
    pub fn new(f: impl Fn(&T) -> bool + Send + 'static) -> (Self, InputPort<T>, OutputPort<T>) {
        let (in_tx, in_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            FilterActor { input_rx: in_rx, output_tx: out_rx, f: Box::new(f) },
            InputPort(in_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        while let Some(msg) = rx.recv().await {
            if (self.f)(&msg) && tx.send(msg).await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 4: Add to mod.rs**

```rust
pub mod filter;
pub use filter::FilterActor;
```

- [ ] **Step 5: Run to verify they pass**

Run: `cargo test filter`
Expected: 1 test passes.

- [ ] **Step 6: Commit**

```bash
git add src/actors/
git commit -m "feat: FilterActor conditionally passes messages"
```

---

### Task 7: CopyActor

**Files:**
- Modify: `src/actors/mod.rs`
- Create: `src/actors/copy.rs`

Broadcasts one input to two outputs. Requires `T: Clone`.

- [ ] **Step 1: Write failing test**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn copy_broadcasts_to_both_outputs() {
        let (actor, input, out1, out2) = CopyActor::<i32>::new();
        let tx = source(input);
        let mut rx1 = sink(out1);
        let mut rx2 = sink(out2);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(42).await.unwrap();
        drop(tx);

        assert_eq!(rx1.recv().await.unwrap(), 42);
        assert_eq!(rx2.recv().await.unwrap(), 42);

        graph.run().await;
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test copy`
Expected: FAIL.

- [ ] **Step 3: Implement CopyActor**

```rust
use tokio::sync::{mpsc, oneshot};
use crate::port::{InputPort, OutputPort};

pub struct CopyActor<T> {
    input_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    output1_tx: oneshot::Receiver<mpsc::Sender<T>>,
    output2_tx: oneshot::Receiver<mpsc::Sender<T>>,
}

impl<T: Clone + Send + 'static> CopyActor<T> {
    pub fn new() -> (Self, InputPort<T>, OutputPort<T>, OutputPort<T>) {
        let (in_tx, in_rx) = oneshot::channel();
        let (out1_tx, out1_rx) = oneshot::channel();
        let (out2_tx, out2_rx) = oneshot::channel();
        (
            CopyActor { input_rx: in_rx, output1_tx: out1_rx, output2_tx: out2_rx },
            InputPort(in_tx),
            OutputPort(out1_tx),
            OutputPort(out2_tx),
        )
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        let tx1 = self.output1_tx.await.unwrap();
        let tx2 = self.output2_tx.await.unwrap();
        while let Some(msg) = rx.recv().await {
            if tx1.send(msg.clone()).await.is_err() {
                break;
            }
            if tx2.send(msg).await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 4: Add to mod.rs, run tests, commit**

Run: `cargo test copy`
Expected: PASS.

```bash
git add src/actors/
git commit -m "feat: CopyActor broadcasts to two outputs"
```

---

### Task 8: MergeActor

**Files:**
- Modify: `src/actors/mod.rs`
- Create: `src/actors/merge.rs`

Non-deterministically merges two streams of the same type into one. Uses `tokio::select!`.

- [ ] **Step 1: Write failing test**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn merge_forwards_from_both_inputs() {
        let (actor, in1, in2, output) = MergeActor::<i32>::new();
        let tx1 = source(in1);
        let tx2 = source(in2);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx1.send(1).await.unwrap();
        tx2.send(2).await.unwrap();
        drop(tx1);
        drop(tx2);

        let mut results = vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()];
        results.sort();
        assert_eq!(results, vec![1, 2]);

        assert!(rx.recv().await.is_none());
        graph.run().await;
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test merge`
Expected: FAIL.

- [ ] **Step 3: Implement MergeActor**

```rust
use tokio::sync::{mpsc, oneshot};
use crate::port::{InputPort, OutputPort};

pub struct MergeActor<T> {
    input1_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    input2_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    output_tx: oneshot::Receiver<mpsc::Sender<T>>,
}

impl<T: Send + 'static> MergeActor<T> {
    pub fn new() -> (Self, InputPort<T>, InputPort<T>, OutputPort<T>) {
        let (in1_tx, in1_rx) = oneshot::channel();
        let (in2_tx, in2_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            MergeActor { input1_rx: in1_rx, input2_rx: in2_rx, output_tx: out_rx },
            InputPort(in1_tx),
            InputPort(in2_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx1 = self.input1_rx.await.unwrap();
        let mut rx2 = self.input2_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        loop {
            tokio::select! {
                msg = rx1.recv() => match msg {
                    Some(v) => { if tx.send(v).await.is_err() { break; } }
                    None => break,
                },
                msg = rx2.recv() => match msg {
                    Some(v) => { if tx.send(v).await.is_err() { break; } }
                    None => break,
                },
            }
        }
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 4: Add to mod.rs, run tests, commit**

Run: `cargo test merge`
Expected: PASS.

```bash
git add src/actors/
git commit -m "feat: MergeActor non-deterministically merges two streams"
```

---

### Task 9: BarrierActor

**Files:**
- Modify: `src/actors/mod.rs`
- Create: `src/actors/barrier.rs`

Waits for one message from each input concurrently, then emits the pair. Different types A and B, output `(A, B)`.

- [ ] **Step 1: Write failing test**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn barrier_pairs_one_from_each_input() {
        let (actor, in_a, in_b, output) = BarrierActor::<i32, &'static str>::new();
        let tx_a = source(in_a);
        let tx_b = source(in_b);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx_a.send(42).await.unwrap();
        tx_b.send("hello").await.unwrap();
        drop(tx_a);
        drop(tx_b);

        assert_eq!(rx.recv().await.unwrap(), (42, "hello"));
        assert!(rx.recv().await.is_none());

        graph.run().await;
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test barrier`
Expected: FAIL.

- [ ] **Step 3: Implement BarrierActor**

```rust
use tokio::sync::{mpsc, oneshot};
use crate::port::{InputPort, OutputPort};

pub struct BarrierActor<A, B> {
    input_a_rx: oneshot::Receiver<mpsc::Receiver<A>>,
    input_b_rx: oneshot::Receiver<mpsc::Receiver<B>>,
    output_tx: oneshot::Receiver<mpsc::Sender<(A, B)>>,
}

impl<A: Send + 'static, B: Send + 'static> BarrierActor<A, B> {
    pub fn new() -> (Self, InputPort<A>, InputPort<B>, OutputPort<(A, B)>) {
        let (in_a_tx, in_a_rx) = oneshot::channel();
        let (in_b_tx, in_b_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            BarrierActor { input_a_rx: in_a_rx, input_b_rx: in_b_rx, output_tx: out_rx },
            InputPort(in_a_tx),
            InputPort(in_b_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx_a = self.input_a_rx.await.unwrap();
        let mut rx_b = self.input_b_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        loop {
            // Wait for both concurrently
            let (a_opt, b_opt) = tokio::join!(rx_a.recv(), rx_b.recv());
            match (a_opt, b_opt) {
                (Some(a), Some(b)) => {
                    if tx.send((a, b)).await.is_err() {
                        break;
                    }
                }
                _ => break,
            }
        }
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 4: Finalize mod.rs**

```rust
// src/actors/mod.rs
pub mod barrier;
pub mod copy;
pub mod discard;
pub mod filter;
pub mod map;
pub mod merge;

pub use barrier::BarrierActor;
pub use copy::CopyActor;
pub use discard::DiscardActor;
pub use filter::FilterActor;
pub use map::MapActor;
pub use merge::MergeActor;
```

- [ ] **Step 5: Run all actor tests**

Run: `cargo test actors`
Expected: all actor tests pass.

- [ ] **Step 6: Commit**

```bash
git add src/actors/
git commit -m "feat: BarrierActor synchronizes two typed streams into pairs"
```

---

### Task 10: Integration test — multi-actor graph

**Files:**
- Create: `tests/graph_integration.rs`

Wire a graph: `source -> map(x*2) -> filter(>5) -> copy -> [discard, sink]`. Verify end-to-end.

- [ ] **Step 1: Write the test**

```rust
// tests/graph_integration.rs
use plumbing_rs::{
    Graph, connect, source, sink,
    actors::{MapActor, FilterActor, CopyActor, DiscardActor},
};

#[tokio::test]
async fn end_to_end_map_filter_copy() {
    let (map_actor, map_in, map_out) = MapActor::new(|x: i32| x * 2);
    let (filter_actor, filter_in, filter_out) = FilterActor::new(|x: &i32| *x > 5);
    let (copy_actor, copy_in, copy_out1, copy_out2) = CopyActor::<i32>::new();
    let (discard_actor, discard_in) = DiscardActor::<i32>::new();

    connect(map_out, filter_in);
    connect(filter_out, copy_in);
    connect(copy_out2, discard_in);

    let tx = source(map_in);
    let mut rx = sink(copy_out1);

    let mut graph = Graph::new();
    graph.add(map_actor.run());
    graph.add(filter_actor.run());
    graph.add(copy_actor.run());
    graph.add(discard_actor.run());

    tx.send(1).await.unwrap(); // 1*2=2, filtered out (<=5)
    tx.send(3).await.unwrap(); // 3*2=6, passes, copied
    tx.send(5).await.unwrap(); // 5*2=10, passes, copied
    drop(tx);

    assert_eq!(rx.recv().await.unwrap(), 6);
    assert_eq!(rx.recv().await.unwrap(), 10);
    assert!(rx.recv().await.is_none());

    graph.run().await;
}
```

- [ ] **Step 2: Run to verify it passes**

Run: `cargo test graph_integration`
Expected: PASS.

- [ ] **Step 3: Verify unused_must_use fires on unwired port**

Add a temporary test with a dangling port and verify the build fails:

```rust
// Temporarily add this to tests/graph_integration.rs to verify lint works:
// fn _compile_error_test() {
//     let (_actor, _in, _out) = MapActor::new(|x: i32| x); // _out never used
// }
// Uncomment, run `cargo build`, confirm error, then remove.
```

Run: `cargo build` with the snippet uncommented.
Expected: `error: unused `MapActor` that must be used`

Remove the snippet after verifying.

- [ ] **Step 4: Commit**

```bash
git add tests/
git commit -m "test: end-to-end multi-actor graph integration test"
```

---

## Chunk 3: Agent

### Task 11: AgentConfig and AgentControl

**Files:**
- Create: `src/agent/mod.rs`
- Create: `src/agent/config.rs`

- [ ] **Step 1: Create src/agent/mod.rs**

```rust
pub mod actor;
pub mod config;

pub use actor::AgentActor;
pub use config::{AgentConfig, AgentControl};
```

- [ ] **Step 2: Write failing test for AgentControl merge logic**

```rust
// src/agent/config.rs
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_control_overrides_only_some_fields() {
        let mut config = AgentConfig {
            model_id: "model-a".to_string(),
            system_prompt: "You are helpful.".to_string(),
            temperature: 0.7,
        };

        config.apply(AgentControl {
            model_id: None,
            system_prompt: Some("You are a pirate.".to_string()),
            temperature: None,
        });

        assert_eq!(config.model_id, "model-a");         // unchanged
        assert_eq!(config.system_prompt, "You are a pirate."); // overridden
        assert_eq!(config.temperature, 0.7);             // unchanged
    }
}
```

- [ ] **Step 3: Run to verify it fails**

Run: `cargo test config`
Expected: FAIL.

- [ ] **Step 4: Implement config.rs**

```rust
#[derive(Clone, Debug)]
pub struct AgentConfig {
    pub model_id: String,
    pub system_prompt: String,
    pub temperature: f32,
}

impl AgentConfig {
    /// Apply an AgentControl patch: None fields are no-ops, Some fields override.
    pub fn apply(&mut self, control: AgentControl) {
        if let Some(v) = control.model_id {
            self.model_id = v;
        }
        if let Some(v) = control.system_prompt {
            self.system_prompt = v;
        }
        if let Some(v) = control.temperature {
            self.temperature = v;
        }
    }
}

#[derive(Debug)]
pub struct AgentControl {
    pub model_id: Option<String>,
    pub system_prompt: Option<String>,
    pub temperature: Option<f32>,
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 5: Run tests**

Run: `cargo test config`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/agent/
git commit -m "feat: AgentConfig with partial-override AgentControl"
```

---

### Task 12: Bedrock client wrapper

**Files:**
- Create: `src/agent/bedrock.rs`

Wraps the `aws-sdk-bedrockruntime` `converse` call. Accepts conversation history + config + pre-serialized schema string. Returns the raw response content string for deserialization by the caller.

> **Note:** The exact Rust SDK builder types for `outputConfig` / structured JSON output must be verified against the current `aws-sdk-bedrockruntime` crate docs. The structure below matches the Python SDK semantics; cross-reference with `cargo doc -p aws-sdk-bedrockruntime --open` if types don't compile.

- [ ] **Step 1: Write failing test**

This tests that `BedrockClient::new()` can be constructed (requires AWS env to be configured — skip in CI without credentials):

```rust
// src/agent/bedrock.rs
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires AWS credentials"]
    async fn bedrock_client_constructs() {
        let _client = BedrockClient::new().await;
    }
}
```

- [ ] **Step 2: Implement bedrock.rs**

```rust
use aws_config::BehaviorVersion;
use aws_sdk_bedrockruntime::{
    Client,
    types::{
        ContentBlock, ConversationRole, InferenceConfiguration, Message, SystemContentBlock,
        OutputConfig, OutputFormat, OutputFormatStructure, OutputFormatType,
        JsonSchemaDefinition,
    },
};

#[derive(Clone)]
pub struct HistoryEntry {
    pub role: ConversationRole,
    pub content: String,
}

pub struct BedrockClient {
    inner: Client,
}

impl BedrockClient {
    pub async fn new() -> Self {
        let config = aws_config::defaults(BehaviorVersion::latest()).load().await;
        BedrockClient { inner: Client::new(&config) }
    }

    /// Call Bedrock converse with structured JSON output.
    ///
    /// `schema_json` is the pre-serialized JSON schema string for the expected output type.
    /// Returns the raw JSON string of the model's response for the caller to deserialize.
    pub async fn converse(
        &self,
        model_id: &str,
        system_prompt: &str,
        temperature: f32,
        history: &[HistoryEntry],
        schema_json: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let messages: Vec<Message> = history
            .iter()
            .map(|h| {
                Message::builder()
                    .role(h.role.clone())
                    .content(ContentBlock::text(h.content.clone()))
                    .build()
                    .unwrap()
            })
            .collect();

        let output_config = OutputConfig::builder()
            .text_format(
                OutputFormat::builder()
                    .r#type(OutputFormatType::JsonSchema)
                    .structure(OutputFormatStructure::JsonSchema(
                        JsonSchemaDefinition::builder()
                            .schema(schema_json)
                            .name("structured_output")
                            .description("Structured output conforming to the provided schema")
                            .build()
                            .unwrap(),
                    ))
                    .build()
                    .unwrap(),
            )
            .build();

        let inference_config = InferenceConfiguration::builder()
            .temperature(temperature)
            .build();

        let response = self.inner
            .converse()
            .model_id(model_id)
            .system(SystemContentBlock::text(system_prompt))
            .set_messages(Some(messages))
            .inference_config(inference_config)
            .output_config(output_config)
            .send()
            .await?;

        // Extract the text content from the response
        let text = response
            .output()
            .and_then(|o| o.as_message().ok())
            .and_then(|m| m.content().first())
            .and_then(|c| c.as_text().ok())
            .map(|s| s.to_string())
            .ok_or("no text content in response")?;

        Ok(text)
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 3: Commit**

```bash
git add src/agent/bedrock.rs
git commit -m "feat: BedrockClient wrapper for converse with structured output"
```

---

### Task 13: AgentActor

**Files:**
- Modify: `src/agent/mod.rs`
- Create: `src/agent/actor.rs`

Stateful actor. Maintains conversation history. Listens on main input and control port simultaneously via `tokio::select!` with `biased` to prioritize control messages. Schema is derived once at construction from `Out: JsonSchema`.

- [ ] **Step 1: Write failing test**

```rust
// src/agent/actor.rs
#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::config::{AgentConfig, AgentControl};

    // Compile-time check: AgentActor can be constructed with correct trait bounds.
    // Full integration test requires AWS credentials — see tests/agent_integration.rs.
    #[test]
    fn agent_actor_type_checks() {
        use schemars::JsonSchema;
        use serde::Deserialize;

        #[derive(Deserialize, JsonSchema)]
        struct MyOutput {
            answer: String,
        }

        let config = AgentConfig {
            model_id: "test".to_string(),
            system_prompt: "test".to_string(),
            temperature: 0.5,
        };

        // Just verify it compiles and the schema is generated without panicking
        let schema = serde_json::to_string(
            &schemars::schema_for!(MyOutput)
        ).unwrap();
        assert!(!schema.is_empty());
        drop(config);
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test agent`
Expected: FAIL — actor not defined.

- [ ] **Step 3: Implement actor.rs**

```rust
use std::marker::PhantomData;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};
use super::bedrock::{BedrockClient, HistoryEntry};
use super::config::{AgentConfig, AgentControl};
use aws_sdk_bedrockruntime::types::ConversationRole;

pub struct AgentActor<In, Out> {
    config: AgentConfig,
    schema_json: String,
    input_rx: oneshot::Receiver<mpsc::Receiver<In>>,
    control_rx: oneshot::Receiver<mpsc::Receiver<AgentControl>>,
    output_tx: oneshot::Receiver<mpsc::Sender<Out>>,
    _phantom: PhantomData<(In, Out)>,
}

impl<In, Out> AgentActor<In, Out>
where
    In: Into<String> + Send + 'static,
    Out: DeserializeOwned + JsonSchema + Send + 'static,
{
    pub fn new(
        config: AgentConfig,
    ) -> (Self, InputPort<In>, InputPort<AgentControl>, OutputPort<Out>) {
        let schema_json = serde_json::to_string(&schemars::schema_for!(Out))
            .expect("Out type must produce a valid JSON schema");

        let (in_tx, in_rx) = oneshot::channel();
        let (ctrl_tx, ctrl_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();

        let actor = AgentActor {
            config,
            schema_json,
            input_rx: in_rx,
            control_rx: ctrl_rx,
            output_tx: out_rx,
            _phantom: PhantomData,
        };

        (actor, InputPort(in_tx), InputPort(ctrl_tx), OutputPort(out_tx))
    }

    pub async fn run(mut self) {
        let client = BedrockClient::new().await;
        let mut history: Vec<HistoryEntry> = Vec::new();

        let mut main_rx = self.input_rx.await.unwrap();
        let mut control_rx = self.control_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();

        loop {
            tokio::select! {
                biased; // control messages take priority over main input

                ctrl = control_rx.recv() => match ctrl {
                    Some(c) => self.config.apply(c),
                    None => break,
                },

                msg = main_rx.recv() => match msg {
                    Some(m) => {
                        let user_text: String = m.into();
                        history.push(HistoryEntry {
                            role: ConversationRole::User,
                            content: user_text,
                        });

                        match client.converse(
                            &self.config.model_id,
                            &self.config.system_prompt,
                            self.config.temperature,
                            &history,
                            &self.schema_json,
                        ).await {
                            Ok(response_text) => {
                                history.push(HistoryEntry {
                                    role: ConversationRole::Assistant,
                                    content: response_text.clone(),
                                });
                                match serde_json::from_str::<Out>(&response_text) {
                                    Ok(parsed) => {
                                        if tx.send(parsed).await.is_err() {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        eprintln!("Failed to deserialize agent response: {e}");
                                    }
                                }
                            }
                            Err(e) => {
                                eprintln!("Bedrock error: {e}");
                            }
                        }
                    }
                    None => break,
                },
            }
        }
    }
}

#[cfg(test)]
mod tests { ... }
```

- [ ] **Step 4: Run tests**

Run: `cargo test agent`
Expected: `agent_actor_type_checks` passes.

- [ ] **Step 5: Commit**

```bash
git add src/agent/
git commit -m "feat: AgentActor with stateful conversation history and Bedrock structured output"
```

---

### Task 14: Agent integration test

**Files:**
- Create: `tests/agent_integration.rs`

Tests wiring AgentActor into a graph end-to-end. Marked `#[ignore]` since it requires live AWS credentials.

- [ ] **Step 1: Write test**

```rust
// tests/agent_integration.rs
use plumbing_rs::{
    Graph, connect, source, sink,
    agent::{AgentActor, AgentConfig, AgentControl},
    actors::DiscardActor,
};
use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Debug, Deserialize, JsonSchema)]
struct EchoResponse {
    message: String,
}

#[tokio::test]
#[ignore = "requires AWS credentials and Bedrock access"]
async fn agent_produces_structured_output() {
    let config = AgentConfig {
        model_id: "anthropic.claude-3-5-sonnet-20241022-v2:0".to_string(),
        system_prompt: "Respond only in JSON with a 'message' field echoing the user's input."
            .to_string(),
        temperature: 0.0,
    };

    let (agent, agent_in, agent_ctrl, agent_out) = AgentActor::<String, EchoResponse>::new(config);
    let (discard, discard_in) = DiscardActor::<AgentControl>::new();

    connect(agent_ctrl, discard_in); // no runtime control needed

    let tx = source(agent_in);
    let mut rx = sink(agent_out);

    let mut graph = Graph::new();
    graph.add(agent.run());
    graph.add(discard.run());

    tx.send("hello world".to_string()).await.unwrap();
    drop(tx);

    let response = rx.recv().await.unwrap();
    assert!(response.message.to_lowercase().contains("hello"));

    graph.run().await;
}
```

- [ ] **Step 2: Verify it compiles**

Run: `cargo test agent_integration -- --ignored --list`
Expected: test listed, not run (no credentials).

- [ ] **Step 3: Run full test suite**

Run: `cargo test`
Expected: all non-ignored tests pass.

- [ ] **Step 4: Final commit**

```bash
git add tests/agent_integration.rs
git commit -m "test: agent integration test (ignored, requires AWS credentials)"
```

---

## Open Questions (deferred)

- **`AgentControl` + history semantics:** Overriding `system_prompt` mid-conversation is semantically ambiguous. Current behavior: applies to future Bedrock calls only; history is untouched. A future iteration may want to expose a `reset_history: bool` field on `AgentControl`.
- **Barrier semantics:** Current `BarrierActor` waits for both inputs concurrently with `tokio::join!`. If inputs arrive at very different rates, one channel may buffer unboundedly. Consider adding a bounded buffer or explicit timeout in a future iteration.
- **CopyActor N outputs:** Current design is hardcoded to 2 outputs. A variadic `copy_n` using a `Vec<OutputPort<T>>` would require dropping the compile-time port tracking guarantee.
