# plumbing_rs

A typed concurrent dataflow runtime for coordinating LLM agents in Rust inspired by https://johncarlosbaez.wordpress.com/2026/03/11/a-typed-language-for-agent-coordination/

You define a computation graph by connecting typed actors with port handles. Unwired ports are **compile errors** — the graph is checked before it runs.

```
source → AgentA → Copy → Filter → AgentB → sink
                     ↓
                   sink
```

Each actor runs as a tokio task. Channels are created lazily at `connect()` time.

---

## Core idea

Every actor constructor returns typed port handles:

```rust
let (map, input, output) = MapActor::new(|x: i32| x * 2);
```

You wire actors together by consuming those handles:

```rust
connect(output, next_input);   // typed — won't compile if types don't match
let tx = source(input);        // external entry point
let rx = sink(output);         // external exit point
```

`InputPort<T>` and `OutputPort<T>` are `#[must_use]`. The crate root sets `#![deny(unused_must_use)]`, so leaving a port unconnected is a **compile error**, not a runtime surprise.

---

## Structural actors

| Actor | Ports | Behaviour |
|---|---|---|
| `MapActor<A, B>` | 1 in, 1 out | transforms every message |
| `FilterActor<T>` | 1 in, 1 out | passes messages matching a predicate |
| `CopyActor<T>` | 1 in, 2 out | clones each message to both outputs |
| `MergeActor<T>` | 2 in, 1 out | non-deterministically merges two streams |
| `BarrierActor<A, B>` | 2 in, 1 out | waits for one from each input, emits `(A, B)` |
| `DiscardActor<T>` | 1 in | drains and drops all messages |

---

## AgentActor

The primary compute node. Wraps an AWS Bedrock LLM call with stateful conversation history.

```rust
#[derive(Deserialize, JsonSchema)]
struct MyOutput {
    answer: String,
    confidence: f32,
}

let (agent, input, control, output) =
    AgentActor::<String, MyOutput>::new(AgentConfig {
        model_id: "anthropic.claude-3-5-sonnet-20241022-v2:0".to_string(),
        system_prompt: "You are a helpful assistant.".to_string(),
        temperature: 0.7,
    });
```

- **`In: Into<String>`** — the input type is converted to the user message
- **`Out: Deserialize + JsonSchema`** — the JSON schema is derived at construction time and passed to Bedrock's structured output API; responses are deserialized directly into `Out`
- **Control port** — send `AgentControl` messages at runtime to update `model_id`, `system_prompt`, or `temperature` without restarting

---

## Example — chat moderation pipeline

`src/main.rs` demonstrates two agents collaborating:

```
messages → Classifier → Copy ──────────────────→ sink (all results)
                          └→ Filter(violation) → Moderator → sink (actions)
```

The classifier runs each message through Agent A, which returns a typed `Classification`. Violations are routed to Agent B (the moderator), which decides `warn / mute / ban` and drafts a response. `Classification` implements `Into<String>` so it passes directly as Agent B's input without an intermediate map step.

**Run it:**

```bash
export BEDROCK_MODEL_ID=anthropic.claude-3-5-sonnet-20241022-v2:0
export AWS_REGION=us-east-1
cargo run
```

**Output:**

```
=== Moderation Summary ===
Processed 10 messages

  Safe:      4
  Warning:   3
  Violation: 3

=== Actions Taken (3) ===

[1] "This product is absolute garbage, you're all scammers!!!"
    Action : warn
    → "We understand your frustration and want to help resolve this."
    Note   : aggressive language, no direct threat

[2] "If you don't fix this I'm going to find out where you live"
    Action : ban
    → "Your account has been suspended due to a violation of our community guidelines."
    Note   : credible personal threat

[3] "I will destroy this company on social media unless you refund me NOW"
    Action : mute
    → "We'd like to resolve this for you. Please check your email for next steps."
    Note   : coercive threat, escalation risk
```

---

## Requirements

- Rust 2024 edition
- AWS credentials with Bedrock access (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`)
- Bedrock model access enabled for your chosen model in your AWS account
