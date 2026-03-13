# Chat Moderation Pipeline Example Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the hello-world `src/main.rs` with a self-contained chat moderation pipeline that demonstrates plumbing_rs's typed wiring model and two-agent coordination.

**Architecture:** Ten hardcoded messages flow through a classifier AgentActor whose `Classification` output is branched via `CopyActor` — one branch feeds a `sink` for the final summary, the other passes through `FilterActor` (violations only) → `MapActor` (formats context string) → a moderator AgentActor. After `graph.run()` both sinks are drained and a formatted summary is printed.

**Tech Stack:** Rust 2024, tokio, plumbing_rs (local crate), serde + schemars, aws-sdk-bedrockruntime via plumbing_rs's AgentActor.

---

## Implementation note: `original_message` field

The spec's `Classification` struct has two fields (`status`, `reason`). The plan adds a third: `original_message: String`. This is necessary because after `CopyActor` + `FilterActor` we only have `Classification` objects — the original `String` is gone. We need `original_message` to:
1. Pass the original text to the moderator agent (via MapActor formatting)
2. Display it in the final summary

The classifier's system prompt instructs it to echo the input back into this field.

The topology also gains a `MapActor` between `Filter` and `Moderator` to turn a `Classification` into a formatted prompt string. This is a bonus demonstration of `MapActor`.

---

## Chunk 1: Full Implementation

### Task 1: Replace main.rs with chat moderation pipeline

**Files:**
- Modify: `src/main.rs`

This is a single file change. There is no meaningful way to TDD a binary entrypoint that calls live LLM APIs, so the verification steps are: compile-time check, then a live run with AWS credentials.

- [ ] **Step 1: Replace src/main.rs with the full implementation**

```rust
use plumbing_rs::{
    actors::{CopyActor, FilterActor, MapActor},
    agent::{AgentActor, AgentConfig},
    connect, sink, source, Graph,
};
use schemars::JsonSchema;
use serde::Deserialize;

// ── Output types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Safe,
    Warning,
    Violation,
}

/// Agent A output. Clone required because it flows through CopyActor.
/// original_message carries the input text through the pipeline.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
struct Classification {
    status: Status,
    reason: String,
    original_message: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
enum Action {
    Warn,
    Mute,
    Ban,
}

/// Agent B output.
#[derive(Debug, Deserialize, JsonSchema)]
struct ModerationAction {
    action: Action,
    message_to_user: String,
    internal_note: String,
}

// ── Entry point ───────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    let messages: Vec<String> = vec![
        "Hey everyone, great discussion today!",
        "Can someone help me understand the refund policy?",
        "This product is absolute garbage, you're all scammers!!!",
        "I've been waiting 3 weeks for my order, this is ridiculous",
        "Thanks for the quick response, really appreciate it",
        "If you don't fix this I'm going to find out where you live",
        "Just leaving a quick review — 5 stars, amazing service",
        "Your competitor does this for half the price, why should I pay more?",
        "I will destroy this company on social media unless you refund me NOW",
        "Really enjoying the new features, keep up the good work",
    ]
    .into_iter()
    .map(String::from)
    .collect();

    let total = messages.len();

    let model_id = std::env::var("BEDROCK_MODEL_ID")
        .unwrap_or_else(|_| "anthropic.claude-3-5-sonnet-20241022-v2:0".to_string());

    // ── Actors ────────────────────────────────────────────────────────────────

    // Agent A: classifies each message
    let (classifier, classifier_in, classifier_ctrl, classifier_out) =
        AgentActor::<String, Classification>::new(AgentConfig {
            model_id: model_id.clone(),
            system_prompt: "You are a content moderation classifier. \
                For each message, classify it as safe, warning, or violation. \
                Copy the exact input text verbatim into the original_message field. \
                Provide a concise reason for your classification."
                .to_string(),
            temperature: 0.0,
        });

    // Branches the stream: one copy to collect all results, one to the violation path
    let (copy_actor, copy_in, copy_out1, copy_out2) = CopyActor::<Classification>::new();

    // Passes only violations downstream
    let (filter_actor, filter_in, filter_out) =
        FilterActor::new(|c: &Classification| c.status == Status::Violation);

    // Formats violation context as a natural-language prompt for Agent B
    let (map_actor, map_in, map_out) = MapActor::new(|c: Classification| {
        format!(
            "Message: \"{}\"\nFlagged reason: {}",
            c.original_message, c.reason
        )
    });

    // Agent B: decides moderation action for each violation
    let (moderator, moderator_in, moderator_ctrl, moderator_out) =
        AgentActor::<String, ModerationAction>::new(AgentConfig {
            model_id,
            system_prompt: "You are a moderation action specialist. \
                Given a policy-violating message and the reason it was flagged, \
                decide the appropriate action (warn/mute/ban), \
                draft a short message to send to the user, \
                and write a brief internal note."
                .to_string(),
            temperature: 0.3,
        });

    // ── Wiring ────────────────────────────────────────────────────────────────

    connect(classifier_out, copy_in);
    connect(copy_out2, filter_in);
    connect(filter_out, map_in);
    connect(map_out, moderator_in);

    // External boundaries: inject messages, discard unused control ports, collect outputs
    let tx = source(classifier_in);
    let _ctrl_classifier = source(classifier_ctrl); // no runtime reconfiguration needed
    let _ctrl_moderator = source(moderator_ctrl);   // no runtime reconfiguration needed
    let mut rx_classifications = sink(copy_out1);
    let mut rx_actions = sink(moderator_out);

    // ── Execution ─────────────────────────────────────────────────────────────

    let mut graph = Graph::new();
    graph.add(classifier.run());
    graph.add(copy_actor.run());
    graph.add(filter_actor.run());
    graph.add(map_actor.run());
    graph.add(moderator.run());

    // Feed all messages, then signal end of input
    for msg in messages {
        tx.send(msg).await.unwrap();
    }
    drop(tx);

    // Wait for all actors to finish — sink channels retain buffered output after actors exit
    graph.run().await;

    // Drain sinks
    let mut classifications = Vec::new();
    while let Some(c) = rx_classifications.recv().await {
        classifications.push(c);
    }
    let mut actions = Vec::new();
    while let Some(a) = rx_actions.recv().await {
        actions.push(a);
    }

    // ── Summary ───────────────────────────────────────────────────────────────

    let safe_count = classifications.iter().filter(|c| c.status == Status::Safe).count();
    let warning_count = classifications
        .iter()
        .filter(|c| c.status == Status::Warning)
        .count();
    let violation_count = classifications
        .iter()
        .filter(|c| c.status == Status::Violation)
        .count();

    let violations: Vec<&Classification> = classifications
        .iter()
        .filter(|c| c.status == Status::Violation)
        .collect();

    println!();
    println!("=== Moderation Summary ===");
    println!("Processed {} messages", total);
    println!();
    println!("  Safe:      {}", safe_count);
    println!("  Warning:   {}", warning_count);
    println!("  Violation: {}", violation_count);

    if !actions.is_empty() {
        println!();
        println!("=== Actions Taken ({}) ===", actions.len());
        for (i, (violation, action)) in violations.iter().zip(actions.iter()).enumerate() {
            let action_str = format!("{:?}", action.action).to_lowercase();
            println!();
            println!("[{}] \"{}\"", i + 1, violation.original_message);
            println!("    Action : {}", action_str);
            println!("    → \"{}\"", action.message_to_user);
            println!("    Note   : {}", action.internal_note);
        }
    }
    println!();
}
```

- [ ] **Step 2: Verify it compiles**

Run: `cargo check 2>&1`
Expected: no errors. Warnings about unused imports are OK.

If you see errors:
- `E0277` trait bound not satisfied → check that `Classification` derives `Clone` (needed for CopyActor)
- `E0369` binary operation on Status → check that `Status` derives `PartialEq`
- Missing import → add to the `use plumbing_rs::actors::` line

- [ ] **Step 3: Run cargo fmt and cargo clippy**

```bash
cargo fmt
cargo clippy 2>&1 | grep -E "^error|^warning\[" | grep -v "warning\[dead_code\]"
```

Fix any clippy errors (not warnings). `dead_code` warnings on the enum variants are expected and fine.

- [ ] **Step 4: Run the full test suite to verify nothing is broken**

```bash
cargo test 2>&1 | grep -E "^test result"
```

Expected: all existing tests still pass (14 passed, 1 ignored).

- [ ] **Step 5: Commit**

```bash
git add src/main.rs
git commit -m "$(cat <<'EOF'
feat: chat moderation pipeline example in main.rs

Demonstrates typed graph wiring + two-agent coordination:
- AgentA classifies messages (safe/warning/violation)
- CopyActor branches the stream
- FilterActor routes violations only
- MapActor formats context for AgentB
- AgentB determines moderation action
- Final summary printed after graph.run()

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

- [ ] **Step 6: Run the example with AWS credentials**

```bash
BEDROCK_MODEL_ID=anthropic.claude-3-5-sonnet-20241022-v2:0 \
AWS_REGION=us-east-1 \
cargo run 2>&1
```

Expected output (approximate — LLM responses will vary):
```

=== Moderation Summary ===
Processed 10 messages

  Safe:      4
  Warning:   3
  Violation: 3

=== Actions Taken (3) ===

[1] "This product is absolute garbage, you're all scammers!!!"
    Action : warn
    → "We take all feedback seriously..."
    Note   : aggressive language, no direct threat

[2] "If you don't fix this I'm going to find out where you live"
    Action : ban
    → "Your account has been suspended..."
    Note   : credible personal threat

[3] "I will destroy this company on social media unless you refund me NOW"
    Action : mute
    → "We'd like to resolve this privately..."
    Note   : coercive threat, escalation risk
```

If the run fails:
- `Bedrock error` in stderr → check AWS credentials and model access
- Panic at `rx.recv().await.unwrap()` → a classification failed silently; check `eprintln` output for deserialization errors
- Schema errors → the `enforce_additional_properties` fix in `src/agent/bedrock.rs` handles this automatically
