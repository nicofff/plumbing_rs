# Chat Moderation Pipeline — main.rs Example Design

**Goal:** Demonstrate plumbing_rs's typed wiring model and multi-agent coordination via a self-contained chat moderation pipeline in `src/main.rs`.

**Demonstrates:**
- Compile-time graph wiring (`connect`, `source`, `sink`, `#[must_use]` ports)
- Two `AgentActor` nodes with different roles collaborating in a pipeline
- `CopyActor` branching a stream
- `FilterActor` routing only violations to the second agent
- Two sinks collecting structured results for a final summary

---

## Graph Topology

```
hardcoded Vec<String> (source)
         │
         ▼
   AgentA: Classifier          — classifies each message: safe / warning / violation + reason
         │ Classification
         ▼
       Copy
      /    \
     /      \
    ▼        ▼
sink_c    Filter(status == Violation)
(all)          │ Classification
               ▼
         AgentB: Moderator     — determines action + drafts user-facing message
               │ ModerationAction
               ▼
            sink_a
```

After `graph.run()` completes, the main thread reads both sinks and prints a summary.

---

## Output Types

```rust
#[derive(Debug, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Status { Safe, Warning, Violation }

#[derive(Debug, Deserialize, JsonSchema)]
struct Classification {
    status: Status,
    reason: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
enum Action { Warn, Mute, Ban }

#[derive(Debug, Deserialize, JsonSchema)]
struct ModerationAction {
    action: Action,
    message_to_user: String,
    internal_note: String,
}
```

---

## Sample Input

10 hardcoded messages exercising all three classification outcomes:

```rust
let messages = vec![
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
];
```

---

## Agent Configs

**Agent A — Classifier**
- `system_prompt`: "You are a content moderation classifier. Classify each message as safe, warning, or violation. Provide a brief reason."
- `temperature`: 0.0

**Agent B — Moderator**
- `system_prompt`: "You are a moderation action specialist. Given a policy-violating message, decide the appropriate action (warn/mute/ban), draft a message to the user, and write an internal note."
- `temperature`: 0.3

---

## Final Output Format

```
=== Moderation Summary ===
Processed 10 messages

  Safe:      4
  Warning:   3
  Violation: 3

=== Actions Taken (3) ===

[1] "This product is absolute garbage, you're all scammers!!!"
    Action : warn
    → "We understand your frustration and want to help..."
    Note   : aggressive language, no direct threat

[2] "If you don't fix this I'm going to find out where you live"
    Action : ban
    → "Your account has been suspended..."
    Note   : credible personal threat

[3] "I will destroy this company on social media unless you refund me NOW"
    Action : mute
    → "We'd like to resolve this for you privately..."
    Note   : coercive, escalation risk
```

---

## File Changes

- Modify: `src/main.rs` — replace hello world with the full example
- No new files needed (all types defined locally in main.rs)

---

## Notes

- `main.rs` uses `#[tokio::main]` since the graph is async
- The `Classification` type flows through `CopyActor` so it must be `Clone`
- The `Filter` predicate checks `c.status == Status::Violation`
- The model ID and AWS region should be configurable via environment variables (`BEDROCK_MODEL_ID`, `AWS_REGION`) with sensible defaults
