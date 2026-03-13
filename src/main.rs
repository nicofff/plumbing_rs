use plumbing_rs::{
    Graph,
    actors::{CopyActor, FilterActor, MapActor},
    agent::{AgentActor, AgentConfig},
    connect, sink, source,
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
    let _ctrl_moderator = source(moderator_ctrl); // no runtime reconfiguration needed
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

    let safe_count = classifications
        .iter()
        .filter(|c| c.status == Status::Safe)
        .count();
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
