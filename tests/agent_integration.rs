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

    connect(agent_ctrl, discard_in);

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
