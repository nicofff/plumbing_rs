use plumbing_rs::{
    Graph, source, sink,
    agent::{AgentActor, AgentConfig},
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

    let _ctrl_tx = source(agent_ctrl); // control port open, no updates sent
    let tx = source(agent_in);
    let mut rx = sink(agent_out);

    let mut graph = Graph::new();
    graph.add(agent.run());

    tx.send("hello world".to_string()).await.unwrap();
    drop(tx);

    let response = rx.recv().await.unwrap();
    assert!(response.message.to_lowercase().contains("hello"));

    graph.run().await;
}
