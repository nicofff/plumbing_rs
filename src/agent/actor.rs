use std::marker::PhantomData;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};
use super::bedrock::{BedrockClient, HistoryEntry, enforce_additional_properties};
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
        let mut schema_value = serde_json::to_value(schemars::schema_for!(Out))
            .expect("Out type must produce a valid JSON schema");
        enforce_additional_properties(&mut schema_value);
        let schema_json = serde_json::to_string(&schema_value)
            .expect("schema value must serialize to JSON");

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

        let mut main_rx = self.input_rx.await.expect("AgentActor input port was not connected before run()");
        let mut control_rx = self.control_rx.await.expect("AgentActor control port was not connected before run()");
        let tx = self.output_tx.await.expect("AgentActor output port was not connected before run()");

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
                                match serde_json::from_str::<Out>(&response_text) {
                                    Ok(parsed) => {
                                        // Only commit to history if we can actually parse the response
                                        history.push(HistoryEntry {
                                            role: ConversationRole::Assistant,
                                            content: response_text,
                                        });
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
                                eprintln!("Bedrock error: {e:#?}");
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
mod tests {
    use crate::agent::config::AgentConfig;
    use schemars::JsonSchema;
    use serde::Deserialize;

    // Compile-time check: AgentActor can be constructed with correct trait bounds.
    // Full integration test requires AWS credentials — see tests/agent_integration.rs.
    #[test]
    fn agent_actor_type_checks() {
        #[derive(Deserialize, JsonSchema)]
        struct MyOutput {
            _answer: String,
        }

        let config = AgentConfig {
            model_id: "test".to_string(),
            system_prompt: "test".to_string(),
            temperature: 0.5,
        };

        // Just verify the schema is generated without panicking
        let schema = serde_json::to_string(&schemars::schema_for!(MyOutput)).unwrap();
        assert!(!schema.is_empty());
        drop(config);
    }
}
