use aws_config::BehaviorVersion;
use serde_json::Value;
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

/// Bedrock requires `additionalProperties: false` on every object in the schema.
/// schemars doesn't emit this by default, so we add it recursively.
pub fn enforce_additional_properties(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if map.contains_key("properties") {
                map.insert("additionalProperties".to_string(), Value::Bool(false));
            }
            for v in map.values_mut() {
                enforce_additional_properties(v);
            }
        }
        Value::Array(arr) => {
            for v in arr.iter_mut() {
                enforce_additional_properties(v);
            }
        }
        _ => {}
    }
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
                    .content(ContentBlock::Text(h.content.clone()))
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
            .system(SystemContentBlock::Text(system_prompt.to_string()))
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
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires AWS credentials"]
    async fn bedrock_client_constructs() {
        let _client = BedrockClient::new().await;
    }
}
