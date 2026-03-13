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

        assert_eq!(config.model_id, "model-a"); // unchanged
        assert_eq!(config.system_prompt, "You are a pirate."); // overridden
        assert_eq!(config.temperature, 0.7); // unchanged
    }
}
