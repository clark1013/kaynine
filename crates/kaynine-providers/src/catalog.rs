//! Static model capability catalog with product-supplied overrides.
//!
//! Resolution order (spec §6.2): product overrides > static catalog > error.
//! The static catalog covers common OpenAI and Anthropic models; the
//! `openai-compatible` provider intentionally has no entries — every model
//! served through it must come with product-supplied overrides.

use kaynine_core::error::ProviderError;
use kaynine_core::provider::ModelCapabilities;
use serde_json::Value;
use std::collections::HashMap;

#[derive(Clone, Debug, Default)]
pub struct ModelCatalog {
    entries: HashMap<(String, String), ModelCapabilities>,
}

fn caps(
    context_tokens: u32,
    max_output_tokens: u32,
    supports_tools: bool,
    supports_images: bool,
    supports_reasoning: bool,
) -> ModelCapabilities {
    ModelCapabilities {
        context_tokens,
        max_output_tokens,
        supports_tools,
        supports_images,
        supports_reasoning,
    }
}

impl ModelCatalog {
    /// Built-in catalog: common OpenAI and Anthropic models.
    pub fn default_catalog() -> Self {
        let mut entries = HashMap::new();
        let openai = [
            ("gpt-4o", caps(128_000, 16_384, true, true, false)),
            ("gpt-4.1", caps(1_000_000, 32_768, true, true, false)),
            ("gpt-4.1-mini", caps(1_000_000, 32_768, true, true, false)),
            ("gpt-4.1-nano", caps(1_000_000, 32_768, true, true, false)),
            ("o3", caps(200_000, 100_000, true, true, true)),
            ("o4-mini", caps(200_000, 100_000, true, true, true)),
            ("gpt-5", caps(400_000, 128_000, true, true, true)),
            ("gpt-5-mini", caps(400_000, 128_000, true, true, true)),
        ];
        let anthropic = [
            ("claude-sonnet-4-5", caps(200_000, 64_000, true, true, true)),
            ("claude-opus-4-5", caps(200_000, 32_000, true, true, true)),
            ("claude-3-7-sonnet", caps(200_000, 64_000, true, true, true)),
            ("claude-3-5-sonnet", caps(200_000, 8_192, true, true, false)),
        ];
        for (model, c) in openai {
            entries.insert(("openai".into(), model.into()), c);
        }
        for (model, c) in anthropic {
            entries.insert(("anthropic".into(), model.into()), c);
        }
        Self { entries }
    }

    /// Catalog built purely from injected entries (for product extension or
    /// the `openai-compatible` provider, which ships no built-in entries).
    pub fn from_entries(entries: HashMap<(String, String), ModelCapabilities>) -> Self {
        Self { entries }
    }

    pub fn insert(&mut self, provider: &str, model: &str, capabilities: ModelCapabilities) {
        self.entries
            .insert((provider.to_string(), model.to_string()), capabilities);
    }

    pub fn get(&self, provider: &str, model: &str) -> Option<ModelCapabilities> {
        self.entries
            .get(&(provider.to_string(), model.to_string()))
            .copied()
    }

    /// Resolve capabilities for `provider`/`model`. Product overrides
    /// (`{"<model>": {context_tokens, ...}}`) win over the static catalog;
    /// an unknown model with no override is an error.
    pub fn resolve(
        &self,
        provider: &str,
        model: &str,
        overrides: &Value,
    ) -> Result<ModelCapabilities, ProviderError> {
        if !overrides.is_null() {
            if !overrides.is_object() {
                return Err(ProviderError::InvalidRequest(
                    "capability overrides must be an object mapping model name to capabilities"
                        .into(),
                ));
            }
            if let Some(entry) = overrides.get(model) {
                return caps_from_value(entry).ok_or_else(|| {
                    ProviderError::InvalidRequest(format!(
                        "invalid capability override for model {model}"
                    ))
                });
            }
        }
        self.get(provider, model).ok_or_else(|| {
            ProviderError::InvalidRequest(format!(
                "unknown model {model} for provider {provider}, provide capability overrides"
            ))
        })
    }
}

fn caps_from_value(v: &Value) -> Option<ModelCapabilities> {
    Some(ModelCapabilities {
        context_tokens: v.get("context_tokens")?.as_u64()? as u32,
        max_output_tokens: v.get("max_output_tokens")?.as_u64()? as u32,
        supports_tools: v.get("supports_tools")?.as_bool()?,
        supports_images: v.get("supports_images")?.as_bool()?,
        supports_reasoning: v.get("supports_reasoning")?.as_bool()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn override_beats_catalog_and_unknown_rejected() {
        let catalog = ModelCatalog::default_catalog();
        // Catalog hit.
        let c = catalog.resolve("openai", "gpt-4o", &Value::Null).unwrap();
        assert_eq!(c.context_tokens, 128_000);

        // Override wins even when the model is in the catalog.
        let overrides = serde_json::json!({
            "gpt-4o": {
                "context_tokens": 1000,
                "max_output_tokens": 500,
                "supports_tools": false,
                "supports_images": false,
                "supports_reasoning": true
            }
        });
        let c = catalog.resolve("openai", "gpt-4o", &overrides).unwrap();
        assert_eq!(c.context_tokens, 1000);
        assert_eq!(c.max_output_tokens, 500);
        assert!(!c.supports_tools);
        assert!(c.supports_reasoning);

        // Unknown model without override.
        let err = catalog
            .resolve("openai", "mystery", &Value::Null)
            .unwrap_err();
        assert!(matches!(&err, ProviderError::InvalidRequest(m) if m.contains("unknown model")));

        // Unknown model rescued by override.
        let overrides = serde_json::json!({
            "mystery": {
                "context_tokens": 10, "max_output_tokens": 5,
                "supports_tools": true, "supports_images": true, "supports_reasoning": false
            }
        });
        assert!(catalog.resolve("openai", "mystery", &overrides).is_ok());

        // Anthropic entries present; compatible has none.
        assert!(catalog.get("anthropic", "claude-sonnet-4-5").is_some());
        assert!(catalog.get("openai-compatible", "anything").is_none());
    }
}
