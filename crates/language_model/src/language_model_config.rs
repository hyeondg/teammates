//! Serializable model selection. No secret is stored here or in a profile revision.
use crate::{
    LanguageModel, LanguageModelProvider, rig_provider::RigProvider, transport::Transport,
};
use anyhow::{Context, Result, ensure};
use rig::{
    catalog::Catalog,
    http_client::DynHttpClient,
    providers::{
        openai::Route,
        registry::{ProviderConfig, ProviderId},
    },
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use url::{Host, Url};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LanguageModelConfig {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
}

impl LanguageModelConfig {
    /// Validate without reading credentials or contacting a provider.
    pub fn validate(&self) -> Result<()> {
        self.preset().map(drop)
    }

    fn preset(&self) -> Result<(ProviderId, ProviderConfig)> {
        let id = ProviderId::resolve(&self.provider)?;
        ensure!(
            !id.short_lived_key() && !matches!(id.vendor(), "chatgpt" | "copilot"),
            "provider requires an unsupported authentication flow"
        );
        ensure!(
            !self.model.is_empty()
                && self.model.trim() == self.model
                && !self.model.contains(['?', '#'])
                && self.model.len() <= 256
                && !self.model.contains(char::is_control),
            "invalid model name"
        );
        ensure!(self.max_tokens != Some(0), "max_tokens must be positive");
        ensure!(
            self.temperature
                .is_none_or(|value| value.is_finite() && value >= 0.0),
            "invalid temperature"
        );
        if let Some(name) = &self.api_key_env {
            ensure!(
                (1..=128).contains(&name.len())
                    && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "invalid api_key_env"
            );
        }
        // Azure requires a deployment endpoint and uses API-key header authentication.
        ensure!(
            id.vendor() != "azure.openai" || self.base_url.is_some(),
            "Azure requires base_url"
        );
        let mut config = id.config("").context("unsupported provider")?;
        if let Some(url) = &self.base_url {
            // Never forward a vendor's ambient credential to a profile-defined host.
            ensure!(
                !id.requires_credential() || self.api_key_env.is_some(),
                "custom endpoint requires explicit api_key_env"
            );
            validate_url(url)?;
            config = config.with_base_url(url);
            // A custom OpenAI endpoint implements the Chat Completions contract.
            if id.vendor() == "openai"
                && let ProviderConfig::OpenAi(openai) = config
            {
                config = ProviderConfig::OpenAi(openai.with_route(Route::Chat));
            }
        } else if config.base_url().starts_with("http://localhost:") {
            // Built-in local daemons must use a literal loopback address.
            let local = config.base_url().replacen("localhost", "127.0.0.1", 1);
            config = config.with_base_url(local);
        }
        validate_url(config.base_url())?;
        Ok((id, config))
    }

    fn credential(&self, id: ProviderId) -> Option<String> {
        let read = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        if let Some(key) = &self.api_key_env {
            return read(key);
        }
        if !id.requires_credential() {
            return Some(String::new());
        }
        id.api_key_envs().into_iter().find_map(read)
    }

    pub fn available(&self) -> bool {
        self.preset()
            .is_ok_and(|(id, _)| self.credential(id).is_some())
    }

    /// Resolve only for live inference. Replay never requires a credential.
    pub fn resolve(&self) -> Result<Arc<dyn LanguageModelProvider>> {
        let (id, preset) = self.preset()?;
        let key = self.credential(id).context("missing Rig credential")?;
        let http = DynHttpClient::new(Transport::new().context("transport_error")?);
        let provider_id = id.to_string();
        let facts = Catalog::builtin().facts(id, &self.model);
        let model = preset
            .with_credential(key)
            .completion_model(&self.model, http, facts);
        Ok(Arc::new(RigProvider {
            descriptor: LanguageModel {
                provider_id,
                id: self.model.clone(),
            },
            model,
            max_tokens: self.max_tokens,
            temperature: self.temperature,
        }))
    }
}

fn validate_url(value: &str) -> Result<()> {
    let url = Url::parse(value)?;
    let local = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    ensure!(
        url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && url.query().is_none()
            && (url.scheme() == "https" || (url.scheme() == "http" && local)),
        "invalid provider endpoint"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json, to_value};

    fn config(provider: &str) -> LanguageModelConfig {
        from_value(json!({"provider": provider, "model": "fixture"})).unwrap()
    }

    #[test]
    fn registered_presets_need_no_credentials_for_validation() {
        for name in [
            "openai",
            "anthropic",
            "gcp.gemini",
            "ollama/openai",
            "deepseek",
        ] {
            let model = config(name);
            model.validate().unwrap();
            assert_eq!(
                to_value(model).unwrap(),
                json!({"provider":name,"model":"fixture"})
            );
        }
        for name in [
            "",
            "unknown",
            "ollama",
            "chatgpt",
            "copilot",
            "azure.openai",
        ] {
            assert!(config(name).validate().is_err(), "{name}");
        }
    }

    #[test]
    fn explicit_key_is_required_even_on_an_anonymous_preset() {
        let mut model = config("ollama/openai");
        assert!(model.available());
        model.api_key_env = Some("TEAMMATES_MISSING_TEST_CREDENTIAL_5487".into());
        model.validate().unwrap();
        assert!(!model.available());
        assert!(model.resolve().is_err());
    }

    #[test]
    fn custom_endpoint_cannot_inherit_ambient_keys() {
        let mut model = config("anthropic");
        model.base_url = Some("https://example.org".into());
        assert!(model.validate().is_err());
        model.api_key_env = Some("CUSTOM_KEY".into());
        model.validate().unwrap();
        for url in [
            "http://example.org",
            "http://localhost",
            "https://user:key@example.org",
            "https://example.org?key=1",
            "https://example.org/#fragment",
        ] {
            model.base_url = Some(url.into());
            assert!(model.validate().is_err(), "{url}");
        }
    }

    #[test]
    fn rejects_incomplete_and_invalid_settings() {
        for value in [
            json!({"provider":"openai"}),
            json!({"model":"x"}),
            json!({"provider":"openai","model":"x","api_key":"secret"}),
        ] {
            assert!(from_value::<LanguageModelConfig>(value).is_err());
        }
        for (key, value) in [
            ("max_tokens", json!(0)),
            ("temperature", json!(-0.5)),
            ("api_key_env", json!("BAD KEY")),
            ("model", json!(" ")),
            ("model", json!("x?query")),
        ] {
            let mut settings = to_value(config("openai")).unwrap();
            settings[key] = value;
            assert!(
                from_value::<LanguageModelConfig>(settings)
                    .unwrap()
                    .validate()
                    .is_err(),
                "{key}"
            );
        }
    }

    #[test]
    fn provider_rejects_cross_profile_selection_before_streaming() -> anyhow::Result<()> {
        use crate::{LanguageModelRequest, Message};
        let provider = config("ollama/openai").resolve()?;
        let model = provider.default_model();
        assert_eq!(provider.id(), "ollama/openai");
        assert_eq!(model.id, "fixture");
        assert_eq!(provider.provided_models(), std::slice::from_ref(model));
        let request = || LanguageModelRequest::new(Message::user("question"));
        let mut other = model.clone();
        other.provider_id = "different".into();
        assert!(provider.stream_completion(&other, request()).is_err());
        let mut other = model.clone();
        other.id = "different".into();
        assert!(provider.stream_completion(&other, request()).is_err());
        let mut overridden = request();
        overridden.model = Some("different".into());
        assert!(provider.stream_completion(model, overridden).is_err());
        Ok(())
    }
}
