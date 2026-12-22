//! Serialized model configuration. Derived IDs, catalog data and credentials
//! never contribute to the profile revision.
use anyhow::{Context, Result, ensure};
use rig::providers::openai::Route;
use rig::providers::registry::{ProviderConfig, ProviderId};
use serde::{Deserialize, Serialize};
use url::{Host, Url};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ModelConfig {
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

impl ModelConfig {
    pub(super) fn preset(&self) -> Result<(ProviderId, ProviderConfig)> {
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
