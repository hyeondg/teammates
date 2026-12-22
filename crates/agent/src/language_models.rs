//! Immutable native selections. Only the live turn may bind a secret to Rig.
use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use protocol::{LanguageModelId, LanguageModelProviderId};
use rig::DynModel;
use rig::catalog::{Catalog, ModelFacts, ModelSpec};
use rig::http_client::DynHttpClient;
use rig::operation::Completion;
use rig::providers::openai::Route;
use rig::providers::registry::{ProviderConfig, ProviderId};
use shared_string::SharedString;
use url::Url;

use crate::model_config::ModelConfig;
use crate::transport::Transport;

/// A descriptor is immutable after registry loading. Its preset always has
/// an empty credential. Only the live handle receives the current secret.
#[derive(Debug)]
pub(super) struct LanguageModel {
    pub id: LanguageModelId,
    pub name: SharedString,
    pub provider_id: LanguageModelProviderId,
    pub provider_name: SharedString,
    pub spec: Option<Arc<ModelSpec>>,
    upstream: SharedString,
    provider: ProviderId,
    preset: ProviderConfig,
    facts: ModelFacts,
    api_key_env: Option<String>,
}

#[derive(Default)]
pub(super) struct LanguageModels(BTreeMap<String, Arc<LanguageModel>>);

impl LanguageModels {
    pub fn register(&mut self, key: &str, config: &ModelConfig) -> Result<Arc<LanguageModel>> {
        let model = Arc::new(config.bind(key)?);
        self.0.insert(key.to_owned(), model.clone());
        Ok(model)
    }

    /// Whitelist display metadata. Never serialize the provider, spec or endpoint.
    pub fn display(&self) -> BTreeMap<&str, serde_json::Value> {
        self.0
            .iter()
            .map(|(key, m)| {
                (
                    key.as_str(),
                    serde_json::json!({
                      "id":m.id,"name":m.name.as_str(),"provider_id":m.provider_id,
                      "provider_name":m.provider_name.as_str(),
                      "context_window":m.spec.as_ref().and_then(|s| s.context_window)
                    }),
                )
            })
            .collect()
    }
}

/// Resolution is scoped to the one configured descriptor authorized for
/// this profile. A missing catalog row does not make a selection unresolved.
#[derive(Clone)]
pub(super) enum ThreadModel {
    Unset,
    Unresolved(LanguageModelId),
    Ready(Arc<LanguageModel>),
}

impl ThreadModel {
    pub fn resolve(saved: Option<LanguageModelId>, allowed: &Arc<LanguageModel>) -> Self {
        match saved {
            None => Self::Unset,
            Some(id) if id == allowed.id => Self::Ready(allowed.clone()),
            Some(id) => Self::Unresolved(id),
        }
    }

    pub fn ready(&self) -> Result<&Arc<LanguageModel>> {
        match self {
            Self::Ready(model) => Ok(model),
            _ => anyhow::bail!("select a configured model before inference"),
        }
    }
}

impl ModelConfig {
    fn bind(&self, key: &str) -> Result<LanguageModel> {
        let (provider, preset) = self.preset()?;
        let endpoint = Url::parse(preset.base_url())?;
        let endpoint = endpoint.as_str().trim_end_matches('/');
        let route = match &preset {
            ProviderConfig::OpenAi(api) => match api.completion_route() {
                Route::Chat => "chat",
                Route::Responses => "responses",
            },
            _ => preset.format().as_str(),
        };
        let provider_id =
            LanguageModelProviderId::from_config(key, &provider.to_string(), route, endpoint);
        let facts = Catalog::builtin().facts(provider, &self.model);
        let spec = facts.spec().cloned().map(Arc::new);
        let name = spec
            .as_ref()
            .map(|s| &s.display_name)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.model);
        Ok(LanguageModel {
            id: LanguageModelId::from_provider(provider_id, &self.model),
            provider_id,
            provider,
            preset: preset.with_base_url(endpoint),
            facts,
            name: name.as_str().into(),
            provider_name: provider.vendor().into(),
            upstream: self.model.as_str().into(),
            api_key_env: self.api_key_env.clone(),
            spec,
        })
    }
}
impl LanguageModel {
    fn credential(&self) -> Option<String> {
        let id = self.provider;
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
        self.credential().is_some()
    }

    /// Resolve once per turn. A later turn must observe rotation or revocation.
    pub fn connect(&self) -> Result<DynModel<Completion>> {
        let key = self
            .credential()
            .context(crate::execution::ExecutionError::MissingCredential)?;
        let http = DynHttpClient::new(Transport::new().context("transport_error")?);
        Ok(self.preset.clone().with_credential(key).completion_model(
            &self.upstream,
            http,
            self.facts.clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{from_value, json, to_value};

    use super::*;

    fn config(provider: &str) -> ModelConfig {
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
            model.bind("review").unwrap();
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
            assert!(config(name).bind("review").is_err(), "{name}");
        }
    }

    #[test]
    fn explicit_key_is_required_even_on_an_anonymous_preset() {
        let mut model = config("ollama/openai");
        assert!(model.bind("review").unwrap().available());
        model.api_key_env = Some("TEAMMATES_MISSING_TEST_CREDENTIAL_5487".into());
        let bound = model.bind("review").unwrap();
        assert!(!bound.available());
        assert!(bound.connect().is_err());
    }

    #[test]
    fn custom_endpoint_cannot_inherit_ambient_keys() {
        let mut model = config("anthropic");
        model.base_url = Some("https://example.org".into());
        assert!(model.bind("review").is_err());
        model.api_key_env = Some("CUSTOM_KEY".into());
        model.bind("review").unwrap();
        for url in [
            "http://example.org",
            "http://localhost",
            "https://user:key@example.org",
            "https://example.org?key=1",
            "https://example.org/#fragment",
        ] {
            model.base_url = Some(url.into());
            assert!(model.bind("review").is_err(), "{url}");
        }
    }

    #[test]
    fn rejects_incomplete_and_invalid_settings() {
        for value in [
            json!({"provider":"openai"}),
            json!({"model":"x"}),
            json!({"provider":"openai","model":"x","api_key":"secret"}),
        ] {
            assert!(from_value::<ModelConfig>(value).is_err());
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
                from_value::<ModelConfig>(settings)
                    .unwrap()
                    .bind("review")
                    .is_err(),
                "{key}"
            );
        }
    }

    #[test]
    fn identity_tracks_the_effective_provider_and_exact_upstream_key() -> Result<()> {
        let mut config = config("openai");
        config.model = "org/model:v1".into();
        config.api_key_env = Some("FIRST_KEY".into());
        config.base_url = Some("https://EXAMPLE.org:443/a/../v1/".into());
        let a = config.bind("review")?;
        assert!(a.spec.is_none());
        assert!(a.preset.is_unauthenticated());
        config.provider = "openai/openai".into();
        config.api_key_env = Some("ROTATED_KEY".into());
        config.base_url = Some("https://example.org/v1".into());
        config.temperature = Some(0.1);
        let b = config.bind("review")?;
        assert_eq!((a.provider_id, a.id), (b.provider_id, b.id));
        assert_ne!(a.id, config.bind("peer")?.id);
        config.base_url = Some("https://other.example.org/v1".into());
        let other = config.bind("review")?;
        assert_ne!(a.provider_id, other.provider_id);
        assert_ne!(a.id, other.id);
        config.model = "org/model:v2".into();
        let next = config.bind("review")?;
        assert_eq!(other.provider_id, next.provider_id);
        assert_ne!(other.id, next.id);
        Ok(())
    }

    #[test]
    fn known_specs_are_optional_and_display_names_do_not_route_calls() -> Result<()> {
        let mut preset = config("openai");
        preset.model = "gpt-4o".into();
        let known = preset.bind("review")?;
        assert!(known.spec.is_some());
        let mut custom = config("ollama/openai");
        custom.model = "local/org:custom".into();
        let mut descriptor = custom.bind("review")?;
        assert!(descriptor.spec.is_none());
        let original = descriptor.id;
        descriptor.name = "Friendly name".into();
        descriptor.provider_name = "Local".into();
        assert_eq!(original, descriptor.id);
        assert_eq!(descriptor.connect()?.id(), Some("local/org:custom"));
        let bound = Arc::new(descriptor);
        assert!(ThreadModel::resolve(None, &bound).ready().is_err());
        assert!(
            ThreadModel::resolve(Some(known.id), &bound)
                .ready()
                .is_err()
        );
        assert!(Arc::ptr_eq(
            ThreadModel::resolve(Some(original), &bound).ready()?,
            &bound
        ));
        Ok(())
    }

    #[test]
    fn live_model_is_bound_to_the_selected_profile() -> Result<()> {
        let model = config("ollama/openai").bind("review")?.connect()?;
        assert_eq!(model.id(), Some("fixture"));
        Ok(())
    }
}

#[cfg(test)]
mod responses;
