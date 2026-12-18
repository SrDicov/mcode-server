//! Declarative provider inventory shared by the daemon and the out-of-process
//! adapters. The data lives in `config.json` (`providers`); this module only
//! holds the shape and the lookup so every consumer reads the same contract.

/// One upstream the daemon may route a model to.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ProviderConfig<'a> {
    /// Stable id, also used as the model namespace (`providerID`).
    pub id: &'a str,
    /// Public label shown by clients.
    pub name: &'a str,
    /// API root, for example `https://api.openkodo.ai/v1`.
    pub base_url: &'a str,
    /// Resolved API key; `None` sends no `Authorization` header.
    pub api_key: Option<&'a str>,
    /// Advertised model ids served by this provider.
    pub models: &'a [&'a str],
    /// Reasoning efforts the provider advertises for the models (discovered).
    pub efforts: &'a [&'a str],
    /// Per-model context/output overrides keyed by model id (discovered).
    pub limits: &'a [(&'a str, u32, u32)],
}

/// One `providers[]` entry as written in `config.json`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct DeclaredProvider<'a> {
    /// Stable id, also used as the model namespace (`providerID`).
    pub id: &'a str,
    /// Public label; defaults to `id` when absent.
    pub name: Option<&'a str>,
    /// API root, for example `https://api.openkodo.ai/v1`.
    pub base_url: &'a str,
    /// Inline key; prefer `api_key_env` so the key stays out of the file.
    pub api_key: Option<&'a str>,
    /// Environment variable that holds the key.
    pub api_key_env: Option<&'a str>,
}

impl DeclaredProvider<'_> {
    /// Returns the inline key, trimmed, when non-empty.
    #[must_use]
    pub fn inline_key(&self) -> Option<&str> {
        self.api_key.map(str::trim).filter(|k| !k.is_empty())
    }
}

/// Returns the provider that serves `model`, or `None` when no provider lists it.
#[must_use]
pub fn provider_for_model<'a, 'b>(
    providers: &'b [ProviderConfig<'a>],
    model: &str,
) -> Option<&'b ProviderConfig<'a>> {
    providers.iter().find(|p| p.models.contains(&model))
}

/// Returns the provider with `id`.
#[must_use]
pub fn provider_by_id<'a, 'b>(
    providers: &'b [ProviderConfig<'a>],
    id: &str,
) -> Option<&'b ProviderConfig<'a>> {
    providers.iter().find(|p| p.id == id)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A_MODELS: &[&str] = &["a1", "a2"];
    const B_MODELS: &[&str] = &["b1"];

    #[test]
    fn routes_models_to_their_provider_and_reports_unknown() {
        let providers = [
            ProviderConfig {
                id: "a",
                name: "A",
                base_url: "https://a/v1",
                api_key: Some("ka"),
                models: A_MODELS,
                efforts: &[],
                limits: &[],
            },
            ProviderConfig {
                id: "b",
                name: "B",
                base_url: "https://b/v1",
                api_key: None,
                models: B_MODELS,
                efforts: &[],
                limits: &[],
            },
        ];
        assert_eq!(provider_for_model(&providers, "a2").unwrap().id, "a");
        assert_eq!(provider_for_model(&providers, "b1").unwrap().id, "b");
        assert!(provider_for_model(&providers, "missing").is_none());
        assert_eq!(
            provider_by_id(&providers, "b").unwrap().base_url,
            "https://b/v1"
        );
        assert!(provider_by_id(&providers, "z").is_none());
    }
}
