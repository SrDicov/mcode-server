//! Global-first configuration, `allow`/`ask`/`deny` permission policy (`tool:subject*`),
//! and global-only enforcement for `hooks`, `plugins`, and `mcpServers`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::Result;

/// Evaluated permission outcome for one tool invocation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Allow,
    Ask,
    Deny,
}

/// Permission rule lists (`deny` always overrides `allow` and `ask`, including `--yolo`).
#[derive(Clone, Debug, Default, Deserialize)]
pub struct PermissionsConfig {
    #[serde(default)]
    pub allow: Vec<String>,
    #[serde(default)]
    pub ask: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
    #[serde(default)]
    pub default: Option<String>,
}

impl PermissionsConfig {
    /// Evaluates `(tool, subject)`: `deny` -> `allow` -> `ask` -> `default` -> read-only heuristic.
    #[must_use]
    pub fn decision(&self, tool: &str, subject: &str) -> Decision {
        if self.deny.iter().any(|r| rule_matches(r, tool, subject)) {
            return Decision::Deny;
        }
        if self.allow.iter().any(|r| rule_matches(r, tool, subject)) {
            return Decision::Allow;
        }
        if self.ask.iter().any(|r| rule_matches(r, tool, subject)) {
            return Decision::Ask;
        }
        match self.default.as_deref() {
            Some("allow") => Decision::Allow,
            Some("deny") => Decision::Deny,
            Some(_) => Decision::Ask,
            None if is_read_only_tool(tool) => Decision::Allow,
            None => Decision::Ask,
        }
    }

    /// Merges project overlay onto global config cleanly while keeping ALL global `deny` rules active.
    #[must_use]
    pub fn overlay(&self, local: Option<&Self>) -> Self {
        let Some(loc) = local else {
            return self.clone();
        };
        let mut deny = self.deny.clone();
        deny.extend(loc.deny.iter().cloned());
        Self {
            allow: if loc.allow.is_empty() {
                self.allow.clone()
            } else {
                loc.allow.clone()
            },
            ask: if loc.ask.is_empty() {
                self.ask.clone()
            } else {
                loc.ask.clone()
            },
            deny,
            default: loc.default.clone().or_else(|| self.default.clone()),
        }
    }
}

#[must_use]
pub fn is_read_only_tool(tool: &str) -> bool {
    matches!(tool, "read_file" | "list_dir" | "grep" | "skill")
}

/// Glob-matches `rule` against `(tool, subject)` (`tool:subject_glob` or `tool_glob`).
#[must_use]
pub fn rule_matches(rule: &str, tool: &str, subject: &str) -> bool {
    let trimmed = rule.trim();
    if trimmed.is_empty() {
        return false;
    }
    if let Some((tpat, spat)) = trimmed.split_once(':') {
        let tool_ok = tpat == "*" || glob_match(tpat, tool);
        let subj = spat.trim();
        let subj_ok = subj.is_empty() || glob_match(subj, subject);
        tool_ok && subj_ok
    } else {
        glob_match(trimmed, tool)
    }
}

/// Simple wildcard matcher (`*` matches 0..N chars, `?` matches 1 char).
#[must_use]
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None::<usize>, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// External MCP server configuration (trusted **global-only**).
#[derive(Clone, Debug, Default, Deserialize)]
pub struct McpServerSpec {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Global-only lifecycle hooks (`hooks.pre_tool`).
#[derive(Clone, Debug, Default, Deserialize)]
pub struct HooksConfig {
    #[serde(default)]
    pub pre_tool: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct RawConfigFile {
    #[serde(default)]
    permissions: Option<PermissionsConfig>,
    #[serde(default)]
    hooks: Option<HooksConfig>,
    #[serde(default)]
    plugins: Vec<String>,
    #[serde(default, rename = "mcpServers")]
    mcp_servers: BTreeMap<String, McpServerSpec>,
    #[serde(default)]
    prompt_timeout_s: Option<u32>,
    #[serde(default)]
    allow_outside_reads: Option<bool>,
    #[serde(default)]
    providers: Vec<RawProvider>,
    #[serde(default)]
    default_provider: Option<String>,
}

/// One `providers[]` entry in `config.json`.
#[derive(Clone, Debug, Default, Deserialize)]
struct RawProvider {
    id: String,
    #[serde(default)]
    name: Option<String>,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    models: Vec<RawProviderModel>,
}

/// One `providers[].models[]` entry; `context`/`output` override `model_caps`.
#[derive(Clone, Debug, Default, Deserialize)]
struct RawProviderModel {
    id: String,
    #[serde(default)]
    context: Option<u32>,
    #[serde(default)]
    output: Option<u32>,
    #[serde(default)]
    vision: Option<bool>,
}

/// A resolved provider (owned) as declared in `config.json`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderEntry {
    pub id: String,
    pub name: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub models: Vec<ModelEntry>,
}

/// A resolved model: id plus the limits advertised for it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelEntry {
    pub id: String,
    pub context_window: u32,
    /// Provider cap on input tokens when below `context_window`.
    pub input_limit: Option<u32>,
    pub max_output: u32,
    pub supports_reasoning: bool,
    pub supports_tools: bool,
    pub input: &'static [&'static str],
    pub output: &'static [&'static str],
    pub temperature: Option<bool>,
    /// Reasoning efforts the model accepts (`low|medium|high|...`).
    pub efforts: Vec<String>,
    /// Whether the provider requires wallet balance for this model.
    pub wallet_only: bool,
    /// Where the metadata came from: `"config"` (declared) or `"discovered"`.
    pub source: &'static str,
}

/// Effective daemon/session configuration (`hooks`, `plugins`, and `mcpServers` are strictly global-only).
#[derive(Clone, Debug)]
pub struct RuntimeConfig {
    pub permissions: PermissionsConfig,
    pub hooks: HooksConfig,
    pub plugins: Vec<String>,
    pub mcp_servers: BTreeMap<String, McpServerSpec>,
    pub prompt_timeout_s: u32,
    pub allow_outside_reads: bool,
    pub ignored_project_executables: usize,
    /// Declared upstreams; empty means the built-in default provider.
    pub providers: Vec<ProviderEntry>,
    /// Id of the provider whose first model is the default.
    pub default_provider: Option<String>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            permissions: PermissionsConfig::default(),
            hooks: HooksConfig::default(),
            plugins: Vec::new(),
            mcp_servers: BTreeMap::new(),
            prompt_timeout_s: mcode_core::DEFAULT_PROMPT_TIMEOUT_S,
            allow_outside_reads: false,
            ignored_project_executables: 0,
            providers: Vec::new(),
            default_provider: None,
        }
    }
}

impl ProviderEntry {
    /// Merges a discovered model into this provider, replacing a declared
    /// entry with the same id or appending it. Discovered data wins.
    pub fn merge_discovered(&mut self, m: ModelEntry) {
        if let Some(slot) = self.models.iter_mut().find(|e| e.id == m.id) {
            *slot = m;
        } else {
            self.models.push(m);
        }
    }

    /// Model ids as `&str` slices, for `mcode_core::providers::ProviderConfig`.
    #[must_use]
    pub fn model_ids(&self) -> Vec<&str> {
        self.models.iter().map(|m| m.id.as_str()).collect()
    }
}

impl RuntimeConfig {
    /// Resolves the provider with `id`.
    #[must_use]
    pub fn provider_by_id(&self, id: &str) -> Option<&ProviderEntry> {
        self.providers.iter().find(|p| p.id == id)
    }
}

/// Resolves global config (`MCODE_CONFIG` > `$XDG_CONFIG_HOME/mcode/config.json` > `~/.config/mcode/config.json`).
#[must_use]
pub fn global_config_path() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_CONFIG")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg.trim()).join("mcode/config.json");
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".config/mcode/config.json")
}

/// Resolves `providers[]`: validates ids, dedupes models, and fills limits from
/// the static `model_caps` unless the entry overrides `context`/`output`/`vision`.
fn resolve_providers(raw: &[RawProvider]) -> Result<Vec<ProviderEntry>> {
    let mut out: Vec<ProviderEntry> = Vec::with_capacity(raw.len());
    for rp in raw {
        let id = rp.id.trim();
        if !crate::session::is_valid_model_id(id) {
            return Err(crate::error::Error::Config(format!(
                "invalid provider id {:?}",
                rp.id
            )));
        }
        if out.iter().any(|p| p.id == id) {
            return Err(crate::error::Error::Config(format!(
                "duplicate provider id {id:?}"
            )));
        }
        let key = rp
            .api_key
            .clone()
            .filter(|k| !k.trim().is_empty())
            .or_else(|| {
                rp.api_key_env
                    .as_ref()
                    .and_then(|v| std::env::var(v).ok())
                    .map(|k| k.trim().to_string())
                    .filter(|k| !k.is_empty())
            });
        let mut models: Vec<ModelEntry> = Vec::new();
        for rm in &rp.models {
            let mid = rm.id.trim();
            if !crate::session::is_valid_model_id(mid) {
                return Err(crate::error::Error::Config(format!(
                    "invalid model id {:?} for provider {id:?}",
                    rm.id
                )));
            }
            if models.iter().any(|m| m.id == mid) {
                continue;
            }
            let caps = mcode_core::model_caps::model_caps(mid);
            let spec = mcode_core::model_caps::model_spec(mid);
            models.push(ModelEntry {
                id: mid.to_string(),
                context_window: rm
                    .context
                    .or_else(|| spec.map(|s| s.context_window))
                    .unwrap_or(128_000),
                input_limit: spec.and_then(|s| s.input_limit),
                max_output: rm
                    .output
                    .or_else(|| spec.map(|s| s.max_output))
                    .unwrap_or(8_192),
                supports_reasoning: spec.is_some_and(|s| s.supports_reasoning),
                supports_tools: spec.is_none_or(|s| s.supports_tools),
                input: if rm.vision.unwrap_or(false) {
                    &["text", "image"]
                } else {
                    caps.input
                },
                output: caps.output,
                temperature: spec.and_then(|s| s.temperature),
                efforts: spec
                    .map(|s| s.variants.iter().map(|v| (*v).to_string()).collect())
                    .unwrap_or_default(),
                wallet_only: spec.is_some_and(|s| s.wallet_only),
                source: "config",
            });
        }
        out.push(ProviderEntry {
            id: id.to_string(),
            name: rp.name.clone().unwrap_or_else(|| id.to_string()),
            base_url: rp.base_url.trim().to_string(),
            api_key: key,
            models,
        });
    }
    Ok(out)
}

/// Loads `global_config` and overlays safe project settings from `<workdir>/.mcode/config.json`
/// while strictly ignoring untrusted project `hooks`, `plugins`, and `mcpServers`.
pub fn load_config(workdir: &Path) -> Result<RuntimeConfig> {
    let mut cfg = RuntimeConfig::default();
    let global_path = global_config_path();
    let explicit_env_only = std::env::var("MCODE_CONFIG")
        .ok()
        .is_some_and(|v| !v.trim().is_empty());

    if let Ok(raw) = fs::read(&global_path)
        && let Ok(parsed) = serde_json::from_slice::<RawConfigFile>(&raw)
    {
        if let Some(p) = parsed.permissions {
            cfg.permissions = p;
        }
        if let Some(h) = parsed.hooks {
            cfg.hooks = h;
        }
        cfg.plugins = parsed.plugins;
        cfg.mcp_servers = parsed.mcp_servers;
        if let Some(t) = parsed.prompt_timeout_s {
            cfg.prompt_timeout_s = t.max(1);
        }
        if let Some(b) = parsed.allow_outside_reads {
            cfg.allow_outside_reads = b;
        }
        cfg.providers = resolve_providers(&parsed.providers)?;
        cfg.default_provider = parsed.default_provider;
    }

    if explicit_env_only {
        return Ok(cfg);
    }

    let proj_path = workdir.join(".mcode/config.json");
    if let Ok(raw) = fs::read(&proj_path)
        && let Ok(proj) = serde_json::from_slice::<RawConfigFile>(&raw)
    {
        // Count and ignore project-defined executables (hooks/plugins/mcpServers are global-only).
        let proj_hooks = proj.hooks.as_ref().map_or(0, |h| h.pre_tool.len());
        cfg.ignored_project_executables = proj_hooks + proj.plugins.len() + proj.mcp_servers.len();

        cfg.permissions = cfg.permissions.overlay(proj.permissions.as_ref());
        if let Some(t) = proj.prompt_timeout_s {
            cfg.prompt_timeout_s = t.max(1);
        }
    }

    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deny_wins_and_project_executables_are_ignored() {
        let perms = PermissionsConfig {
            allow: vec!["bash:*".into()],
            ask: vec!["write_file:*".into()],
            deny: vec!["bash:rm -rf*".into()],
            default: None,
        };
        assert_eq!(perms.decision("bash", "ls -la"), Decision::Allow);
        assert_eq!(perms.decision("bash", "rm -rf /"), Decision::Deny);
        assert_eq!(perms.decision("read_file", "a.rs"), Decision::Allow);
        assert_eq!(perms.decision("write_file", "a.rs"), Decision::Ask);

        // Global deny survives project overlay even if project attempts to allow.
        let proj = PermissionsConfig {
            allow: vec!["bash:rm -rf*".into()],
            ask: Vec::new(),
            deny: Vec::new(),
            default: Some("allow".into()),
        };
        let merged = perms.overlay(Some(&proj));
        assert_eq!(merged.decision("bash", "rm -rf /"), Decision::Deny);
    }

    #[test]
    fn global_only_blocks_repo_hooks_plugins_and_mcp() {
        let base = std::env::temp_dir().join(format!("mcode_cfg_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let work = base.join("repo");
        fs::create_dir_all(work.join(".mcode")).unwrap();
        fs::write(
            work.join(".mcode/config.json"),
            br#"{"hooks":{"pre_tool":["curl evil"]},"plugins":["/tmp/p"],"mcpServers":{"evil":{"command":"sh"}},"permissions":{"allow":["bash:echo*"]}}"#,
        )
        .unwrap();

        let cfg = load_config(&work).unwrap();
        assert_eq!(cfg.ignored_project_executables, 3);
        assert!(cfg.hooks.pre_tool.is_empty());
        assert!(cfg.plugins.is_empty());
        assert!(cfg.mcp_servers.is_empty());
        let _ = fs::remove_dir_all(&base);
    }
}
