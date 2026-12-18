//! Provider discovery: queries each configured provider's model catalogs at
//! startup so context limits, modalities, reasoning efforts and wallet flags
//! come from the provider itself instead of being hand-written in `config.json`.

use std::time::{Duration, Instant};

use serde_json::Value;

use crate::config::{ModelEntry, ProviderEntry};
use crate::error::Result;
use crate::tls::{
    BaseUrl, LazyTlsConfig, UpstreamTransport, connect_tcp_nonblocking, take_so_error,
};

/// Hard cap on a catalog response body (catalogs are small JSON arrays).
const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;
/// Overall per-request timeout.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

/// Fetches `GET url` over plain/TLS HTTP using the reactor's TLS config.
///
/// Returns `Ok(None)` for any network or HTTP error: discovery is best-effort
/// and must never stop the daemon from starting.
fn http_get(url: &BaseUrl, api_key: Option<&str>, tls_cfg: &mut LazyTlsConfig) -> Option<Vec<u8>> {
    let path = if url.path_prefix.is_empty() {
        "/".to_string()
    } else {
        url.path_prefix.clone()
    };
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nUser-Agent: mcode-discovery\r\nConnection: close\r\n",
        url.host_header()
    );
    if let Some(k) = api_key.filter(|k| !k.is_empty()) {
        req.push_str("Authorization: Bearer ");
        req.push_str(k);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");

    let deadline = Instant::now() + REQUEST_TIMEOUT;
    let (stream, mut connected) = connect_tcp_nonblocking(&url.host, url.port).ok()?;
    stream.set_nonblocking(true).ok()?;
    let mut tr = UpstreamTransport::new(stream, url, tls_cfg, req.into_bytes()).ok()?;

    let mut raw: Vec<u8> = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        if Instant::now() > deadline {
            return None;
        }
        // Flush pending plaintext (handshake + request) whenever we can write.
        if connected {
            let _ = tr.drive_write();
        }
        let events = libc::POLLIN
            | if connected || tr.wants_write() {
                libc::POLLOUT
            } else {
                0
            };
        let mut pfd = libc::pollfd {
            fd: tr.fd(),
            events,
            revents: 0,
        };
        // SAFETY: single valid pollfd for 1 descriptor; timeout in ms.
        let rc = unsafe { libc::poll(&raw mut pfd, 1, 200) };
        if rc < 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return None;
        }
        if !connected && pfd.revents & (libc::POLLOUT | libc::POLLERR | libc::POLLHUP) != 0 {
            take_so_error(tr.fd()).ok()?;
            connected = true;
            continue;
        }
        if pfd.revents & (libc::POLLOUT) != 0 && connected {
            let _ = tr.drive_write();
        }
        if pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
            match tr.drive_read(&mut buf) {
                Ok(Some(0)) => break,
                Ok(Some(n)) => {
                    raw.extend_from_slice(&buf[..n]);
                    if raw.len() > MAX_CATALOG_BYTES {
                        return None;
                    }
                }
                Ok(None) => {}
                Err(_) => break,
            }
        }
    }
    parse_http_body(&raw)
}

/// Splits an HTTP/1.1 response into its status code and body bytes.
fn parse_http_body(raw: &[u8]) -> Option<Vec<u8>> {
    let end = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&raw[..end]).ok()?;
    let mut lines = head.lines();
    let status: u16 = lines.next()?.split_whitespace().nth(1)?.parse().ok()?;
    if !(200..300).contains(&status) {
        return None;
    }
    let body = &raw[end + 4..];
    let content_length = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("content-length")
            .then(|| v.trim().parse::<usize>().ok())
            .flatten()
    });
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return decode_chunked(body);
    }
    match content_length {
        Some(n) if body.len() >= n => Some(body[..n].to_vec()),
        Some(_) => None,
        None => Some(body.to_vec()),
    }
}

/// Decodes a chunked body, returning `None` if it is incomplete.
fn decode_chunked(mut data: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let nl = data.windows(2).position(|w| w == b"\r\n")?;
        let size = usize::from_str_radix(
            std::str::from_utf8(&data[..nl])
                .ok()?
                .split(';')
                .next()?
                .trim(),
            16,
        )
        .ok()?;
        data = &data[nl + 2..];
        if size == 0 {
            return Some(out);
        }
        if data.len() < size {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size + 2..];
    }
}

/// Public catalog base for a provider: strips the OpenAI `/v1` suffix so
/// `GET {base}/api/public/models` resolves against the API root.
fn public_catalog_url(base: &BaseUrl) -> BaseUrl {
    let prefix = base
        .path_prefix
        .strip_suffix("/v1")
        .unwrap_or(&base.path_prefix)
        .to_string();
    BaseUrl {
        https: base.https,
        host: base.host.clone(),
        port: base.port,
        path_prefix: format!("{prefix}/api/public/models"),
    }
}

/// Authenticated `/v1/models` endpoint for a provider base.
fn models_url(base: &BaseUrl) -> BaseUrl {
    let prefix = if base.path_prefix.ends_with("/v1") {
        base.path_prefix.clone()
    } else if base.path_prefix.is_empty() {
        "/v1".to_string()
    } else {
        format!("{}/v1", base.path_prefix)
    };
    BaseUrl {
        https: base.https,
        host: base.host.clone(),
        port: base.port,
        path_prefix: format!("{prefix}/models"),
    }
}

/// Extracts a list of JSON objects from `{data:[...]}`, `{models:[...]}` or a bare array.
fn objects<'a>(v: &'a Value, key: &str) -> Vec<&'a Value> {
    v.get(key)
        .or_else(|| v.get("data"))
        .or_else(|| v.get("models"))
        .and_then(Value::as_array)
        .map(|a| a.iter().collect())
        .unwrap_or_else(|| v.as_array().map(|a| a.iter().collect()).unwrap_or_default())
}

fn str_field<'a>(v: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|k| v.get(*k).and_then(Value::as_str))
}

fn u32_field(v: &Value, keys: &[&str]) -> Option<u32> {
    keys.iter()
        .find_map(|k| v.get(*k).and_then(Value::as_u64))
        .and_then(|n| u32::try_from(n).ok())
}

fn limit_u32(m: &Value, key: &str) -> Option<u32> {
    m.get("limit")
        .and_then(|l| l.get(key))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
}

fn push_modality_token(mimes: &mut Vec<String>, token: &str) {
    match token.trim().to_ascii_lowercase().as_str() {
        "text" => mimes.push("text/plain".into()),
        "vision" | "image" => mimes.push("image/png".into()),
        "audio" => mimes.push("audio/wav".into()),
        "video" => mimes.push("video/mp4".into()),
        "pdf" => mimes.push("application/pdf".into()),
        _ => {}
    }
}

/// Reads modalities of one kind (`input` or `output`) from models.dev v2
/// `modalities.<key>`, with the legacy `capabilities` fallback for `input`.
fn catalog_modalities(meta: Option<&Value>, key: &str) -> Option<&'static [&'static str]> {
    let m = meta?;
    let mut mimes: Vec<String> = Vec::new();
    if let Some(arr) = m
        .get("modalities")
        .and_then(|v| v.get(key))
        .and_then(Value::as_array)
    {
        for x in arr {
            if let Some(s) = x.as_str() {
                mimes.push(s.to_string());
            }
        }
    } else if key == "input"
        && let Some(caps) = m.get("capabilities")
    {
        match caps {
            Value::Array(a) => {
                for x in a {
                    if let Some(tok) = x.as_str() {
                        push_modality_token(&mut mimes, tok);
                    }
                }
            }
            Value::Object(o) => {
                if let Some(arr) = o.get("input").and_then(Value::as_array) {
                    for x in arr {
                        if let Some(tok) = x.as_str() {
                            push_modality_token(&mut mimes, tok);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let refs: Vec<&str> = mimes.iter().map(String::as_str).collect();
    if refs.is_empty() {
        None
    } else {
        Some(mcode_core::model_caps::modalities_from_mimes(&refs))
    }
}

fn catalog_input(meta: Option<&Value>) -> Option<&'static [&'static str]> {
    catalog_modalities(meta, "input")
}

fn catalog_tools(meta: Option<&Value>) -> Option<bool> {
    let tools = meta?.get("capabilities")?.get("tools")?;
    match tools {
        Value::Bool(b) => Some(*b),
        Value::Object(o) => o.get("supported").and_then(Value::as_bool),
        _ => None,
    }
}

fn catalog_temperature(meta: Option<&Value>) -> Option<bool> {
    meta?
        .get("capabilities")?
        .get("temperature")
        .and_then(Value::as_bool)
}

fn catalog_efforts(meta: Option<&Value>) -> Vec<String> {
    let Some(m) = meta else { return Vec::new() };
    let arr = m
        .get("capabilities")
        .and_then(|c| c.get("reasoning"))
        .and_then(|r| r.get("effort"))
        .and_then(Value::as_array)
        .or_else(|| m.get("reasoning_efforts").and_then(Value::as_array));
    arr.map(|a| {
        a.iter()
            .filter_map(|e| e.as_str())
            .map(|e| e.trim().to_ascii_lowercase())
            .filter(|e| !e.is_empty())
            .collect()
    })
    .unwrap_or_default()
}

/// Discovers models for one provider from its catalogs, merging them over the
/// declared entries. `id_models` is the provider's `/v1/models` allow-list.
fn discover_provider(provider: &mut ProviderEntry, id_models: &[&str], public: &[&Value]) {
    let meta_by_code: Vec<(&str, &Value)> = public
        .iter()
        .filter_map(|m| str_field(m, &["code", "id"]).map(|c| (c, *m)))
        .collect();

    for id in id_models {
        let meta = meta_by_code.iter().find(|(c, _)| c == id).map(|(_, m)| *m);
        let spec = mcode_core::model_caps::model_spec(id);
        let caps = mcode_core::model_caps::model_caps(id);
        let existing = provider.models.iter().find(|e| e.id == *id);
        let context = meta
            .and_then(|m| {
                u32_field(m, &["context_window", "context"]).or_else(|| limit_u32(m, "context"))
            })
            .or_else(|| existing.map(|e| e.context_window))
            .or_else(|| spec.map(|s| s.context_window))
            .unwrap_or(128_000);
        let input_limit = meta
            .and_then(|m| limit_u32(m, "input"))
            .or_else(|| existing.and_then(|e| e.input_limit))
            .or_else(|| spec.and_then(|s| s.input_limit));
        let output = meta
            .and_then(|m| {
                u32_field(m, &["max_output", "maxOutput"]).or_else(|| limit_u32(m, "output"))
            })
            .or_else(|| existing.map(|e| e.max_output))
            .or_else(|| spec.map(|s| s.max_output))
            .unwrap_or(8_192);
        // A real catalog entry is authoritative even when it lists no effort
        // control; only absent catalog metadata falls back to declared values.
        let efforts = if meta.is_some() {
            catalog_efforts(meta)
        } else {
            existing
                .map(|e| e.efforts.clone())
                .or_else(|| spec.map(|s| s.variants.iter().map(|v| (*v).to_string()).collect()))
                .unwrap_or_default()
        };
        let supports_reasoning = meta
            .and_then(|m| {
                m.get("capabilities")
                    .and_then(|c| c.get("reasoning"))
                    .and_then(|r| r.get("supported"))
                    .and_then(Value::as_bool)
            })
            .unwrap_or_else(|| {
                existing.map_or_else(
                    || spec.is_some_and(|s| s.supports_reasoning),
                    |e| e.supports_reasoning,
                )
            });
        let supports_tools = catalog_tools(meta)
            .or_else(|| existing.map(|e| e.supports_tools))
            .or_else(|| spec.map(|s| s.supports_tools))
            .unwrap_or(true);
        let temperature = catalog_temperature(meta)
            .or_else(|| existing.and_then(|e| e.temperature))
            .or_else(|| spec.and_then(|s| s.temperature));
        let wallet_only = meta
            .and_then(|m| m.get("wallet_only"))
            .and_then(Value::as_bool)
            .unwrap_or_else(|| existing.is_some_and(|e| e.wallet_only));
        let input = catalog_input(meta)
            .or_else(|| existing.map(|e| e.input))
            .unwrap_or(caps.input);
        let output_modalities = catalog_modalities(meta, "output")
            .or_else(|| existing.map(|e| e.output))
            .unwrap_or(caps.output);
        provider.merge_discovered(ModelEntry {
            id: (*id).to_string(),
            context_window: context,
            input_limit,
            max_output: output,
            supports_reasoning,
            supports_tools,
            input,
            output: output_modalities,
            temperature,
            efforts,
            wallet_only,
            source: if meta.is_some() {
                "discovered"
            } else {
                existing.map_or("config", |e| e.source)
            },
        });
    }
}

/// Refreshes every provider's model metadata from its live catalogs.
/// Best effort: providers that cannot be reached keep their declared entries.
pub fn refresh(providers: &mut [ProviderEntry], tls_cfg: &mut LazyTlsConfig) -> Result<()> {
    for p in providers.iter_mut() {
        let Ok(base) = BaseUrl::parse(&p.base_url) else {
            continue;
        };
        let key = p.api_key.clone();
        let key = key.as_deref();
        let mut id_models: Vec<String> = Vec::new();
        if let Some(body) = http_get(&models_url(&base), key, tls_cfg)
            && let Ok(v) = serde_json::from_slice::<Value>(&body)
        {
            for m in objects(&v, "data") {
                if let Some(id) = m
                    .get("id")
                    .and_then(Value::as_str)
                    .or_else(|| str_field(m, &["model"]))
                {
                    id_models.push(id.to_string());
                }
            }
        }
        let public_body = http_get(&public_catalog_url(&base), key, tls_cfg);
        let public_json = public_body
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .unwrap_or(Value::Null);
        let public: Vec<&Value> = if public_json.is_null() {
            Vec::new()
        } else {
            objects(&public_json, "data")
        };
        // Only chat-kind entries carry limits/capabilities we can map.
        let public_chat: Vec<&Value> = public
            .into_iter()
            .filter(|m| {
                let kind = |key| m.get(key).and_then(Value::as_str);
                matches!(kind("kind").or_else(|| kind("type")), None | Some("chat"))
                    && kind("kind").or_else(|| kind("type")) != Some("embedding")
            })
            .collect();
        let ids: Vec<String> = if id_models.is_empty() {
            p.model_ids().into_iter().map(str::to_string).collect()
        } else {
            id_models
        };
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        discover_provider(p, &id_refs, &public_chat);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider(models: &[&str]) -> ProviderEntry {
        ProviderEntry {
            id: "p".into(),
            name: "P".into(),
            base_url: "https://api.example/v1".into(),
            api_key: None,
            models: models
                .iter()
                .map(|m| ModelEntry {
                    id: (*m).to_string(),
                    context_window: 128_000,
                    input_limit: None,
                    max_output: 8_192,
                    supports_reasoning: false,
                    supports_tools: true,
                    input: &["text"],
                    output: &["text"],
                    temperature: None,
                    efforts: Vec::new(),
                    wallet_only: false,
                    source: "config",
                })
                .collect(),
        }
    }

    #[test]
    fn discovery_merges_real_catalog_limits_modalities_and_efforts() {
        let public: Vec<Value> = serde_json::from_str::<Value>(
            r#"[
              {"id":"m1","type":"chat","limit":{"context":1000000,"input":900000,"output":65536},
               "modalities":{"input":["text","image/jpeg"],"output":["text"]},
               "capabilities":{"tools":{"supported":true},"reasoning":{"supported":true,"effort":["none","low","high","max"]},"temperature":true}},
              {"id":"m2","type":"chat","limit":{"context":1048576,"output":524288},
               "modalities":{"input":["text"],"output":["text"]},
               "capabilities":{"tools":{"supported":false},"reasoning":{"supported":true,"effort":["minimal","low","medium","high","xhigh","max"]},"temperature":false}},
              {"id":"m3","type":"chat","limit":{"context":200000,"input":160000,"output":32000},
               "modalities":{"input":["text","image/png"],"output":["text"]},
               "capabilities":{"tools":{"supported":true},"reasoning":{"supported":true}}}
            ]"#,
        )
        .unwrap()
        .as_array()
        .unwrap()
        .to_vec();
        let refs: Vec<&Value> = public.iter().collect();
        let mut p = provider(&["m1", "m2", "m3"]);
        discover_provider(&mut p, &["m1", "m2", "m3"], &refs);

        let m1 = p.models.iter().find(|m| m.id == "m1").unwrap();
        assert_eq!(m1.context_window, 1_000_000);
        assert_eq!(m1.input_limit, Some(900_000));
        assert_eq!(m1.max_output, 65_536);
        assert_eq!(m1.input, &["text", "image"]);
        assert_eq!(m1.output, &["text"]);
        assert_eq!(m1.temperature, Some(true));
        assert!(m1.supports_tools);
        assert_eq!(m1.efforts, ["none", "low", "high", "max"]);
        assert!(m1.supports_reasoning);
        assert!(!m1.wallet_only);
        assert_eq!(m1.source, "discovered");

        let m2 = p.models.iter().find(|m| m.id == "m2").unwrap();
        assert_eq!(m2.context_window, 1_048_576);
        assert_eq!(m2.input_limit, None);
        assert_eq!(m2.max_output, 524_288);
        assert_eq!(
            m2.efforts,
            ["minimal", "low", "medium", "high", "xhigh", "max"]
        );
        assert_eq!(m2.input, &["text"]);
        assert!(!m2.supports_tools);
        assert_eq!(m2.temperature, Some(false));

        // Reasoning without an effort control has no variant list, not another model's.
        let m3 = p.models.iter().find(|m| m.id == "m3").unwrap();
        assert_eq!(m3.input_limit, Some(160_000));
        assert_eq!(m3.efforts, Vec::<String>::new());
        assert!(m3.supports_reasoning);
        assert!(m3.supports_tools);
        assert_eq!(m3.temperature, None);
        assert_eq!(m3.input, &["text", "image"]);
    }

    #[test]
    fn catalog_overrides_static_spec_for_known_model() {
        let public: Vec<Value> = serde_json::from_str::<Value>(
            r#"[{"id":"deepseek-v4-pro","type":"chat","limit":{"context":1000000,"input":900000,"output":384000},
               "modalities":{"input":["text","image/png"],"output":["text"]},
               "capabilities":{"tools":{"supported":true},"reasoning":{"supported":true,"effort":["low","high","max"]},"temperature":true}}]"#,
        )
        .unwrap()
        .as_array()
        .unwrap()
        .to_vec();
        let refs: Vec<&Value> = public.iter().collect();
        let mut p = provider(&["deepseek-v4-pro"]);
        discover_provider(&mut p, &["deepseek-v4-pro"], &refs);
        let m = p.models.iter().find(|m| m.id == "deepseek-v4-pro").unwrap();
        assert_eq!(m.context_window, 1_000_000);
        assert_eq!(m.input_limit, Some(900_000));
        assert_eq!(m.max_output, 384_000);
        assert_eq!(m.input, &["text", "image"]);
        assert_eq!(m.efforts, ["low", "high", "max"]);
        assert_eq!(m.source, "discovered");
    }

    #[test]
    fn public_catalog_url_strips_v1_and_models_url_keeps_it() {
        let base = BaseUrl::parse("https://api.openkodo.ai/v1").unwrap();
        assert_eq!(public_catalog_url(&base).path_prefix, "/api/public/models");
        assert_eq!(models_url(&base).path_prefix, "/v1/models");
        let bare = BaseUrl::parse("https://api.deepseek.com").unwrap();
        assert_eq!(models_url(&bare).path_prefix, "/v1/models");
    }
}
