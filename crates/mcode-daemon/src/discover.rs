//! Provider discovery: queries each configured provider's model catalogs at
//! startup so context limits, modalities, reasoning efforts and wallet flags
//! come from the provider itself instead of being hand-written in `config.json`.

use std::time::{Duration, Instant};

use mcode_core::json_scan::{JsonCursor, JsonError, JsonStr};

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

/// Parsed catalog model entry (lenient: unknown/mistyped fields are ignored).
#[derive(Default, Clone, Debug)]
struct CatalogModel {
    id: Option<String>,
    code: Option<String>,
    model: Option<String>,
    kind: Option<String>,
    type_kind: Option<String>,
    context_window: Option<u32>,
    context_window_overflow: bool,
    context: Option<u32>,
    max_output: Option<u32>,
    max_output_camel: Option<u32>,
    max_output_overflow: bool,
    limit_context: Option<u32>,
    limit_input: Option<u32>,
    limit_output: Option<u32>,
    modalities_input: Option<Vec<String>>,
    modalities_output: Option<Vec<String>>,
    reasoning_efforts: Option<Vec<String>>,
    wallet_only: Option<bool>,
    capabilities: Capabilities,
}

#[derive(Default, Clone, Debug)]
struct Capabilities {
    legacy_tokens: Option<Vec<String>>,
    input_tokens: Option<Vec<String>>,
    tools_bool: Option<bool>,
    tools_supported: Option<bool>,
    reasoning_supported: Option<bool>,
    reasoning_effort: Option<Vec<String>>,
    temperature: Option<bool>,
}

fn json_str_owned(s: JsonStr<'_>) -> core::result::Result<String, JsonError> {
    if let Some(v) = s.as_unescaped_str() {
        return Ok(v.to_string());
    }
    let mut buf = vec![0u8; s.raw.len() + 16];
    match s.unescape_into(&mut buf) {
        Ok(v) => Ok(v.to_string()),
        Err(JsonError::BufferFull) => {
            let mut big = vec![0u8; s.raw.len() * 2 + 64];
            Ok(s.unescape_into(&mut big)?.to_string())
        }
        Err(e) => Err(e),
    }
}

fn opt_json_str(cur: &mut JsonCursor<'_>) -> core::result::Result<Option<String>, JsonError> {
    match cur.peek() {
        Some(b'"') => Ok(Some(json_str_owned(cur.next_str()?)?)),
        Some(b'n') if cur.try_null() => Ok(None),
        Some(_) => {
            cur.skip_value()?;
            Ok(None)
        }
        None => Err(JsonError::UnexpectedEof),
    }
}

fn opt_bool(cur: &mut JsonCursor<'_>) -> core::result::Result<Option<bool>, JsonError> {
    match cur.peek() {
        Some(b't' | b'f') => Ok(Some(cur.next_bool()?)),
        Some(b'n') if cur.try_null() => Ok(None),
        Some(_) => {
            cur.skip_value()?;
            Ok(None)
        }
        None => Err(JsonError::UnexpectedEof),
    }
}

fn opt_u32(cur: &mut JsonCursor<'_>) -> core::result::Result<(Option<u32>, bool), JsonError> {
    let raw = cur.capture_raw_value()?;
    let Ok(s) = std::str::from_utf8(raw) else {
        return Ok((None, false));
    };
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Ok((None, false));
    }
    match s.parse::<u64>() {
        Ok(n) => match u32::try_from(n) {
            Ok(v) => Ok((Some(v), false)),
            Err(_) => Ok((None, true)),
        },
        Err(_) => Ok((None, false)),
    }
}

/// `u32_field` precedence: first present numeric key wins even when it overflows
/// `u32` (yielding `None` without trying later keys); absent/non-numeric keys
/// fall through to the next key.
fn pickup_u32(primary: Option<u32>, overflow: bool, fallback: Option<u32>) -> Option<u32> {
    if overflow { None } else { primary.or(fallback) }
}

fn opt_str_array(cur: &mut JsonCursor<'_>) -> core::result::Result<Option<Vec<String>>, JsonError> {
    if cur.peek() != Some(b'[') {
        cur.skip_value()?;
        return Ok(None);
    }
    let mut out = Vec::new();
    cur.for_each_array_elem(|_, ecur| {
        if ecur.peek() == Some(b'"') {
            out.push(json_str_owned(ecur.next_str()?)?);
        } else {
            ecur.skip_value()?;
        }
        Ok(())
    })?;
    Ok(Some(out))
}

type LimitTriple = (Option<u32>, Option<u32>, Option<u32>);

fn parse_limit(cur: &mut JsonCursor<'_>) -> core::result::Result<LimitTriple, JsonError> {
    let (mut ctx, mut input, mut output) = (None, None, None);
    if cur.peek() != Some(b'{') {
        cur.skip_value()?;
        return Ok((ctx, input, output));
    }
    cur.for_each_object_field(|k, c| {
        match k {
            "context" => ctx = opt_u32(c)?.0,
            "input" => input = opt_u32(c)?.0,
            "output" => output = opt_u32(c)?.0,
            _ => c.skip_value()?,
        }
        Ok(())
    })?;
    Ok((ctx, input, output))
}

fn parse_capabilities(cur: &mut JsonCursor<'_>) -> core::result::Result<Capabilities, JsonError> {
    let mut caps = Capabilities::default();
    match cur.peek() {
        Some(b'[') => {
            caps.legacy_tokens = opt_str_array(cur)?;
        }
        Some(b'{') => {
            cur.for_each_object_field(|k, c| {
                match k {
                    "input" => caps.input_tokens = opt_str_array(c)?,
                    "tools" => match c.peek() {
                        Some(b't' | b'f') => caps.tools_bool = opt_bool(c)?,
                        Some(b'{') => {
                            let mut supported = None;
                            c.for_each_object_field(|tk, tc| {
                                if tk == "supported" {
                                    supported = opt_bool(tc)?;
                                } else {
                                    tc.skip_value()?;
                                }
                                Ok(())
                            })?;
                            caps.tools_supported = supported;
                        }
                        _ => c.skip_value()?,
                    },
                    "reasoning" => {
                        if c.peek() == Some(b'{') {
                            c.for_each_object_field(|rk, rc| {
                                match rk {
                                    "supported" => caps.reasoning_supported = opt_bool(rc)?,
                                    "effort" => caps.reasoning_effort = opt_str_array(rc)?,
                                    _ => rc.skip_value()?,
                                }
                                Ok(())
                            })?;
                        } else {
                            c.skip_value()?;
                        }
                    }
                    "temperature" => caps.temperature = opt_bool(c)?,
                    _ => c.skip_value()?,
                }
                Ok(())
            })?;
        }
        _ => cur.skip_value()?,
    }
    Ok(caps)
}

fn parse_model_object(cur: &mut JsonCursor<'_>) -> core::result::Result<CatalogModel, JsonError> {
    let mut m = CatalogModel::default();
    cur.for_each_object_field(|k, c| {
        match k {
            "id" => m.id = opt_json_str(c)?,
            "code" => m.code = opt_json_str(c)?,
            "model" => m.model = opt_json_str(c)?,
            "kind" => m.kind = opt_json_str(c)?,
            "type" => m.type_kind = opt_json_str(c)?,
            "context_window" => {
                let (v, overflow) = opt_u32(c)?;
                m.context_window = v;
                m.context_window_overflow = overflow;
            }
            "context" => m.context = opt_u32(c)?.0,
            "max_output" => {
                let (v, overflow) = opt_u32(c)?;
                m.max_output = v;
                m.max_output_overflow = overflow;
            }
            "maxOutput" => m.max_output_camel = opt_u32(c)?.0,
            "reasoning_efforts" => m.reasoning_efforts = opt_str_array(c)?,
            "wallet_only" => m.wallet_only = opt_bool(c)?,
            "limit" => {
                let (ctx, input, output) = parse_limit(c)?;
                m.limit_context = ctx;
                m.limit_input = input;
                m.limit_output = output;
            }
            "modalities" => {
                if c.peek() == Some(b'{') {
                    c.for_each_object_field(|mk, mc| {
                        match mk {
                            "input" => m.modalities_input = opt_str_array(mc)?,
                            "output" => m.modalities_output = opt_str_array(mc)?,
                            _ => mc.skip_value()?,
                        }
                        Ok(())
                    })?;
                } else {
                    c.skip_value()?;
                }
            }
            "capabilities" => m.capabilities = parse_capabilities(c)?,
            _ => c.skip_value()?,
        }
        Ok(())
    })?;
    Ok(m)
}

fn parse_model_array(
    cur: &mut JsonCursor<'_>,
) -> core::result::Result<Vec<CatalogModel>, JsonError> {
    let mut out = Vec::new();
    cur.for_each_array_elem(|_, ecur| {
        if ecur.peek() == Some(b'{') {
            out.push(parse_model_object(ecur)?);
        } else {
            ecur.skip_value()?;
        }
        Ok(())
    })?;
    Ok(out)
}

/// Parses `{data:[...]}`, `{models:[...]}`, `{[key]:[...]}` or a bare array.
fn parse_models(body: &[u8], key: &str) -> Option<Vec<CatalogModel>> {
    let mut c = JsonCursor::new(body);
    let mut models = None;
    match c.peek()? {
        b'[' => models = Some(parse_model_array(&mut c).ok()?),
        b'{' => {
            let mut by_key: Option<Option<Vec<CatalogModel>>> = None;
            let mut data: Option<Option<Vec<CatalogModel>>> = None;
            let mut named: Option<Option<Vec<CatalogModel>>> = None;
            c.for_each_object_field(|k, cur| {
                if k != key && k != "data" && k != "models" {
                    return cur.skip_value();
                }
                let parsed = if cur.peek() == Some(b'[') {
                    Some(parse_model_array(cur)?)
                } else {
                    cur.skip_value()?;
                    None
                };
                if k == key {
                    by_key = Some(parsed);
                } else if k == "data" {
                    data = Some(parsed);
                } else {
                    named = Some(parsed);
                }
                Ok(())
            })
            .ok()?;
            models = by_key.or(data).or(named).flatten();
        }
        _ => c.skip_value().ok()?,
    }
    c.expect_eof().ok()?;
    Some(models.unwrap_or_default())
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
fn catalog_modalities(meta: Option<&CatalogModel>, key: &str) -> Option<&'static [&'static str]> {
    let m = meta?;
    let mut mimes: Vec<String> = Vec::new();
    let raw = if key == "input" {
        m.modalities_input.as_ref()
    } else {
        m.modalities_output.as_ref()
    };
    if let Some(arr) = raw {
        mimes.extend(arr.iter().cloned());
    } else if key == "input"
        && let Some(tokens) = m
            .capabilities
            .legacy_tokens
            .as_ref()
            .or(m.capabilities.input_tokens.as_ref())
    {
        for tok in tokens {
            push_modality_token(&mut mimes, tok);
        }
    }
    let refs: Vec<&str> = mimes.iter().map(String::as_str).collect();
    if refs.is_empty() {
        None
    } else {
        Some(mcode_core::model_caps::modalities_from_mimes(&refs))
    }
}

fn catalog_input(meta: Option<&CatalogModel>) -> Option<&'static [&'static str]> {
    catalog_modalities(meta, "input")
}

fn catalog_tools(meta: Option<&CatalogModel>) -> Option<bool> {
    let caps = &meta?.capabilities;
    caps.tools_bool.or(caps.tools_supported)
}

fn catalog_temperature(meta: Option<&CatalogModel>) -> Option<bool> {
    meta?.capabilities.temperature
}

fn catalog_efforts(meta: Option<&CatalogModel>) -> Vec<String> {
    let Some(m) = meta else { return Vec::new() };
    m.capabilities
        .reasoning_effort
        .as_ref()
        .or(m.reasoning_efforts.as_ref())
        .map(|a| {
            a.iter()
                .map(|e| e.trim().to_ascii_lowercase())
                .filter(|e| !e.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Discovers models for one provider from its catalogs, merging them over the
/// declared entries. `id_models` is the provider's `/v1/models` allow-list.
fn discover_provider(provider: &mut ProviderEntry, id_models: &[&str], public: &[&CatalogModel]) {
    let meta_by_code: Vec<(&str, &CatalogModel)> = public
        .iter()
        .filter_map(|m| m.code.as_deref().or(m.id.as_deref()).map(|c| (c, *m)))
        .collect();

    for id in id_models {
        let meta = meta_by_code.iter().find(|(c, _)| c == id).map(|(_, m)| *m);
        let spec = mcode_core::model_caps::model_spec(id);
        let caps = mcode_core::model_caps::model_caps(id);
        let existing = provider.models.iter().find(|e| e.id == *id);
        let context = meta
            .and_then(|m| pickup_u32(m.context_window, m.context_window_overflow, m.context))
            .or_else(|| meta.and_then(|m| m.limit_context))
            .or_else(|| existing.map(|e| e.context_window))
            .or_else(|| spec.map(|s| s.context_window))
            .unwrap_or(128_000);
        let input_limit = meta
            .and_then(|m| m.limit_input)
            .or_else(|| existing.and_then(|e| e.input_limit))
            .or_else(|| spec.and_then(|s| s.input_limit));
        let output = meta
            .and_then(|m| pickup_u32(m.max_output, m.max_output_overflow, m.max_output_camel))
            .or_else(|| meta.and_then(|m| m.limit_output))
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
            .and_then(|m| m.capabilities.reasoning_supported)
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
            .and_then(|m| m.wallet_only)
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
            && let Some(models) = parse_models(&body, "data")
        {
            for m in models {
                if let Some(id) = m.id.as_deref().or(m.model.as_deref()) {
                    id_models.push(id.to_string());
                }
            }
        }
        let public = http_get(&public_catalog_url(&base), key, tls_cfg)
            .and_then(|b| parse_models(&b, "data"))
            .unwrap_or_default();
        // Only chat-kind entries carry limits/capabilities we can map.
        let public_chat: Vec<&CatalogModel> = public
            .iter()
            .filter(|m| {
                let kind = m.kind.as_deref().or(m.type_kind.as_deref());
                matches!(kind, None | Some("chat")) && kind != Some("embedding")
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
        let public = parse_models(
            br#"[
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
            "data",
        )
        .unwrap();
        let refs: Vec<&CatalogModel> = public.iter().collect();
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
        let public = parse_models(
            br#"[{"id":"deepseek-v4-pro","type":"chat","limit":{"context":1000000,"input":900000,"output":384000},
               "modalities":{"input":["text","image/png"],"output":["text"]},
               "capabilities":{"tools":{"supported":true},"reasoning":{"supported":true,"effort":["low","high","max"]},"temperature":true}}]"#,
            "data",
        )
        .unwrap();
        let refs: Vec<&CatalogModel> = public.iter().collect();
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
    fn parse_models_accepts_wrappers_and_ignores_mistyped_fields() {
        let data = parse_models(
            br#"{"data":[{"id":"a","context_window":"bad","limit":{"context":123},"modalities":{"input":["text",7]}}]}"#,
            "data",
        )
        .unwrap();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].id.as_deref(), Some("a"));
        assert_eq!(data[0].context_window, None);
        assert_eq!(data[0].limit_context, Some(123));
        assert_eq!(
            data[0].modalities_input.as_deref(),
            Some(&["text".to_string()][..])
        );

        assert_eq!(
            parse_models(br#"{"models":[{"id":"b"}]}"#, "data").unwrap()[0]
                .id
                .as_deref(),
            Some("b")
        );
        assert_eq!(
            parse_models(br#"{"custom":[{"id":"c"}]}"#, "custom").unwrap()[0]
                .id
                .as_deref(),
            Some("c")
        );
        assert_eq!(
            parse_models(br#"[{"id":"d"}]"#, "data").unwrap()[0]
                .id
                .as_deref(),
            Some("d")
        );
        assert!(
            parse_models(br#"{"id":"no-array"}"#, "data")
                .unwrap()
                .is_empty()
        );
        assert!(parse_models(b"{broken", "data").is_none());
        assert!(parse_models(br#"{"data":[{"id":"\q"}]}"#, "data").is_none());

        let overflow = parse_models(
            br#"{"data":[{"id":"e","context_window":5000000000,"context":777,"max_output":5000000000,"maxOutput":100}]}"#,
            "data",
        )
        .unwrap();
        assert_eq!(overflow[0].context_window, None);
        assert!(overflow[0].context_window_overflow);
        assert_eq!(overflow[0].context, Some(777));
        assert_eq!(
            pickup_u32(
                overflow[0].context_window,
                overflow[0].context_window_overflow,
                overflow[0].context
            ),
            None
        );
        assert_eq!(overflow[0].max_output, None);
        assert!(overflow[0].max_output_overflow);
        assert_eq!(overflow[0].max_output_camel, Some(100));
        assert_eq!(
            pickup_u32(
                overflow[0].max_output,
                overflow[0].max_output_overflow,
                overflow[0].max_output_camel
            ),
            None
        );

        // First key with a numeric value wins even when the second key overflows,
        // and duplicate keys use the last occurrence (serde_json Map semantics).
        let first_wins = parse_models(
            br#"{"data":[{"id":"f","max_output":100,"maxOutput":5000000000}]}"#,
            "data",
        )
        .unwrap();
        assert_eq!(
            pickup_u32(
                first_wins[0].max_output,
                first_wins[0].max_output_overflow,
                first_wins[0].max_output_camel
            ),
            Some(100)
        );
        let dup = parse_models(
            br#"{"data":[{"id":"g","max_output":5000000000,"max_output":100}]}"#,
            "data",
        )
        .unwrap();
        assert_eq!(dup[0].max_output, Some(100));
        assert!(!dup[0].max_output_overflow);
        let second_err = parse_models(
            br#"{"data":[{"id":"h","max_output":"bad","maxOutput":50}]}"#,
            "data",
        )
        .unwrap();
        assert_eq!(
            pickup_u32(
                second_err[0].max_output,
                second_err[0].max_output_overflow,
                second_err[0].max_output_camel
            ),
            Some(50)
        );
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
