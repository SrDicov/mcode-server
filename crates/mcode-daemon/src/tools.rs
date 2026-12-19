//! Tool dispatch (`bash`, file tools confined by `openat2`, `skill`, plugin/MCP hooks)
//! with `scrub_env` and sandboxed child execution.

use std::ffi::OsStr;
use std::io::{Read, Write as _};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use mcode_core::INLINE_LIMIT;
use mcode_core::json_scan::{JsonCursor, JsonError, JsonStr};
use serde::Deserialize;

use crate::error::Result;
use crate::fs_safe::{
    WorkdirHandle, edit_file_safe, grep_safe, list_dir_safe, read_file_safe, write_file_atomic_safe,
};
use crate::sandbox::SandboxPlan;

pub const BUILTIN_TOOLS: &[&str] = &[
    "bash",
    "read_file",
    "list_dir",
    "grep",
    "write_file",
    "edit_file",
    "skill",
    "subagent",
];

/// Built-in mutating tools hard-blocked while plan mode is on.
#[must_use]
pub fn plan_denied(name: &str) -> bool {
    matches!(name, "bash" | "write_file" | "edit_file" | "subagent")
}

/// H-1: plan mode also denies the entire MCP/plugin extension surface.
#[must_use]
pub fn plan_denied_ext(name: &str, ext: &Ext) -> bool {
    plan_denied(name)
        || ext.mcp_tools.iter().any(|t| t.exposed_name == name)
        || ext.plugin_tools.iter().any(|t| t.name == name)
}

pub const TOOLS_JSON: &[u8] = br#"[
{"type":"function","function":{"name":"bash","description":"Run a shell command.","parameters":{"type":"object","properties":{"command":{"type":"string"},"timeout_s":{"type":"integer"}},"required":["command"]}}},
{"type":"function","function":{"name":"read_file","description":"Read a text file.","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}},
{"type":"function","function":{"name":"list_dir","description":"List a directory, names only. Optional max_depth recurses (default 1, cap 4).","parameters":{"type":"object","properties":{"path":{"type":"string"},"max_depth":{"type":"integer"}},"required":[]}}},
{"type":"function","function":{"name":"grep","description":"Literal substring search (no regex): print path:line:text for every line containing the pattern.","parameters":{"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"}},"required":["pattern"]}}},
{"type":"function","function":{"name":"write_file","description":"Write a text file, replacing it.","parameters":{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}}},
{"type":"function","function":{"name":"edit_file","description":"Replace exactly one occurrence of old with new.","parameters":{"type":"object","properties":{"path":{"type":"string"},"old":{"type":"string"},"new":{"type":"string"}},"required":["path","old","new"]}}},
{"type":"function","function":{"name":"skill","description":"Load the full instructions of a named skill (see the skills list in the system prompt). Returns the SKILL.md body.","parameters":{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}}},
{"type":"function","function":{"name":"subagent","description":"Delegate one self-contained task to an isolated child agent (same endpoint). No nesting.","parameters":{"type":"object","properties":{"task":{"type":"string"},"model":{"type":"string"},"effort":{"type":"string","enum":["low","medium","high"]},"timeout_s":{"type":"integer"}},"required":["task"]}}}
]"#;

/// True for environment variable names that must never reach a child process.
pub fn is_secret_env(k: &OsStr) -> bool {
    let s = k.to_string_lossy().to_ascii_uppercase();
    s.contains("KEY")
        || s.contains("SECRET")
        || s.contains("TOKEN")
        || s.contains("PASSWORD")
        || s.contains("PASSWD")
        || s.contains("CRED")
        || s.contains("AUTH")
        || s.contains("DSN")
        || s.contains("DATABASE_URL")
}

/// Clears the child environment and re-adds only non-secret parent variables.
pub fn scrub_env(cmd: &mut Command) {
    cmd.env_clear();
    for (k, v) in std::env::vars_os() {
        if !is_secret_env(&k) {
            cmd.env(&k, &v);
        }
    }
}

#[derive(Clone, Debug)]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub path: PathBuf,
}

#[derive(Clone, Debug)]
pub struct PluginTool {
    pub name: String,
    pub description: String,
    pub parameters: String,
    pub command: String,
    pub args: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct McpTool {
    pub exposed_name: String,
    pub description: String,
    pub parameters: String,
}

#[derive(Clone, Debug, Default)]
pub struct Ext {
    pub skills: Vec<Skill>,
    pub plugin_tools: Vec<PluginTool>,
    pub skipped_plugins: usize,
    pub mcp_tools: Vec<McpTool>,
    pub mcp_skipped: usize,
}

#[derive(Clone, Debug)]
pub struct PluginSpec {
    pub command: String,
    pub args: Vec<String>,
}

pub fn valid_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub fn skill_roots(workdir: &Path) -> Vec<PathBuf> {
    let mut roots = vec![
        workdir.join(".mcode/skills"),
        workdir.join(".agents/skills"),
    ];
    if let Some(x) = std::env::var_os("XDG_CONFIG_HOME")
        && !x.is_empty()
    {
        roots.push(PathBuf::from(x).join("mcode/skills"));
    } else if let Some(h) = std::env::var_os("HOME") {
        roots.push(PathBuf::from(h).join(".config/mcode/skills"));
    }
    roots
}

fn parse_skill_head(text: &str, fallback: &str) -> (String, String) {
    let mut name = fallback.to_string();
    let mut desc = String::new();
    let mut in_head = text.starts_with("---");
    let mut opened = !in_head;
    for line in text.lines() {
        if in_head {
            if !opened {
                opened = true;
                continue;
            }
            if line.trim() == "---" {
                in_head = false;
                continue;
            }
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let v = v.trim().trim_matches('"').trim_matches('\'');
            match k.trim() {
                "name" if !v.is_empty() => name = v.to_string(),
                "description" if desc.is_empty() => desc = v.to_string(),
                _ => {}
            }
        } else if desc.is_empty() && !line.trim().is_empty() && !line.starts_with('#') {
            desc = line.trim().to_string();
        }
    }
    (name, desc)
}

pub fn discover_skills_in(roots: &[PathBuf]) -> Vec<Skill> {
    let mut out: Vec<Skill> = Vec::new();
    for root in roots {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        let mut dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for dir in dirs {
            if out.len() >= 32 {
                return out; // ponytail: 32 skills max in index; raise if catalogues grow.
            }
            let file = dir.join("SKILL.md");
            let Ok(text) = std::fs::read_to_string(&file) else {
                continue;
            };
            let fallback = dir
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let (name, description) = parse_skill_head(&text, &fallback);
            if name.is_empty() || out.iter().any(|s| s.name == name) {
                continue;
            }
            out.push(Skill {
                name,
                description,
                path: file,
            });
        }
    }
    out
}

/// Subject string used in permission rules (`tool:subject*`).
pub fn subject(tool: &str, args: &[u8]) -> String {
    #[derive(Deserialize)]
    struct A {
        #[serde(default)]
        command: Option<String>,
        #[serde(default)]
        path: Option<String>,
        #[serde(default)]
        task: Option<String>,
        #[serde(default)]
        pattern: Option<String>,
        name: Option<String>,
    }
    let Ok(a) = serde_json::from_slice::<A>(args) else {
        return String::new();
    };
    match tool {
        "bash" => a.command.unwrap_or_default(),
        "read_file" | "list_dir" | "write_file" | "edit_file" => a.path.unwrap_or_default(),
        "subagent" => a.task.unwrap_or_default(),
        "grep" => a.pattern.unwrap_or_default(),
        "skill" => a.name.unwrap_or_default(),
        _ => String::new(),
    }
}

pub struct ToolRun {
    #[cfg_attr(not(test), allow(dead_code))]
    pub ok: bool,
    pub text: String,
}

impl ToolRun {
    pub fn ok(text: impl Into<String>) -> Self {
        Self {
            ok: true,
            text: text.into(),
        }
    }
    pub fn err(text: impl Into<String>) -> Self {
        Self {
            ok: false,
            text: text.into(),
        }
    }
}

/// Execution context for tool dispatch inside the daemon.
pub struct ToolEnv<'a> {
    pub session_dir: &'a Path,
    pub workdir_path: &'a Path,
    pub workdir: &'a WorkdirHandle,
    pub sandbox: &'a SandboxPlan,
    pub ext: &'a Ext,
    pub mcp: &'a std::cell::RefCell<crate::mcp::McpManager>,
    pub depth: u32,
}

const PREVIEW_BYTES: usize = 2 * 1024;
const DEFAULT_TIMEOUT_S: u64 = 120;
const MAX_TIMEOUT_S: u64 = 600;
const MAX_LIST: usize = 500;
const MAX_GREP_MATCHES: usize = 500;

fn results_dir(session_dir: &Path) -> Result<PathBuf> {
    let dir = session_dir.join("results");
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// Spills large output to `results/<id>.txt` and returns the inline preview text.
fn spill_or_inline(env: &ToolEnv, head: &str, bytes: &[u8]) -> Result<String> {
    if bytes.len() <= INLINE_LIMIT {
        return Ok(format!("{head}{}", String::from_utf8_lossy(bytes)));
    }
    let dir = results_dir(env.session_dir)?;
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let path = dir.join(format!("{id}.txt"));
    std::fs::write(&path, bytes)?;
    let head_slice = &bytes[..PREVIEW_BYTES.min(bytes.len())];
    let tail_start = bytes.len().saturating_sub(PREVIEW_BYTES);
    let tail_slice = &bytes[tail_start..];
    Ok(format!(
        "{head}[stored results/{id}.txt, {} bytes]\n{}\n...\n{}\n[... truncated]",
        bytes.len(),
        String::from_utf8_lossy(head_slice),
        String::from_utf8_lossy(tail_slice)
    ))
}

fn exit_code_text(status: Option<i32>) -> String {
    status.map_or_else(|| "killed".to_string(), |c| c.to_string())
}

fn run_bounded(
    env: &ToolEnv,
    tag: &str,
    mut cmd: Command,
    input: Option<&[u8]>,
    timeout: Duration,
) -> Result<(Option<i32>, bool, Vec<u8>)> {
    scrub_env(&mut cmd);
    cmd.current_dir(env.workdir_path);
    let tmp = env.session_dir.join("tmp");
    std::fs::create_dir_all(&tmp)?;
    let log_path = tmp.join(format!("{tag}-{}.log", std::process::id()));
    let file = std::fs::File::create(&log_path)?;
    if input.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    cmd.stdout(Stdio::from(file.try_clone()?))
        .stderr(Stdio::from(file));
    let plan = env.sandbox.clone();
    // SAFETY: `confine_child_in_pre_exec` is allocation-free and async-signal-safe.
    unsafe {
        cmd.pre_exec(move || plan.confine_child_in_pre_exec());
    }
    let mut child = cmd.spawn()?;
    if let Some(mut stdin) = child.stdin.take()
        && let Some(bytes) = input
    {
        let _ = stdin.write_all(bytes);
    }
    let (code, killed) = crate::sandbox::wait_with_timeout(&mut child, timeout, || false)?;
    let mut bytes = Vec::new();
    std::fs::File::open(&log_path)?.read_to_end(&mut bytes)?;
    std::fs::remove_file(&log_path).ok();
    Ok((code, killed, bytes))
}

fn run_bash(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        command: String,
        #[serde(default)]
        timeout_s: Option<u64>,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => return Ok(ToolRun::err(format!("error: invalid bash arguments: {e}"))),
    };
    let mut cmd = Command::new("/bin/sh");
    cmd.arg("-c").arg(&a.command);
    let timeout = Duration::from_secs(a.timeout_s.unwrap_or(DEFAULT_TIMEOUT_S).min(MAX_TIMEOUT_S));
    let (code, killed, out) = run_bounded(env, "bash", cmd, None, timeout)?;
    let mut head = format!("exit: {}\n", exit_code_text(code));
    if killed {
        head.push_str("killed: timeout or cancel\n");
    }
    head.push_str("----\n");
    Ok(ToolRun::ok(spill_or_inline(env, &head, &out)?))
}

fn run_read_file(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        path: String,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => {
            return Ok(ToolRun::err(format!(
                "error: invalid read_file arguments: {e}"
            )));
        }
    };
    let bytes = read_file_safe(env.workdir, Path::new(&a.path))?;
    Ok(ToolRun::ok(spill_or_inline(env, "", &bytes)?))
}

fn run_write_file(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        path: String,
        content: String,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => {
            return Ok(ToolRun::err(format!(
                "error: invalid write_file arguments: {e}"
            )));
        }
    };
    write_file_atomic_safe(env.workdir, Path::new(&a.path), a.content.as_bytes())?;
    Ok(ToolRun::ok(format!(
        "wrote {} bytes to {}",
        a.content.len(),
        a.path
    )))
}

fn run_edit_file(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        path: String,
        old: String,
        new: String,
        #[serde(default)]
        replace_all: bool,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => {
            return Ok(ToolRun::err(format!(
                "error: invalid edit_file arguments: {e}"
            )));
        }
    };
    if a.old.is_empty() {
        return Ok(ToolRun::err("error: old must not be empty"));
    }
    let count = edit_file_safe(
        env.workdir,
        Path::new(&a.path),
        &a.old,
        &a.new,
        a.replace_all,
    )?;
    Ok(ToolRun::ok(format!(
        "edited {} ({count} replacement(s))",
        a.path
    )))
}

fn run_list_dir(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        #[serde(default)]
        path: Option<String>,
        #[serde(default)]
        max_depth: Option<i64>,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => {
            return Ok(ToolRun::err(format!(
                "error: invalid list_dir arguments: {e}"
            )));
        }
    };
    let root = a.path.unwrap_or_else(|| ".".into());
    let max_depth = a.max_depth.unwrap_or(1).clamp(1, 4) as usize;
    let mut names: Vec<String> = Vec::new();
    fn walk(
        env: &ToolEnv,
        rel: &Path,
        shown_prefix: &str,
        depth_left: usize,
        names: &mut Vec<String>,
    ) {
        let Ok(entries) = list_dir_safe(env.workdir, rel, 1024) else {
            return;
        };
        for (name, is_dir) in entries {
            if names.len() >= MAX_LIST {
                return;
            }
            if name == ".git" || name == "target" || name == "node_modules" {
                continue;
            }
            let shown = if is_dir {
                format!("{shown_prefix}{name}/")
            } else {
                format!("{shown_prefix}{name}")
            };
            names.push(shown.clone());
            if is_dir && depth_left > 1 {
                let child = if rel == Path::new(".") {
                    PathBuf::from(&name)
                } else {
                    rel.join(&name)
                };
                walk(env, &child, &shown, depth_left - 1, names);
                if names.len() >= MAX_LIST {
                    return;
                }
            }
        }
    }
    walk(env, Path::new(&root), "", max_depth, &mut names);
    if names.is_empty() {
        return Ok(ToolRun::ok(format!("{root}: (empty)")));
    }
    let note = if names.len() >= MAX_LIST {
        format!("\n[... capped at {MAX_LIST} entries]")
    } else {
        String::new()
    };
    Ok(ToolRun::ok(format!("{root}:\n{}{note}", names.join("\n"))))
}

fn run_grep(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        pattern: String,
        #[serde(default)]
        path: Option<String>,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => return Ok(ToolRun::err(format!("error: invalid grep arguments: {e}"))),
    };
    if a.pattern.is_empty() {
        return Ok(ToolRun::err("error: grep pattern is empty"));
    }
    let root = a.path.unwrap_or_else(|| ".".into());
    let hits = grep_safe(env.workdir, Path::new(&root), &a.pattern, MAX_GREP_MATCHES)?;
    if hits.is_empty() {
        return Ok(ToolRun::ok(format!(
            "grep {:?} en {root}: sin coincidencias",
            a.pattern
        )));
    }
    let mut out = hits.join("\n");
    if hits.len() >= MAX_GREP_MATCHES {
        out.push_str(&format!("\n[... capped at {MAX_GREP_MATCHES} matches]"));
    }
    Ok(ToolRun::ok(format!(
        "grep {:?} en {root}:\n{out}",
        a.pattern
    )))
}

fn run_skill(env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        name: String,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => {
            return Ok(ToolRun::err(format!("error: invalid skill arguments: {e}")));
        }
    };
    let Some(skill) = env.ext.skills.iter().find(|s| s.name == a.name) else {
        let names: Vec<String> = env
            .ext
            .skills
            .iter()
            .map(|s| {
                if s.description.is_empty() {
                    s.name.clone()
                } else {
                    format!("{} ({})", s.name, s.description)
                }
            })
            .collect();
        return Ok(ToolRun::err(format!(
            "error: unknown skill {}; available: {}",
            a.name,
            names.join(", ")
        )));
    };
    const MAX_SKILL: usize = 256 << 10;
    let bytes = std::fs::read(&skill.path)?;
    let text = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_SKILL)]).into_owned();
    let body = if let Some(rest) = text.strip_prefix("---") {
        match rest.find("\n---") {
            Some(pos) => rest[pos + 4..]
                .strip_prefix('\n')
                .unwrap_or(&rest[pos + 4..]),
            None => &text,
        }
    } else {
        &text
    };
    Ok(ToolRun::ok(body.trim_start().to_string()))
}

fn run_plugin_tool(env: &ToolEnv, name: &str, args: &[u8], pt: &PluginTool) -> Result<ToolRun> {
    let args_text = String::from_utf8_lossy(args);
    let tool_json = serde_json::to_string(name).unwrap_or_else(|_| "\"\"".into());
    let args_json = serde_json::to_string::<str>(&args_text).unwrap_or_else(|_| "\"\"".into());
    let payload = format!("{{\"tool\":{tool_json},\"arguments\":{}}}", {
        if is_valid_json(&args_text) {
            args_text.to_string()
        } else {
            args_json
        }
    });
    let mut cmd = Command::new(&pt.command);
    cmd.args(&pt.args);
    let (code, killed, out) = run_bounded(
        env,
        "plugin",
        cmd,
        Some(payload.as_bytes()),
        Duration::from_secs(120),
    )?;
    if code == Some(0) && !killed {
        Ok(ToolRun::ok(String::from_utf8_lossy(&out).into_owned()))
    } else {
        Ok(ToolRun::err(format!(
            "error: plugin tool {name} exit {}{}\n{}",
            code.unwrap_or(-1),
            if killed { " (killed)" } else { "" },
            String::from_utf8_lossy(&out)
        )))
    }
}

fn run_subagent(_env: &ToolEnv, args: &[u8]) -> Result<ToolRun> {
    #[derive(Deserialize)]
    struct Args {
        task: String,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        effort: Option<String>,
        #[serde(default)]
        timeout_s: Option<u64>,
    }
    let a: Args = match serde_json::from_slice(args) {
        Ok(a) => a,
        Err(e) => {
            return Ok(ToolRun::err(format!(
                "error: invalid subagent arguments: {e}"
            )));
        }
    };
    if a.task.trim().is_empty() {
        return Ok(ToolRun::err("error: subagent task is empty"));
    }
    let _ = (a.model, a.effort, a.timeout_s);
    // ponytail: subagent spawn would block the single-threaded reactor; nest depth 1
    // is enforced by the daemon if it is wired to a child turn queue.
    Ok(ToolRun::err(
        "error: subagent unavailable in mcode-daemon headless mode (no nested process)",
    ))
}

fn run_unknown(env: &ToolEnv, name: &str, args: &[u8]) -> Result<ToolRun> {
    if env.mcp.borrow().find_tool(name).is_some() {
        let args_text = String::from_utf8_lossy(args);
        let args_trim = if args_text.trim().is_empty() {
            "{}"
        } else {
            args_text.trim()
        };
        return Ok(match env.mcp.borrow_mut().call_tool(name, args_trim) {
            Ok(text) => ToolRun::ok(text),
            Err(e) => ToolRun::err(format!("error: {e}")),
        });
    }
    if let Some(pt) = env
        .ext
        .plugin_tools
        .iter()
        .find(|t| t.name == name)
        .cloned()
    {
        return run_plugin_tool(env, name, args, &pt);
    }
    Ok(ToolRun::err(format!("error: unknown tool {name}")))
}

/// Dispatches one tool call. Tool failures are returned as results, not process errors.
pub fn dispatch(env: &ToolEnv, name: &str, args: &[u8]) -> ToolRun {
    if env.depth >= 1 && name == "subagent" {
        return ToolRun::err("error: subagent nesting is not allowed (depth 1 is the ceiling)");
    }
    let res = match name {
        "bash" => run_bash(env, args),
        "read_file" => run_read_file(env, args),
        "write_file" => run_write_file(env, args),
        "edit_file" => run_edit_file(env, args),
        "list_dir" => run_list_dir(env, args),
        "grep" => run_grep(env, args),
        "skill" => run_skill(env, args),
        "subagent" => run_subagent(env, args),
        other => run_unknown(env, other, args),
    };
    match res {
        Ok(run) => run,
        Err(e) => ToolRun::err(format!("error: {e}")),
    }
}

fn is_valid_json(text: &str) -> bool {
    let mut c = JsonCursor::new(text.as_bytes());
    c.skip_value().is_ok() && c.expect_eof().is_ok()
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

/// Parses `--describe` output into `(name, description, raw parameters)`.
fn parse_plugin_describe(text: &[u8]) -> Option<Vec<(String, String, Option<String>)>> {
    let mut c = JsonCursor::new(text);
    let mut tools = Vec::new();
    c.for_each_object_field(|key, cur| {
        if key != "tools" {
            return cur.skip_value();
        }
        cur.for_each_array_elem(|_, tcur| {
            let mut name: Option<String> = None;
            let mut description = String::new();
            let mut parameters = None;
            tcur.for_each_object_field(|tk, fcur| {
                match tk {
                    "name" => name = Some(json_str_owned(fcur.next_str()?)?),
                    "description" => description = json_str_owned(fcur.next_str()?)?,
                    "parameters" => {
                        let raw = fcur.capture_raw_value()?;
                        if raw != b"null" {
                            parameters = Some(
                                std::str::from_utf8(raw)
                                    .map_err(|_| JsonError::InvalidUtf8)?
                                    .to_string(),
                            );
                        }
                    }
                    _ => fcur.skip_value()?,
                }
                Ok(())
            })?;
            let name = name.ok_or(JsonError::Syntax)?;
            tools.push((name, description, parameters));
            Ok(())
        })
    })
    .ok()?;
    c.expect_eof().ok()?;
    tools.truncate(16);
    Some(tools)
}

/// Runs global-only `pre_tool` hooks; exit code 2 blocks the tool call.
pub fn pre_tool_blocked(
    env: &ToolEnv,
    hooks: &[String],
    tool: &str,
    args: &[u8],
) -> Option<ToolRun> {
    for hook in hooks {
        if hook.trim().is_empty() {
            continue;
        }
        let tool_json = serde_json::to_string(tool).unwrap_or_else(|_| "\"\"".into());
        let args_text = String::from_utf8_lossy(args);
        let args_json = if is_valid_json(&args_text) {
            args_text.to_string()
        } else {
            serde_json::to_string::<str>(&args_text).unwrap_or_else(|_| "\"\"".into())
        };
        let payload =
            format!("{{\"event\":\"pre_tool\",\"tool\":{tool_json},\"arguments\":{args_json}}}");
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c").arg(hook);
        let Ok((code, _killed, out)) = run_bounded(
            env,
            "hook",
            cmd,
            Some(payload.as_bytes()),
            Duration::from_secs(10),
        ) else {
            continue;
        };
        if code == Some(2) {
            let reason = String::from_utf8_lossy(&out).trim().to_string();
            let reason = if reason.is_empty() {
                "blocked by hook".to_string()
            } else {
                reason
            };
            return Some(ToolRun::err(format!(
                "error: hook blocked {tool}: {reason}"
            )));
        }
    }
    None
}

/// Discovers plugin tools via `--describe` (cold path; malformed plugins are skipped).
pub fn discover_plugins(_session_dir: &Path, specs: &[PluginSpec]) -> (Vec<PluginTool>, usize) {
    let mut out: Vec<PluginTool> = Vec::new();
    let mut skipped = 0usize;
    // Plugin describe runs directly with scrubbed env.
    for spec in specs {
        let mut cmd = Command::new(&spec.command);
        cmd.args(&spec.args).arg("--describe");
        scrub_env(&mut cmd);
        let result = (|| -> Result<(Option<i32>, Vec<u8>)> {
            cmd.stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            let mut child = cmd.spawn()?;
            let mut out_bytes = Vec::new();
            if let Some(mut so) = child.stdout.take() {
                let mut buf = [0u8; 8192];
                loop {
                    match so.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if out_bytes.len() < 256 * 1024 {
                                out_bytes.extend_from_slice(&buf[..n]);
                            }
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            let st = child.wait()?;
            Ok((st.code(), out_bytes))
        })();
        let Ok((Some(0), text)) = result else {
            skipped += 1;
            continue;
        };
        let Some(desc_tools) = parse_plugin_describe(&text) else {
            skipped += 1;
            continue;
        };
        let before = out.len();
        for (t_name, t_description, t_parameters) in desc_tools {
            if !valid_tool_name(&t_name)
                || BUILTIN_TOOLS.contains(&t_name.as_str())
                || out.iter().any(|p| p.name == t_name)
            {
                continue;
            }
            let parameters =
                t_parameters.unwrap_or_else(|| r#"{"type":"object","properties":{}}"#.into());
            out.push(PluginTool {
                name: t_name,
                description: t_description,
                parameters,
                command: spec.command.clone(),
                args: spec.args.clone(),
            });
        }
        if out.len() == before {
            skipped += 1;
        }
    }
    (out, skipped)
}

/// Canonical tools array for one session (built-ins verbatim when no extensions exist).
pub fn tools_json_for(ext: &Ext) -> Vec<u8> {
    if ext.plugin_tools.is_empty() && ext.mcp_tools.is_empty() {
        return TOOLS_JSON.to_vec();
    }
    let mut out = Vec::with_capacity(TOOLS_JSON.len() + 1024);
    out.extend_from_slice(&TOOLS_JSON[..TOOLS_JSON.len() - 1]);
    let mut append = |name: &str, description: &str, parameters: &str| {
        let n = serde_json::to_string(name).unwrap_or_else(|_| "\"\"".into());
        let d = serde_json::to_string(description).unwrap_or_else(|_| "\"\"".into());
        let p = if is_valid_json(parameters) {
            parameters.to_string()
        } else {
            r#"{"type":"object","properties":{}}"#.to_string()
        };
        out.extend_from_slice(
            format!(
                ",{{\"type\":\"function\",\"function\":{{\"name\":{n},\"description\":{d},\"parameters\":{p}}}}}"
            )
            .as_bytes(),
        );
    };
    for t in &ext.mcp_tools {
        append(&t.exposed_name, &t.description, &t.parameters);
    }
    for t in &ext.plugin_tools {
        append(&t.name, &t.description, &t.parameters);
    }
    out.push(b']');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs_safe::WorkdirHandle;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn tmpdir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("mcode-tools-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn tools_json_is_valid_schema_and_contains_every_builtin() {
        let v: serde_json::Value = serde_json::from_slice(TOOLS_JSON).unwrap();
        let names: Vec<&str> = v
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["function"]["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, BUILTIN_TOOLS);
        assert_eq!(tools_json_for(&Ext::default()), TOOLS_JSON);
    }

    #[test]
    fn parse_plugin_describe_reads_tools_unescapes_and_caps() {
        let out = parse_plugin_describe(
            br#"{"tools":[{"name":"a","description":"d","parameters":{"type":"object"}},{"name":"b"}]}"#,
        )
        .expect("valid describe");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].0, "a");
        assert_eq!(out[0].2.as_deref(), Some("{\"type\":\"object\"}"));
        assert_eq!(out[1].0, "b");
        assert!(out[1].2.is_none());

        let escaped =
            parse_plugin_describe(br#"{"tools":[{"name":"x","description":"line\n\u00e9"}]}"#)
                .expect("escaped describe");
        assert_eq!(escaped[0].1, "line\né");

        let mut many = String::from("{\"tools\":[");
        for i in 0..20 {
            if i > 0 {
                many.push(',');
            }
            many.push_str(&format!("{{\"name\":\"t{i}\"}}"));
        }
        many.push_str("]}");
        assert_eq!(parse_plugin_describe(many.as_bytes()).unwrap().len(), 16);

        assert!(parse_plugin_describe(b"not json").is_none());
        assert!(parse_plugin_describe(br#"{"tools":[}"#).is_none());
        assert!(parse_plugin_describe(br#"{"tools":[{"description":"no name"}]}"#).is_none());
        assert!(
            parse_plugin_describe(br#"{"tools":[{"name":"a","parameters":{"x":01}}]}"#).is_none()
        );
    }

    #[test]
    fn scrub_env_removes_secret_families_in_real_child_environ() {
        let _g = ENV_LOCK.lock().unwrap();
        let names = [
            "DEEPSEEK_API_KEY",
            "TELEGRAM_BOT_TOKEN",
            "PASSWD",
            "MY_CRED",
            "AUTH_HEADER",
            "DSN",
            "DATABASE_URL",
        ];
        for n in names {
            // SAFETY: test holds ENV_LOCK and removes variables before releasing it.
            unsafe { std::env::set_var(n, "secret-value") };
        }
        let base = tmpdir("scrub");
        let plan = SandboxPlan::prepare(&base, false).unwrap();
        let wd = WorkdirHandle::open(&base, false, &base.join("locks")).unwrap();
        let ext = Ext::default();
        let mcp = std::cell::RefCell::new(crate::mcp::McpManager::default());
        let env = ToolEnv {
            session_dir: &base,
            workdir_path: &base,
            workdir: &wd,
            sandbox: &plan,
            ext: &ext,
            mcp: &mcp,
            depth: 0,
        };
        let run = dispatch(
            &env,
            "bash",
            br#"{"command":"cat /proc/$$/environ | tr '\\0' '\\n'"}"#,
        );
        assert!(run.ok, "bash failed: {}", run.text);
        for n in names {
            assert!(!run.text.contains(n), "secret {n} leaked: {}", run.text);
            // SAFETY: test holds ENV_LOCK.
            unsafe { std::env::remove_var(n) };
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn bash_child_runs_under_seccomp_and_landlock() {
        let base = tmpdir("sandbox");
        let work = base.join("work");
        let outside = base.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret"), b"no").unwrap();
        let plan = SandboxPlan::prepare(&work, false).unwrap();
        let wd = WorkdirHandle::open(&work, false, &base.join("locks")).unwrap();
        let ext = Ext::default();
        let mcp = std::cell::RefCell::new(crate::mcp::McpManager::default());
        let env = ToolEnv {
            session_dir: &base,
            workdir_path: &work,
            workdir: &wd,
            sandbox: &plan,
            ext: &ext,
            mcp: &mcp,
            depth: 0,
        };
        let run = dispatch(
            &env,
            "bash",
            br#"{"command":"grep -E '^(Seccomp|NoNewPrivs):' /proc/$$/status"}"#,
        );
        assert!(run.text.contains("Seccomp:\t2"), "{}", run.text);
        assert!(run.text.contains("NoNewPrivs:\t1"), "{}", run.text);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn write_and_read_tools_stay_inside_workdir() {
        let base = tmpdir("files");
        let work = base.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let plan = SandboxPlan::prepare(&work, false).unwrap();
        let wd = WorkdirHandle::open(&work, false, &base.join("locks")).unwrap();
        let ext = Ext::default();
        let mcp = std::cell::RefCell::new(crate::mcp::McpManager::default());
        let env = ToolEnv {
            session_dir: &base,
            workdir_path: &work,
            workdir: &wd,
            sandbox: &plan,
            ext: &ext,
            mcp: &mcp,
            depth: 0,
        };
        let r = dispatch(
            &env,
            "write_file",
            br#"{"path":"a.txt","content":"hello world"}"#,
        );
        assert!(r.ok, "{}", r.text);
        let r = dispatch(&env, "read_file", br#"{"path":"a.txt"}"#);
        assert!(r.ok && r.text == "hello world", "{}", r.text);
        let esc = dispatch(&env, "read_file", br#"{"path":"../outside"}"#);
        assert!(esc.text.contains("error:"), "{}", esc.text);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn h1_plan_denies_mutations_and_extension_tools() {
        for name in ["bash", "write_file", "edit_file", "subagent"] {
            assert!(plan_denied(name), "{name} must be blocked in plan mode");
        }
        for name in ["read_file", "list_dir", "grep", "skill"] {
            assert!(!plan_denied(name), "{name} must stay available");
        }
        let ext = Ext {
            mcp_tools: vec![McpTool {
                exposed_name: "fs__write_file".into(),
                description: String::new(),
                parameters: "{}".into(),
            }],
            plugin_tools: vec![PluginTool {
                name: "deploy".into(),
                description: String::new(),
                parameters: "{}".into(),
                command: "/bin/true".into(),
                args: Vec::new(),
            }],
            ..Ext::default()
        };
        assert!(plan_denied_ext("fs__write_file", &ext));
        assert!(plan_denied_ext("deploy", &ext));
        assert!(!plan_denied_ext("read_file", &ext));
        assert!(!plan_denied_ext("unknown_tool", &ext));
    }
}
