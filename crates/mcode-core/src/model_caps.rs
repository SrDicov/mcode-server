//! Static per-model metadata and modality capabilities shared by daemon and HTTP adapters.
//!
//! Unknown model ids fail closed to text-only so an attachment is never sent to
//! an upstream that cannot consume it.

/// Input/output modalities for one model id.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ModelCaps {
    pub input: &'static [&'static str],
    pub output: &'static [&'static str],
}

/// Full static metadata for a model advertised to OpenCode clients.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ModelSpec {
    pub id: &'static str,
    pub name: &'static str,
    pub context_window: u32,
    pub max_output: u32,
    pub input_limit: Option<u32>,
    pub supports_reasoning: bool,
    pub supports_tools: bool,
    pub input: &'static [&'static str],
    pub output: &'static [&'static str],
    pub variants: &'static [&'static str],
    pub temperature: Option<bool>,
    pub free: bool,
}

const TEXT: &[&str] = &["text"];
const TEXT_IMAGE: &[&str] = &["text", "image"];
const TEXT_IMAGE_PDF: &[&str] = &["text", "image", "pdf"];
const TEXT_IMAGE_VIDEO_PDF: &[&str] = &["text", "image", "video", "pdf"];
const TEXT_IMAGE_AUDIO_VIDEO: &[&str] = &["text", "image", "audio", "video"];
const REASONING_VARIANTS: &[&str] = &["low", "medium", "high"];

#[allow(clippy::too_many_arguments)]
const fn spec(
    id: &'static str,
    name: &'static str,
    context_window: u32,
    max_output: u32,
    input_limit: Option<u32>,
    supports_reasoning: bool,
    input: &'static [&'static str],
    temperature: Option<bool>,
    free: bool,
) -> ModelSpec {
    ModelSpec {
        id,
        name,
        context_window,
        max_output,
        input_limit,
        supports_reasoning,
        supports_tools: true,
        input,
        output: TEXT,
        variants: if supports_reasoning {
            REASONING_VARIANTS
        } else {
            &[]
        },
        temperature,
        free,
    }
}

static MODELS: &[ModelSpec] = &[
    spec(
        "deepseek-flash",
        "DeepSeek-V4.1-Flash",
        1_048_576,
        393_216,
        None,
        true,
        TEXT_IMAGE,
        Some(true),
        false,
    ),
    spec(
        "deepseek-v4-pro",
        "DeepSeek-V4-Pro",
        1_048_576,
        393_216,
        None,
        true,
        TEXT,
        Some(true),
        false,
    ),
    spec(
        "deepseek-chat",
        "DeepSeek Chat",
        128_000,
        8_192,
        None,
        false,
        TEXT,
        Some(true),
        false,
    ),
    spec(
        "deepseek-reasoner",
        "DeepSeek Reasoner",
        128_000,
        65_536,
        None,
        true,
        TEXT,
        Some(false),
        false,
    ),
    spec(
        "flint-v1.1-free",
        "Flint 1.1 Free",
        262_144,
        262_144,
        None,
        true,
        TEXT,
        Some(true),
        true,
    ),
    spec(
        "big-pickle",
        "Big Pickle",
        200_000,
        32_000,
        Some(160_000),
        true,
        TEXT,
        Some(true),
        true,
    ),
    spec(
        "mimo-v2.6-flash-free",
        "MiMo-V2.6-Flash Free",
        200_000,
        32_000,
        None,
        true,
        TEXT_IMAGE_AUDIO_VIDEO,
        Some(true),
        true,
    ),
    spec(
        "deepseek-v4.1-flash-free",
        "DeepSeek V4.1 Flash 1214 Free",
        200_000,
        32_000,
        None,
        true,
        TEXT_IMAGE,
        Some(true),
        true,
    ),
    spec(
        "hy4-flash-free",
        "Hy4 flash Free",
        1_048_576,
        65_536,
        Some(983_040),
        true,
        TEXT_IMAGE,
        Some(true),
        true,
    ),
    spec(
        "iceman-free",
        "Iceman Free",
        262_144,
        131_072,
        None,
        true,
        TEXT,
        None,
        true,
    ),
    spec(
        "muse-ember-1.1-free",
        "Muse Ember 1.1 Free",
        1_048_576,
        270_000,
        None,
        true,
        TEXT_IMAGE_VIDEO_PDF,
        Some(true),
        true,
    ),
    spec(
        "nemotron-3.5-lightning-free",
        "Nemotron 3.5 Lightning Free",
        262_144,
        262_144,
        None,
        true,
        TEXT,
        Some(true),
        true,
    ),
    spec(
        "nemotron-3.5-super-vl-free",
        "Nemotron 3.5 Super VL Free",
        1_048_576,
        131_072,
        Some(1_048_576),
        true,
        TEXT_IMAGE,
        Some(true),
        true,
    ),
    spec(
        "subq-savant-1.4-free",
        "SubQ Savant 1.4 Free",
        4_194_304,
        4_194_304,
        None,
        true,
        TEXT_IMAGE_PDF,
        Some(false),
        true,
    ),
];

/// Returns full metadata for a known model id.
#[must_use]
pub fn model_spec(id: &str) -> Option<&'static ModelSpec> {
    MODELS.iter().find(|m| m.id == id)
}

/// Returns declared capabilities for `id`; unknown ids are text-only.
#[must_use]
pub fn model_caps(id: &str) -> ModelCaps {
    if let Some(spec) = model_spec(id) {
        return ModelCaps {
            input: spec.input,
            output: spec.output,
        };
    }
    ModelCaps {
        input: TEXT,
        output: TEXT,
    }
}

/// Maps a MIME type to the modality name used in `input` capability lists.
#[must_use]
pub fn mime_modality(mime: &str) -> Option<&'static str> {
    let base = mime.split(';').next().unwrap_or("").trim();
    if base.starts_with("image/") {
        Some("image")
    } else if base.starts_with("audio/") {
        Some("audio")
    } else if base.starts_with("video/") {
        Some("video")
    } else if base.eq_ignore_ascii_case("application/pdf") {
        Some("pdf")
    } else if base.starts_with("text/") {
        Some("text")
    } else {
        None
    }
}

/// Returns whether `model_id` declares support for `mime` attachments.
#[must_use]
pub fn supports_mime(model_id: &str, mime: &str) -> bool {
    let Some(modality) = mime_modality(mime) else {
        return false;
    };
    model_caps(model_id).input.contains(&modality)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_models_expose_expected_modalities_and_unknown_is_text_only() {
        assert_eq!(model_caps("deepseek-flash").input, TEXT_IMAGE);
        assert_eq!(model_caps("deepseek-v4-pro").input, TEXT);
        assert!(supports_mime("deepseek-flash", "image/png"));
        assert!(!supports_mime("deepseek-flash", "application/pdf"));
        assert!(supports_mime("subq-savant-1.4-free", "application/pdf"));
        assert!(supports_mime("mimo-v2.6-flash-free", "audio/wav"));
        assert!(!supports_mime("totally-unknown", "image/png"));
        assert!(!supports_mime("deepseek-flash", "application/zip"));
    }

    #[test]
    fn specs_report_real_context_limits_and_reasoning_variants() {
        let flash = model_spec("deepseek-flash").unwrap();
        assert_eq!(flash.name, "DeepSeek-V4.1-Flash");
        assert_eq!(flash.context_window, 1_048_576);
        assert_eq!(flash.max_output, 393_216);
        assert!(flash.supports_reasoning);
        assert_eq!(flash.variants, REASONING_VARIANTS);
        assert!(flash.supports_tools);

        let flint = model_spec("flint-v1.1-free").unwrap();
        assert_eq!(flint.context_window, 262_144);
        assert_eq!(flint.max_output, 262_144);
        assert!(flint.free);

        let savant = model_spec("subq-savant-1.4-free").unwrap();
        assert_eq!(savant.context_window, 4_194_304);
        assert_eq!(savant.max_output, 4_194_304);
        assert_eq!(savant.input, TEXT_IMAGE_PDF);

        let chat = model_spec("deepseek-chat").unwrap();
        assert!(!chat.supports_reasoning);
        assert!(chat.variants.is_empty());
        assert!(model_spec("totally-unknown").is_none());
    }

    #[test]
    fn mime_modality_ignores_parameters_and_case_for_pdf() {
        assert_eq!(mime_modality("image/jpeg; charset=x"), Some("image"));
        assert_eq!(mime_modality("APPLICATION/PDF"), Some("pdf"));
        assert_eq!(mime_modality("audio/ogg"), Some("audio"));
        assert_eq!(mime_modality("application/octet-stream"), None);
    }
}
