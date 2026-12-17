//! Static per-model modality capabilities shared by daemon and HTTP adapters.
//!
//! Unknown model ids fail closed to text-only so an attachment is never sent to
//! an upstream that cannot consume it.

/// Input/output modalities for one model id.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ModelCaps {
    pub input: &'static [&'static str],
    pub output: &'static [&'static str],
}

const TEXT: &[&str] = &["text"];
const TEXT_IMAGE: &[&str] = &["text", "image"];
const TEXT_IMAGE_PDF: &[&str] = &["text", "image", "pdf"];
const TEXT_IMAGE_VIDEO_PDF: &[&str] = &["text", "image", "video", "pdf"];
const TEXT_IMAGE_AUDIO_VIDEO: &[&str] = &["text", "image", "audio", "video"];

/// Returns declared capabilities for `id`; unknown ids are text-only.
#[must_use]
pub fn model_caps(id: &str) -> ModelCaps {
    let input = match id {
        "deepseek-flash"
        | "deepseek-v4.1-flash-free"
        | "hy4-flash-free"
        | "nemotron-3.5-super-vl-free" => TEXT_IMAGE,
        "muse-ember-1.1-free" => TEXT_IMAGE_VIDEO_PDF,
        "subq-savant-1.4-free" => TEXT_IMAGE_PDF,
        "mimo-v2.6-flash-free" => TEXT_IMAGE_AUDIO_VIDEO,
        _ => TEXT,
    };
    ModelCaps {
        input,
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
    fn mime_modality_ignores_parameters_and_case_for_pdf() {
        assert_eq!(mime_modality("image/jpeg; charset=x"), Some("image"));
        assert_eq!(mime_modality("APPLICATION/PDF"), Some("pdf"));
        assert_eq!(mime_modality("audio/ogg"), Some("audio"));
        assert_eq!(mime_modality("application/octet-stream"), None);
    }
}
