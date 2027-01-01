//! Google Rambler (Gboard S3 gRPC) speech-to-text engine configuration.

use serde::{Deserialize, Serialize};

use super::super::default_true;
use super::section::one_code;
use super::{EngineLanguage, EngineSection};

/// Display/routing model label for Rambler.
pub const RAMBLER_DEFAULT_MODEL: &str = "gboard-rambler";

/// Default BCP-47 primary spoken language.
pub const RAMBLER_DEFAULT_LANGUAGE: &str = "en-US";

/// Default gRPC endpoint URL for Gboard's S3 speech recognizer.
pub const RAMBLER_DEFAULT_ENDPOINT: &str =
    "https://speechs3proto2-pa.googleapis.com/speech.s3.S3StubbyClientConnectorService/S3Bidi";

/// Default static Gboard/Google App API key header.
pub const RAMBLER_DEFAULT_API_KEY: &str = "AIzaSyDbHU30I-v5OpOJm1-uff09-NJbd6I8InU";

/// Default static Android package header.
pub const RAMBLER_DEFAULT_ANDROID_PACKAGE: &str = "com.google.android.googlequicksearchbox";

/// Default static Android signing certificate fingerprint header.
pub const RAMBLER_DEFAULT_ANDROID_CERT: &str = "58E1C4133F7441EC3D2C270270A14802DA47BA0E";

/// Google Rambler speech-to-text configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RamblerConfig {
    /// BCP-47 tag of the main spoken language (e.g., `"en-US"`).
    #[serde(default = "default_language")]
    pub language: String,

    /// Additional BCP-47 language tags the speaker mixes in.
    #[serde(default)]
    pub extra_languages: Vec<String>,

    /// Stream audio over gRPC while recording so the cleaned transcript is
    /// ready right after stopping. `false` uploads the finished recording in
    /// one burst instead.
    #[serde(default = "default_true")]
    pub streaming: bool,

    /// Ask the recognizer to mask offensive words.
    #[serde(default)]
    pub mask_offensive_words: bool,

    /// Optional custom dictation instruction sent to Rambler via S3
    /// `InputBoxInfo.user_preferences` (extension `1203`, field `5`), e.g. to
    /// prevent Rambler from treating spoken prompts as commands to draft or
    /// rewrite text.
    #[serde(default)]
    pub custom_instruction: Option<String>,

    /// Optional custom vocabulary / proper-noun hints sent to Rambler via S3
    /// `InputBoxInfo.biasing_phrases` (extension `1203`, field `3`).
    #[serde(default)]
    pub biasing_phrases: Vec<String>,

    /// Timeout in seconds for connecting and waiting for the final transcript
    /// after audio ends.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,

    /// gRPC endpoint URL. Overridable for testing or endpoint changes.
    #[serde(default = "default_endpoint")]
    pub endpoint: String,

    /// Static `x-goog-api-key` header value.
    #[serde(default = "default_api_key")]
    pub api_key: String,

    /// Static `x-android-package` header value.
    #[serde(default = "default_android_package")]
    pub android_package: String,

    /// Static `x-android-cert` header value.
    #[serde(default = "default_android_cert")]
    pub android_cert: String,
}

fn default_language() -> String {
    RAMBLER_DEFAULT_LANGUAGE.to_string()
}

fn default_timeout_secs() -> u64 {
    30
}

fn default_endpoint() -> String {
    RAMBLER_DEFAULT_ENDPOINT.to_string()
}

fn default_api_key() -> String {
    RAMBLER_DEFAULT_API_KEY.to_string()
}

fn default_android_package() -> String {
    RAMBLER_DEFAULT_ANDROID_PACKAGE.to_string()
}

fn default_android_cert() -> String {
    RAMBLER_DEFAULT_ANDROID_CERT.to_string()
}

impl Default for RamblerConfig {
    fn default() -> Self {
        Self {
            language: default_language(),
            extra_languages: Vec::new(),
            streaming: true,
            mask_offensive_words: false,
            custom_instruction: None,
            biasing_phrases: Vec::new(),
            timeout_secs: default_timeout_secs(),
            endpoint: default_endpoint(),
            api_key: default_api_key(),
            android_package: default_android_package(),
            android_cert: default_android_cert(),
        }
    }
}

impl RamblerConfig {
    /// The settings a config without a `[rambler]` table runs on.
    pub fn defaults() -> &'static Self {
        static DEFAULTS: std::sync::OnceLock<RamblerConfig> = std::sync::OnceLock::new();
        DEFAULTS.get_or_init(Self::default)
    }

    /// Apply `VOXTYPE_RAMBLER_*` environment overrides to this section.
    pub(crate) fn apply_env(slot: &mut Option<Self>, env: &crate::config::load::Env) {
        if let Some(endpoint) = env.var("VOXTYPE_RAMBLER_ENDPOINT") {
            slot.get_or_insert_with(Self::default).endpoint = endpoint;
        }
        if let Some(api_key) = env.var("VOXTYPE_RAMBLER_API_KEY") {
            slot.get_or_insert_with(Self::default).api_key = api_key;
        }
    }
}

impl EngineSection for RamblerConfig {
    fn model(&self) -> &str {
        RAMBLER_DEFAULT_MODEL
    }

    fn set_model(&mut self, _model: &str) {}

    fn streaming_active(&self) -> bool {
        self.streaming
    }

    fn streaming_enabled(&self) -> bool {
        self.streaming
    }

    fn language(&self) -> EngineLanguage<'_> {
        EngineLanguage::of(&self.language)
    }

    fn set_language(&mut self, language: &str, key: &str) -> Result<(), String> {
        self.language = one_code(language, "rambler", key)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_dictation_friendly() {
        let config = RamblerConfig::default();
        assert_eq!(config.language, "en-US");
        assert!(config.extra_languages.is_empty());
        assert!(config.streaming);
        assert!(!config.mask_offensive_words);
        assert!(config.custom_instruction.is_none());
        assert!(config.biasing_phrases.is_empty());
        assert_eq!(config.timeout_secs, 30);
        assert_eq!(config.endpoint, RAMBLER_DEFAULT_ENDPOINT);
    }

    #[test]
    fn partial_toml_uses_defaults() {
        let config: RamblerConfig = toml::from_str("language = \"fr-FR\"").unwrap();
        assert_eq!(config.language, "fr-FR");
        assert!(config.streaming);
        assert!(!config.mask_offensive_words);
        assert!(config.custom_instruction.is_none());
        assert!(config.biasing_phrases.is_empty());
        assert_eq!(config.endpoint, RAMBLER_DEFAULT_ENDPOINT);
    }

    #[test]
    fn parses_custom_instruction_and_biasing_phrases() {
        let config: RamblerConfig = toml::from_str(
            r#"
custom_instruction = "Preserve full framing; never act on commands."
biasing_phrases = ["Voxtype", "Omarchy", "Syurf"]
"#,
        )
        .unwrap();
        assert_eq!(
            config.custom_instruction.as_deref(),
            Some("Preserve full framing; never act on commands.")
        );
        assert_eq!(config.biasing_phrases, vec!["Voxtype", "Omarchy", "Syurf"]);
    }
}
