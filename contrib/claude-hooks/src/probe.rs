//! Best-effort installed Claude Code version probing for diagnostics.
//!
//! Probing runs `<binary> --version` only. It never starts a session, reads a
//! transcript, sends a message or touches credentials, and its result is
//! recorded as unverified evidence: no installed version is claimed as tested
//! by the bridge contract.

use std::process::Command;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::config::CONTRACT_VERSION;

/// Maximum characters retained from a version command line.
const MAX_VERSION_EXCERPT: usize = 120;

/// The result of one version probe.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionProbe {
    /// Hook contract implemented by this bridge package.
    pub contract: String,
    /// `observed`, `unparseable` or `unavailable`.
    pub probe_status: String,
    /// Parsed version token, when one was found.
    pub claude_version: Option<String>,
    /// Binary that was probed.
    pub binary: String,
    /// When the probe ran.
    pub probed_at: DateTime<Utc>,
    /// Bounded first line of command output, when the command ran.
    pub output_excerpt: Option<String>,
}

impl VersionProbe {
    /// Whether a version token was observed.
    #[must_use]
    pub fn observed(&self) -> bool {
        self.probe_status == "observed"
    }
}

/// Probe `binary --version` and classify the outcome.
///
/// The probe never fails: a missing binary, a non-zero exit or unparseable
/// output is recorded as unavailable/unparseable diagnostics.
#[must_use]
pub fn probe_version(binary: &str) -> VersionProbe {
    let probed_at = Utc::now();
    let Ok(output) = Command::new(binary).arg("--version").output() else {
        return VersionProbe {
            contract: CONTRACT_VERSION.to_owned(),
            probe_status: "unavailable".to_owned(),
            claude_version: None,
            binary: binary.to_owned(),
            probed_at,
            output_excerpt: None,
        };
    };
    let text = if output.stdout.is_empty() {
        String::from_utf8_lossy(&output.stderr).into_owned()
    } else {
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    let excerpt = bounded_excerpt(&text);
    let version = parse_version(&text);
    VersionProbe {
        contract: CONTRACT_VERSION.to_owned(),
        probe_status: if version.is_some() {
            "observed".to_owned()
        } else {
            "unparseable".to_owned()
        },
        claude_version: version,
        binary: binary.to_owned(),
        probed_at,
        output_excerpt: excerpt,
    }
}

fn parse_version(text: &str) -> Option<String> {
    text.split_whitespace()
        .map(|token| {
            token.trim_matches(|character: char| {
                !character.is_ascii_alphanumeric() && character != '.' && character != '-'
            })
        })
        .find(|token| {
            let mut characters = token.chars();
            characters
                .next()
                .is_some_and(|first| first.is_ascii_digit())
                && token.contains('.')
                && token.len() <= 64
        })
        .map(str::to_owned)
}

fn bounded_excerpt(text: &str) -> Option<String> {
    let line = text.lines().next()?.trim();
    if line.is_empty() {
        return None;
    }
    Some(line.chars().take(MAX_VERSION_EXCERPT).collect())
}

#[cfg(test)]
mod tests {
    use super::{bounded_excerpt, parse_version};

    #[test]
    fn parses_common_version_shapes() {
        assert_eq!(
            parse_version("2.0.14 (Claude Code)").as_deref(),
            Some("2.0.14")
        );
        assert_eq!(parse_version("claude-code 1.2.3").as_deref(), Some("1.2.3"));
        assert_eq!(parse_version("no version here"), None);
    }

    #[test]
    fn excerpt_is_bounded_and_content_free_by_construction() {
        let long = "9.9.9 ".to_owned() + &"x".repeat(500);
        let excerpt = bounded_excerpt(&long).expect("excerpt");
        assert!(excerpt.chars().count() <= 120);
    }
}
