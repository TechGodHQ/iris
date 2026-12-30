//! Opaque forward-poll cursor AEAD.
//!
//! The frozen `add-forward-poll-cursors` contract owns the cursor
//! representation and its key lifecycle. This module implements that contract:
//! a URL-safe AEAD token whose associated data is exactly
//! [`ForwardCursorBinding::associated_data`] and whose plaintext carries only a
//! version byte plus the provider's opaque position.
//!
//! Pinned configuration (recorded in the IRIS-115 runner plan):
//!
//! - XChaCha20-Poly1305 with a 256-bit key and a fresh 24-byte random nonce per
//!   token;
//! - token syntax `v1.<key-id>.<nonce>.<ciphertext>`, base64url without padding;
//! - strict bounds: encoded token ≤ [`MAX_CURSOR_TOKEN_BYTES`], key id ≤
//!   [`MAX_KEY_ID_BYTES`], plaintext ≤ [`MAX_CURSOR_PLAINTEXT_BYTES`];
//! - one current issuing key plus configured prior verification keys accepted
//!   only for decoding during a bounded rotation window.
//!
//! This module never installs, reads or provisions a key: callers supply the
//! key material, and the type's debug output redacts it.

use std::collections::BTreeMap;
use std::fmt;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chacha20poly1305::{
    XChaCha20Poly1305, XNonce,
    aead::{Aead, AeadCore, KeyInit, Payload, rand_core::OsRng},
};
use thiserror::Error;

use crate::forward_cursor::ForwardCursorBinding;

/// Largest accepted encoded cursor token in bytes.
pub const MAX_CURSOR_TOKEN_BYTES: usize = 4096;

/// Largest accepted cursor plaintext in bytes (version byte plus position).
pub const MAX_CURSOR_PLAINTEXT_BYTES: usize = 2048;

/// Largest accepted key identifier in bytes.
pub const MAX_KEY_ID_BYTES: usize = 64;

/// Token envelope version tag.
pub const CURSOR_TOKEN_VERSION: &str = "v1";

/// Cursor plaintext version byte.
pub const CURSOR_PLAINTEXT_VERSION: u8 = 1;

/// Rejection from cursor key configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CursorKeyError {
    /// A key identifier must not be empty or oversized.
    #[error("cursor key id must be non-empty and at most 64 bytes")]
    InvalidKeyId,
    /// The current key id may not also appear in the prior verification set.
    #[error("cursor key id duplicates the current issuing key id")]
    DuplicateKeyId,
}

impl CursorKeyError {
    /// Stable code for a key-configuration rejection.
    ///
    /// A malformed deployment key configuration makes polling unavailable; it
    /// never surfaces key material or a distinct attacker-controlled code.
    pub const CODE: &'static str = "forward_cursor_auth_unavailable";
}

/// One cursor key with a stable identifier.
#[derive(Clone, PartialEq, Eq)]
pub struct CursorKey {
    id: String,
    key: [u8; 32],
}

impl CursorKey {
    /// Build one cursor key.
    pub fn new(id: impl Into<String>, key: [u8; 32]) -> Result<Self, CursorKeyError> {
        let id = id.into();
        if id.is_empty()
            || id.len() > MAX_KEY_ID_BYTES
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(CursorKeyError::InvalidKeyId);
        }
        Ok(Self { id, key })
    }

    /// The stable key identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl fmt::Debug for CursorKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CursorKey")
            .field("id", &self.id)
            .field("key", &"<redacted>")
            .finish()
    }
}

/// Current issuing key plus prior verification keys for a bounded rotation.
#[derive(Clone, PartialEq, Eq)]
pub struct ForwardCursorKeys {
    current: CursorKey,
    verification: BTreeMap<String, [u8; 32]>,
}

impl ForwardCursorKeys {
    /// Build a key set with one current 256-bit issuing key.
    pub fn new(
        current_key_id: impl Into<String>,
        current_key: [u8; 32],
    ) -> Result<Self, CursorKeyError> {
        Ok(Self {
            current: CursorKey::new(current_key_id, current_key)?,
            verification: BTreeMap::new(),
        })
    }

    /// Accept one prior verification key during a bounded rotation window.
    ///
    /// New cursors are always issued with the current key; a prior key can only
    /// decode an older token.
    pub fn with_verification_key(
        mut self,
        key_id: impl Into<String>,
        key: [u8; 32],
    ) -> Result<Self, CursorKeyError> {
        let key = CursorKey::new(key_id, key)?;
        if key.id == self.current.id {
            return Err(CursorKeyError::DuplicateKeyId);
        }
        self.verification.insert(key.id, key.key);
        Ok(self)
    }

    /// The current issuing key identifier.
    #[must_use]
    pub fn current_key_id(&self) -> &str {
        self.current.id()
    }

    /// The configured key for one token header id, if accepted.
    #[must_use]
    fn key_for(&self, key_id: &str) -> Option<&[u8; 32]> {
        if key_id == self.current.id {
            Some(&self.current.key)
        } else {
            self.verification.get(key_id)
        }
    }
}

impl fmt::Debug for ForwardCursorKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ForwardCursorKeys")
            .field("current_key_id", &self.current.id())
            .field("verification_key_ids", &self.verification.keys())
            .finish()
    }
}

/// Rejection from cursor encoding or decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ForwardCursorCryptoError {
    /// The frozen change's invalid-cursor rejection.
    #[error("forward cursor is invalid")]
    Invalid,
    /// Cursor keys are not configured (or not usable), so polling is unavailable.
    #[error("forward cursor authentication is unavailable")]
    Unavailable,
}

impl ForwardCursorCryptoError {
    /// Frozen stable machine-readable code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Invalid => "invalid_forward_cursor",
            Self::Unavailable => "forward_cursor_auth_unavailable",
        }
    }
}

/// AEAD cursor encoder/decoder over one configured key set.
#[derive(Debug, Clone)]
pub struct ForwardCursorCipher {
    keys: ForwardCursorKeys,
}

impl ForwardCursorCipher {
    /// Build a cipher from the deployment's cursor keys.
    #[must_use]
    pub const fn new(keys: ForwardCursorKeys) -> Self {
        Self { keys }
    }

    /// The configured current issuing key id.
    #[must_use]
    pub fn current_key_id(&self) -> &str {
        self.keys.current_key_id()
    }

    /// Encrypt one opaque provider position under `binding`.
    pub fn encode(
        &self,
        binding: &ForwardCursorBinding,
        position: &[u8],
    ) -> Result<String, ForwardCursorCryptoError> {
        if position.len() + 1 > MAX_CURSOR_PLAINTEXT_BYTES {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        let cipher = XChaCha20Poly1305::new((&self.keys.current.key).into());
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let mut plaintext = Vec::with_capacity(position.len() + 1);
        plaintext.push(CURSOR_PLAINTEXT_VERSION);
        plaintext.extend_from_slice(position);
        let associated_data = binding.associated_data();
        let ciphertext = cipher
            .encrypt(
                XNonce::from_slice(nonce.as_slice()),
                Payload {
                    msg: &plaintext,
                    aad: &associated_data,
                },
            )
            .map_err(|_| ForwardCursorCryptoError::Invalid)?;
        Ok(format!(
            "{CURSOR_TOKEN_VERSION}.{}.{}.{}",
            URL_SAFE_NO_PAD.encode(self.keys.current.id()),
            URL_SAFE_NO_PAD.encode(nonce.as_slice()),
            URL_SAFE_NO_PAD.encode(ciphertext)
        ))
    }

    /// Check the token envelope, version, key id and size bounds without
    /// authenticating the ciphertext.
    ///
    /// This is the structural stage used before owner resolution: a malformed,
    /// oversized or unknown-key token is the frozen invalid-cursor rejection
    /// even when the owner index is cold, while authentication and binding
    /// comparison follow once the expected binding is known.
    pub fn precheck(&self, token: &str) -> Result<(), ForwardCursorCryptoError> {
        self.parse(token).map(|_| ())
    }

    fn parse(&self, token: &str) -> Result<ParsedToken<'_>, ForwardCursorCryptoError> {
        if token.len() > MAX_CURSOR_TOKEN_BYTES {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        let mut parts = token.split('.');
        let (Some(version), Some(key_id_b64), Some(nonce_b64), Some(ciphertext_b64), None) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return Err(ForwardCursorCryptoError::Invalid);
        };
        if version != CURSOR_TOKEN_VERSION {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        let key_id = URL_SAFE_NO_PAD
            .decode(key_id_b64)
            .map_err(|_| ForwardCursorCryptoError::Invalid)?;
        if key_id.is_empty() || key_id.len() > MAX_KEY_ID_BYTES {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        let key_id = std::str::from_utf8(&key_id).map_err(|_| ForwardCursorCryptoError::Invalid)?;
        let Some(key) = self.keys.key_for(key_id) else {
            return Err(ForwardCursorCryptoError::Invalid);
        };
        let nonce = URL_SAFE_NO_PAD
            .decode(nonce_b64)
            .map_err(|_| ForwardCursorCryptoError::Invalid)?;
        if nonce.len() != 24 {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        let ciphertext = URL_SAFE_NO_PAD
            .decode(ciphertext_b64)
            .map_err(|_| ForwardCursorCryptoError::Invalid)?;
        if ciphertext.len() > MAX_CURSOR_PLAINTEXT_BYTES + 16 {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        Ok(ParsedToken {
            key,
            nonce,
            ciphertext,
        })
    }

    /// Decode one token under `binding` and return its opaque provider position.
    ///
    /// Unknown key ids, malformed envelopes, oversized values, unsupported
    /// plaintext versions, authentication failures and binding mismatches all
    /// map to the frozen invalid-cursor rejection.
    pub fn decode(
        &self,
        binding: &ForwardCursorBinding,
        token: &str,
    ) -> Result<Vec<u8>, ForwardCursorCryptoError> {
        let parsed = self.parse(token)?;
        let cipher = XChaCha20Poly1305::new(parsed.key.into());
        let associated_data = binding.associated_data();
        let plaintext = cipher
            .decrypt(
                XNonce::from_slice(&parsed.nonce),
                Payload {
                    msg: &parsed.ciphertext,
                    aad: &associated_data,
                },
            )
            .map_err(|_| ForwardCursorCryptoError::Invalid)?;
        if plaintext.first().copied() != Some(CURSOR_PLAINTEXT_VERSION) {
            return Err(ForwardCursorCryptoError::Invalid);
        }
        Ok(plaintext[1..].to_vec())
    }
}

struct ParsedToken<'a> {
    key: &'a [u8; 32],
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trusted_context::{PrincipalId, ProviderInstanceId};

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn instance(value: &str) -> ProviderInstanceId {
        ProviderInstanceId::new(value).expect("valid test instance")
    }

    fn binding() -> ForwardCursorBinding {
        ForwardCursorBinding::poll_messages(
            principal("reader-a"),
            instance("mail-primary"),
            3,
            "thread-1",
        )
        .expect("valid binding")
    }

    fn cipher() -> ForwardCursorCipher {
        ForwardCursorCipher::new(
            ForwardCursorKeys::new("key-2026-12", [7u8; 32]).expect("valid key"),
        )
    }

    #[test]
    fn round_trip_binds_the_exact_associated_data() {
        let cipher = cipher();
        let token = cipher
            .encode(&binding(), b"uidvalidity=42;uid=10")
            .expect("encode");
        assert!(token.starts_with("v1."));
        assert!(!token.contains("uidvalidity"));
        assert_eq!(
            cipher.decode(&binding(), &token).expect("decode"),
            b"uidvalidity=42;uid=10"
        );
    }

    #[test]
    fn wrong_principal_or_operation_binding_is_rejected() {
        let cipher = cipher();
        let token = cipher.encode(&binding(), b"position").expect("encode");
        let other_principal = ForwardCursorBinding::poll_messages(
            principal("reader-b"),
            instance("mail-primary"),
            3,
            "thread-1",
        )
        .expect("binding");
        assert_eq!(
            cipher.decode(&other_principal, &token),
            Err(ForwardCursorCryptoError::Invalid)
        );
        let other_operation =
            ForwardCursorBinding::poll_threads(principal("reader-a"), instance("mail-primary"), 3);
        assert_eq!(
            cipher.decode(&other_operation, &token),
            Err(ForwardCursorCryptoError::Invalid)
        );
    }

    #[test]
    fn prior_verification_keys_decode_but_never_issue() {
        let old = ForwardCursorCipher::new(
            ForwardCursorKeys::new("old-key", [1u8; 32]).expect("valid key"),
        );
        let token = old.encode(&binding(), b"position").expect("encode");
        let rotated = ForwardCursorCipher::new(
            ForwardCursorKeys::new("new-key", [2u8; 32])
                .expect("valid key")
                .with_verification_key("old-key", [1u8; 32])
                .expect("verification key"),
        );
        assert_eq!(
            rotated.decode(&binding(), &token).expect("decode"),
            b"position"
        );
        let new_token = rotated.encode(&binding(), b"next").expect("encode");
        assert!(new_token.contains(&URL_SAFE_NO_PAD.encode("new-key")));
        assert!(!new_token.contains(&URL_SAFE_NO_PAD.encode("old-key")));
        assert_eq!(
            old.decode(&binding(), &new_token),
            Err(ForwardCursorCryptoError::Invalid)
        );
    }

    #[test]
    fn malformed_and_oversized_tokens_are_invalid() {
        let cipher = cipher();
        for token in [
            "",
            "v1",
            "v1.a",
            "v1.a.b",
            "v1.a.b.c.d",
            "v2.a.b.c",
            "v1.!!!.!!!.!!!",
            "v1.bmV3LWtleQ.!!!.!!!",
        ] {
            assert_eq!(
                cipher.decode(&binding(), token),
                Err(ForwardCursorCryptoError::Invalid),
                "token {token:?}"
            );
        }
        let oversized = "x".repeat(MAX_CURSOR_TOKEN_BYTES + 1);
        assert_eq!(
            cipher.decode(&binding(), &oversized),
            Err(ForwardCursorCryptoError::Invalid)
        );
    }

    #[test]
    fn unknown_key_id_is_invalid() {
        let cipher = cipher();
        let token = cipher.encode(&binding(), b"position").expect("encode");
        let token = token.replacen(
            &URL_SAFE_NO_PAD.encode("key-2026-12"),
            &URL_SAFE_NO_PAD.encode("unknown-key"),
            1,
        );
        assert_eq!(
            cipher.decode(&binding(), &token),
            Err(ForwardCursorCryptoError::Invalid)
        );
    }

    #[test]
    fn tampered_ciphertext_is_invalid() {
        let cipher = cipher();
        let token = cipher.encode(&binding(), b"position").expect("encode");
        let mut segments: Vec<String> = token.split('.').map(str::to_owned).collect();
        let mut ciphertext = URL_SAFE_NO_PAD
            .decode(&segments[3])
            .expect("valid ciphertext");
        ciphertext[0] ^= 0xff;
        segments[3] = URL_SAFE_NO_PAD.encode(ciphertext);
        assert_eq!(
            cipher.decode(&binding(), &segments.join(".")),
            Err(ForwardCursorCryptoError::Invalid)
        );
    }

    #[test]
    fn key_configuration_is_bounded_and_redacted() {
        assert_eq!(
            ForwardCursorKeys::new("", [0u8; 32]),
            Err(CursorKeyError::InvalidKeyId)
        );
        let oversized = "k".repeat(MAX_KEY_ID_BYTES + 1);
        assert_eq!(
            ForwardCursorKeys::new(oversized, [0u8; 32]),
            Err(CursorKeyError::InvalidKeyId)
        );
        let keys = ForwardCursorKeys::new("key-1", [9u8; 32]).expect("valid");
        let rendered = format!("{keys:?}");
        assert!(rendered.contains("key-1"));
        assert!(!rendered.contains("9, 9"));
        assert_eq!(
            keys.with_verification_key("key-1", [8u8; 32]),
            Err(CursorKeyError::DuplicateKeyId)
        );
        assert_eq!(
            ForwardCursorCryptoError::Unavailable.code(),
            "forward_cursor_auth_unavailable"
        );
    }

    #[test]
    fn oversized_position_is_rejected_before_encryption() {
        let cipher = cipher();
        let oversized = vec![0u8; MAX_CURSOR_PLAINTEXT_BYTES];
        assert_eq!(
            cipher.encode(&binding(), &oversized),
            Err(ForwardCursorCryptoError::Invalid)
        );
    }
}
