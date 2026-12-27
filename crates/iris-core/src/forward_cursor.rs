//! Pure forward-poll cursor binding associated data.
//!
//! The frozen `add-forward-poll-cursors` contract owns the opaque AEAD cursor,
//! its key configuration and the provider positions it carries. This module
//! owns only the canonical associated-data binding and its comparison, which
//! perform no I/O and hold no key material. The full validation order is fixed
//! by the trusted-context design: key availability, cursor authentication,
//! then this binding comparison, then owner resolution, and only then the
//! provider page read.
//!
//! The encoding is the design's canonical form: fixed field order and, for each
//! field, a `u32` big-endian byte length followed by the UTF-8 bytes of its
//! value. The page-size limit is deliberately not bound.

use std::fmt;

use thiserror::Error;

use crate::trusted_context::{PrincipalId, ProviderInstanceId};

/// Version tag of the canonical cursor-binding encoding implemented here.
///
/// It identifies the associated-data interpretation only. The frozen contract
/// owns the opaque cursor representation and its key lifecycle.
pub const FORWARD_CURSOR_BINDING_VERSION: u32 = 1;

/// Largest accepted byte length for one canonical binding field.
pub const MAX_BINDING_FIELD_BYTES: usize = 1024;

/// Forward-poll operation whose continuation is being bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ForwardPollOperation {
    /// Message polling, bound to one exact thread identity.
    PollMessages,
    /// Thread polling, bound to one exact configured provider instance.
    PollThreads,
}

impl ForwardPollOperation {
    /// The frozen contract's operation name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PollMessages => "poll_messages",
            Self::PollThreads => "poll_threads",
        }
    }
}

/// One canonical binding field that failed comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BindingField {
    /// Contract operation binding.
    Operation,
    /// Resolved principal identity binding.
    Principal,
    /// Configured provider-instance identity binding.
    Instance,
    /// Provider-instance configuration-lifetime generation binding.
    Incarnation,
    /// Canonical query binding (exact thread for `poll_messages`).
    Query,
}

impl BindingField {
    /// The field's fixed position name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Operation => "operation",
            Self::Principal => "principal",
            Self::Instance => "instance",
            Self::Incarnation => "incarnation",
            Self::Query => "query",
        }
    }
}

impl fmt::Display for BindingField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Rejection from the pure cursor-binding layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ForwardCursorError {
    /// The presented binding carries an unsupported contract version.
    #[error("forward cursor contract version is unsupported")]
    UnsupportedContractVersion,
    /// A canonical binding field does not match the expected binding.
    #[error("forward cursor {0} binding does not match")]
    BindingMismatch(BindingField),
    /// The query binding is not canonical for the operation.
    #[error("forward cursor query binding is not canonical")]
    QueryNotCanonical,
    /// A binding field exceeds the bounded canonical encoding length.
    #[error("forward cursor binding field exceeds the bounded encoding length")]
    FieldTooLong,
}

impl ForwardCursorError {
    /// Frozen stable code for every rejection from this layer.
    pub const CODE: &'static str = "invalid_forward_cursor";
}

/// Canonical cursor associated-data binding for one forward poll continuation.
///
/// Values are constructed only through the operation-specific constructors, so
/// the operation and query binding cannot drift apart. The type never carries
/// plaintext cursor position, credential material or provider-specific fields;
/// those belong to the frozen contract and to the provider's private cursor
/// plaintext.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardCursorBinding {
    contract_version: u32,
    operation: ForwardPollOperation,
    principal_id: PrincipalId,
    instance_id: ProviderInstanceId,
    instance_incarnation: u64,
    query_binding: String,
}

impl ForwardCursorBinding {
    /// Bind a `poll_messages` continuation to one exact thread identity.
    pub fn poll_messages(
        principal_id: PrincipalId,
        instance_id: ProviderInstanceId,
        instance_incarnation: u64,
        thread_id: impl Into<String>,
    ) -> Result<Self, ForwardCursorError> {
        let thread_id = thread_id.into();
        if thread_id.len() > MAX_BINDING_FIELD_BYTES {
            return Err(ForwardCursorError::FieldTooLong);
        }
        if thread_id.is_empty() {
            return Err(ForwardCursorError::QueryNotCanonical);
        }
        Ok(Self {
            contract_version: FORWARD_CURSOR_BINDING_VERSION,
            operation: ForwardPollOperation::PollMessages,
            principal_id,
            instance_id,
            instance_incarnation,
            query_binding: thread_id,
        })
    }

    /// Bind a `poll_threads` continuation to one exact configured instance.
    ///
    /// Thread polling permits no aggregate checkpoint, so the canonical query
    /// binding is the empty value.
    #[must_use]
    pub const fn poll_threads(
        principal_id: PrincipalId,
        instance_id: ProviderInstanceId,
        instance_incarnation: u64,
    ) -> Self {
        Self {
            contract_version: FORWARD_CURSOR_BINDING_VERSION,
            operation: ForwardPollOperation::PollThreads,
            principal_id,
            instance_id,
            instance_incarnation,
            query_binding: String::new(),
        }
    }

    /// The binding contract-version tag.
    #[must_use]
    pub const fn contract_version(&self) -> u32 {
        self.contract_version
    }

    /// The bound polling operation.
    #[must_use]
    pub const fn operation(&self) -> ForwardPollOperation {
        self.operation
    }

    /// The bound principal identity.
    #[must_use]
    pub const fn principal_id(&self) -> &PrincipalId {
        &self.principal_id
    }

    /// The bound configured provider-instance identity.
    #[must_use]
    pub const fn instance_id(&self) -> &ProviderInstanceId {
        &self.instance_id
    }

    /// The bound provider-instance configuration-lifetime generation.
    #[must_use]
    pub const fn instance_incarnation(&self) -> u64 {
        self.instance_incarnation
    }

    /// The canonical query binding: the exact thread for `poll_messages` and
    /// the empty value for `poll_threads`.
    #[must_use]
    pub fn query_binding(&self) -> &str {
        &self.query_binding
    }

    /// The canonical AEAD associated data for this binding.
    ///
    /// Field order is fixed: contract version, operation, principal identity,
    /// instance identity, instance incarnation, canonical query binding.
    #[must_use]
    pub fn associated_data(&self) -> Vec<u8> {
        let mut data = Vec::new();
        push_field(&mut data, &self.contract_version.to_string());
        push_field(&mut data, self.operation.as_str());
        push_field(&mut data, self.principal_id.as_str());
        push_field(&mut data, self.instance_id.as_str());
        push_field(&mut data, &self.instance_incarnation.to_string());
        push_field(&mut data, &self.query_binding);
        data
    }

    /// Compare this presented binding with the server's expected binding.
    ///
    /// The comparison order is the canonical field order above. Every mismatch,
    /// an unsupported presented contract version and a malformed binding map to
    /// the frozen `invalid_forward_cursor` rejection before any provider call.
    pub fn validate_against(&self, expected: &Self) -> Result<(), ForwardCursorError> {
        if self.contract_version != FORWARD_CURSOR_BINDING_VERSION {
            return Err(ForwardCursorError::UnsupportedContractVersion);
        }
        if self.operation != expected.operation {
            return Err(ForwardCursorError::BindingMismatch(BindingField::Operation));
        }
        if self.principal_id != expected.principal_id {
            return Err(ForwardCursorError::BindingMismatch(BindingField::Principal));
        }
        if self.instance_id != expected.instance_id {
            return Err(ForwardCursorError::BindingMismatch(BindingField::Instance));
        }
        if self.instance_incarnation != expected.instance_incarnation {
            return Err(ForwardCursorError::BindingMismatch(
                BindingField::Incarnation,
            ));
        }
        if self.query_binding != expected.query_binding {
            return Err(ForwardCursorError::BindingMismatch(BindingField::Query));
        }
        Ok(())
    }
}

fn push_field(data: &mut Vec<u8>, field: &str) {
    let length = u32::try_from(field.len()).expect("bounded binding field fits u32");
    data.extend_from_slice(&length.to_be_bytes());
    data.extend_from_slice(field.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trusted_context::{CredentialEpoch, PrincipalContext};

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn instance(value: &str) -> ProviderInstanceId {
        ProviderInstanceId::new(value).expect("valid test instance")
    }

    fn message_binding() -> ForwardCursorBinding {
        ForwardCursorBinding::poll_messages(
            principal("principal-a"),
            instance("mail-primary"),
            7,
            "thread-0001",
        )
        .expect("valid message binding")
    }

    fn thread_binding() -> ForwardCursorBinding {
        ForwardCursorBinding::poll_threads(principal("principal-a"), instance("mail-primary"), 7)
    }

    fn decode_fields(data: &[u8]) -> Vec<String> {
        let mut fields = Vec::new();
        let mut offset = 0;
        while offset < data.len() {
            let length_bytes: [u8; 4] = data[offset..offset + 4]
                .try_into()
                .expect("four-byte length prefix");
            offset += 4;
            let length =
                usize::try_from(u32::from_be_bytes(length_bytes)).expect("length fits usize");
            let end = offset + length;
            fields.push(String::from_utf8(data[offset..end].to_vec()).expect("UTF-8 field"));
            offset = end;
        }
        fields
    }

    #[test]
    fn associated_data_is_length_prefixed_in_fixed_field_order() {
        let data = message_binding().associated_data();
        assert_eq!(
            decode_fields(&data),
            vec![
                "1",
                "poll_messages",
                "principal-a",
                "mail-primary",
                "7",
                "thread-0001",
            ]
        );
    }

    #[test]
    fn poll_threads_binds_the_empty_canonical_query() {
        let data = thread_binding().associated_data();
        let fields = decode_fields(&data);
        assert_eq!(fields[1], "poll_threads");
        assert_eq!(fields.last().map(String::as_str), Some(""));
    }

    #[test]
    fn matching_binding_passes_validation() {
        assert_eq!(
            message_binding().validate_against(&message_binding()),
            Ok(())
        );
        assert_eq!(thread_binding().validate_against(&thread_binding()), Ok(()));
    }

    #[test]
    fn wrong_principal_is_rejected() {
        let expected = thread_binding();
        let presented = ForwardCursorBinding::poll_threads(
            principal("principal-b"),
            instance("mail-primary"),
            7,
        );
        assert_eq!(
            presented.validate_against(&expected),
            Err(ForwardCursorError::BindingMismatch(BindingField::Principal))
        );
    }

    #[test]
    fn wrong_instance_is_rejected() {
        let expected = thread_binding();
        let presented = ForwardCursorBinding::poll_threads(
            principal("principal-a"),
            instance("mail-secondary"),
            7,
        );
        assert_eq!(
            presented.validate_against(&expected),
            Err(ForwardCursorError::BindingMismatch(BindingField::Instance))
        );
    }

    #[test]
    fn wrong_incarnation_is_rejected() {
        let expected = thread_binding();
        let presented = ForwardCursorBinding::poll_threads(
            principal("principal-a"),
            instance("mail-primary"),
            8,
        );
        assert_eq!(
            presented.validate_against(&expected),
            Err(ForwardCursorError::BindingMismatch(
                BindingField::Incarnation
            ))
        );
    }

    #[test]
    fn wrong_thread_is_rejected() {
        let expected = message_binding();
        let presented = ForwardCursorBinding::poll_messages(
            principal("principal-a"),
            instance("mail-primary"),
            7,
            "thread-0002",
        )
        .expect("valid message binding");
        assert_eq!(
            presented.validate_against(&expected),
            Err(ForwardCursorError::BindingMismatch(BindingField::Query))
        );
    }

    #[test]
    fn wrong_operation_is_rejected_before_later_fields() {
        let expected = message_binding();
        let presented = thread_binding();
        assert_eq!(
            presented.validate_against(&expected),
            Err(ForwardCursorError::BindingMismatch(BindingField::Operation))
        );
    }

    #[test]
    fn unsupported_contract_version_is_rejected() {
        let expected = thread_binding();
        let mut presented = thread_binding();
        presented.contract_version = FORWARD_CURSOR_BINDING_VERSION + 1;
        assert_eq!(
            presented.validate_against(&expected),
            Err(ForwardCursorError::UnsupportedContractVersion)
        );
        assert_eq!(ForwardCursorError::CODE, "invalid_forward_cursor");
    }

    #[test]
    fn poll_messages_requires_an_exact_non_empty_thread() {
        let empty = ForwardCursorBinding::poll_messages(
            principal("principal-a"),
            instance("mail-primary"),
            7,
            "",
        );
        assert_eq!(empty, Err(ForwardCursorError::QueryNotCanonical));
        let oversized = "t".repeat(MAX_BINDING_FIELD_BYTES + 1);
        let too_long = ForwardCursorBinding::poll_messages(
            principal("principal-a"),
            instance("mail-primary"),
            7,
            oversized,
        );
        assert_eq!(too_long, Err(ForwardCursorError::FieldTooLong));
    }

    #[test]
    fn accessors_preserve_the_bound_values() {
        let binding = message_binding();
        assert_eq!(binding.contract_version(), FORWARD_CURSOR_BINDING_VERSION);
        assert_eq!(binding.operation(), ForwardPollOperation::PollMessages);
        assert_eq!(binding.principal_id().as_str(), "principal-a");
        assert_eq!(binding.instance_id().as_str(), "mail-primary");
        assert_eq!(binding.instance_incarnation(), 7);
        assert_eq!(binding.query_binding(), "thread-0001");
        assert_eq!(thread_binding().query_binding(), "");
    }

    #[test]
    fn credential_epoch_is_not_part_of_the_cursor_binding() {
        let first = PrincipalContext::reader(principal("principal-a"), CredentialEpoch::new(1));
        let second = PrincipalContext::reader(principal("principal-a"), CredentialEpoch::new(2));
        let first_binding =
            ForwardCursorBinding::poll_threads(first.principal_id, instance("mail-primary"), 7);
        let second_binding =
            ForwardCursorBinding::poll_threads(second.principal_id, instance("mail-primary"), 7);
        assert_eq!(
            first_binding.associated_data(),
            second_binding.associated_data()
        );
        assert_eq!(first_binding.validate_against(&second_binding), Ok(()));
    }
}
