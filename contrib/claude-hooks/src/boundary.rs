//! The receipt boundary facade: durable acceptance plus ingest submission.

use std::path::PathBuf;

use iris_providers::claude_hooks::HookSourceConfig;
use reqwest::Url;
use serde_json::Value;

use crate::{
    error::ReceiptError,
    record::ReceiptRecord,
    store::{ReceiptOutcome, ReceiptStore},
    submit::{IngestAck, IngestSubmitter},
};

/// Thin receipt boundary for one configured Iris installation.
///
/// Acceptance persists the receipt record durably before this type can return
/// it; submission then sends exactly those persisted bytes. Callers must treat
/// only [`ReceiptOutcome::Accepted`] as acceptance.
pub struct ReceiptBoundary {
    store: ReceiptStore,
    submitter: IngestSubmitter,
}

impl ReceiptBoundary {
    /// Open a boundary rooted at `state_root` and configured for one endpoint.
    ///
    /// # Errors
    /// Returns [`ReceiptError::StateDirectory`] when the state layout cannot be
    /// created or [`ReceiptError::Submission`] when the HTTP client cannot be
    /// constructed.
    pub fn open(
        state_root: impl Into<PathBuf>,
        ingest_endpoint: Url,
        bearer_token: Option<String>,
    ) -> Result<Self, ReceiptError> {
        Ok(Self {
            store: ReceiptStore::open(state_root)?,
            submitter: IngestSubmitter::new(ingest_endpoint, bearer_token)?,
        })
    }

    /// The durable store backing this boundary.
    #[must_use]
    pub const fn store(&self) -> &ReceiptStore {
        &self.store
    }

    /// Accept a parsed hook payload, minting its identity once when new.
    ///
    /// # Errors
    /// Returns the same failures as [`ReceiptStore::accept`].
    pub fn accept(
        &self,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<ReceiptOutcome, ReceiptError> {
        self.store.accept(config, payload)
    }

    /// Accept raw hook stdin bytes.
    ///
    /// # Errors
    /// Returns the same failures as [`ReceiptStore::accept_raw`].
    pub fn accept_raw(
        &self,
        config: &HookSourceConfig,
        raw_payload: &[u8],
    ) -> Result<ReceiptOutcome, ReceiptError> {
        self.store.accept_raw(config, raw_payload)
    }

    /// Accept a parsed hook payload under an explicit stable receipt key.
    ///
    /// # Errors
    /// Returns the same failures as [`ReceiptStore::accept_with_key`].
    pub fn accept_with_key(
        &self,
        receipt_key: &str,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<ReceiptOutcome, ReceiptError> {
        self.store.accept_with_key(receipt_key, config, payload)
    }

    /// Submit the exact persisted bytes of one accepted record.
    ///
    /// # Errors
    /// Returns the same failures as [`IngestSubmitter::submit`].
    pub async fn submit(&self, record: &ReceiptRecord) -> Result<IngestAck, ReceiptError> {
        self.submitter.submit(record).await
    }
}
