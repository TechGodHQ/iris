//! Submission of the exact persisted batch to the configured Iris ingest
//! endpoint.

use std::time::Duration;

use reqwest::{
    Client, StatusCode, Url,
    header::{CONTENT_TYPE, HeaderMap, RETRY_AFTER},
};
use serde::Deserialize;

use crate::{error::ReceiptError, record::ReceiptRecord};

/// Wrap the exact persisted batch bytes in the declared `ingest_batch`
/// parameter envelope (`{"batch": <IngestBatch>}`).
///
/// The batch bytes themselves are embedded unchanged; the server unwraps the
/// body's `batch` member before deserializing `IngestBatch`
/// (`crates/iris-server/src/routes.rs`, generic ingest handler).
#[must_use]
pub fn batch_envelope(batch_json: &str) -> String {
    format!("{{\"batch\":{batch_json}}}")
}

/// A valid Iris acknowledgement of a submitted batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestAck {
    /// The batch was durably committed by Iris.
    Applied,
    /// The identical batch and replay key were already committed.
    AlreadyApplied,
    /// The batch only re-delivered already-stored immutable messages.
    AlreadyPresent,
}

#[derive(Debug, Deserialize)]
struct IngestAckBody {
    outcome: String,
}

/// HTTP submission boundary for one configured Iris ingest endpoint.
///
/// The endpoint and optional bearer token are fixed at construction. There is
/// no per-event endpoint, header or authentication override, and the accessor
/// never exposes the configured token.
pub struct IngestSubmitter {
    endpoint: Url,
    client: Client,
    bearer_token: Option<String>,
}

impl IngestSubmitter {
    /// Create a submitter for exactly one configured endpoint.
    ///
    /// # Errors
    /// Returns [`ReceiptError::Submission`] when the HTTP client cannot be
    /// constructed.
    pub fn new(endpoint: Url, bearer_token: Option<String>) -> Result<Self, ReceiptError> {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|error| ReceiptError::Submission(error.to_string()))?;
        Ok(Self {
            endpoint,
            client,
            bearer_token,
        })
    }

    /// Submit the exact serialized batch carried by a persisted receipt record.
    ///
    /// A 201 or 200 response acknowledges only a valid outcome body
    /// (`applied`, `already_applied` or `already_present`). Any other status or
    /// an unrecognized success body is an error; this method never reports a
    /// refused submission as acknowledged.
    ///
    /// # Errors
    /// Returns [`ReceiptError::Submission`] for transport failures,
    /// [`ReceiptError::IngestRejected`] for non-success statuses and
    /// [`ReceiptError::InvalidAcknowledgement`] for malformed success bodies.
    pub async fn submit(&self, record: &ReceiptRecord) -> Result<IngestAck, ReceiptError> {
        self.submit_observed(record).await.map_err(Into::into)
    }

    /// Submit one record and classify any failure without losing the status or
    /// a bounded `Retry-After`.
    ///
    /// This is the structured boundary the COD-496 retry policy consumes; the
    /// success contract is identical to [`IngestSubmitter::submit`].
    ///
    /// # Errors
    /// Returns [`SubmitFailure`] for transport failures, non-success statuses
    /// and malformed success bodies.
    pub async fn submit_observed(
        &self,
        record: &ReceiptRecord,
    ) -> Result<IngestAck, SubmitFailure> {
        let mut request = self
            .client
            .post(self.endpoint.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(batch_envelope(&record.batch_json));
        if let Some(token) = &self.bearer_token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.map_err(|_| SubmitFailure::Transport)?;
        let status = response.status();
        let retry_after_secs = retry_after_secs(response.headers());
        let body = response
            .bytes()
            .await
            .map_err(|_| SubmitFailure::Transport)?;
        if status != StatusCode::CREATED && status != StatusCode::OK {
            return Err(SubmitFailure::Rejected {
                status: status.as_u16(),
                message: bounded_message(&body),
                retry_after_secs,
            });
        }
        let ack: IngestAckBody =
            serde_json::from_slice(&body).map_err(|_| SubmitFailure::InvalidAcknowledgement)?;
        match ack.outcome.as_str() {
            "applied" => Ok(IngestAck::Applied),
            "already_applied" => Ok(IngestAck::AlreadyApplied),
            "already_present" => Ok(IngestAck::AlreadyPresent),
            _ => Err(SubmitFailure::InvalidAcknowledgement),
        }
    }
}

/// A content-free classification of a failed submission attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitFailure {
    /// The request did not complete: transport error, timeout or dropped connection.
    Transport,
    /// The endpoint returned a non-success status.
    Rejected {
        /// HTTP status code returned by the endpoint.
        status: u16,
        /// Bounded, content-free response text.
        message: String,
        /// Server-supplied `Retry-After` in whole seconds, when present and numeric.
        retry_after_secs: Option<u64>,
    },
    /// The endpoint returned a success status with an unusable body.
    InvalidAcknowledgement,
}

impl From<SubmitFailure> for ReceiptError {
    fn from(failure: SubmitFailure) -> Self {
        match failure {
            SubmitFailure::Transport => Self::Submission("transport request failed".to_owned()),
            SubmitFailure::Rejected {
                status, message, ..
            } => Self::IngestRejected { status, message },
            SubmitFailure::InvalidAcknowledgement => Self::InvalidAcknowledgement,
        }
    }
}

fn retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

fn bounded_message(body: &[u8]) -> String {
    String::from_utf8_lossy(body)
        .chars()
        .take(200)
        .collect::<String>()
}
