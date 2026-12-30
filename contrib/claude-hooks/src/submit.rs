//! Submission of the exact persisted batch to the configured Iris ingest
//! endpoint.

use std::time::Duration;

use reqwest::{Client, StatusCode, Url, header::CONTENT_TYPE};
use serde::Deserialize;

use crate::{error::ReceiptError, record::ReceiptRecord};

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
        let mut request = self
            .client
            .post(self.endpoint.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(record.batch_json.clone());
        if let Some(token) = &self.bearer_token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|error| ReceiptError::Submission(error.to_string()))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|error| ReceiptError::Submission(error.to_string()))?;
        if status != StatusCode::CREATED && status != StatusCode::OK {
            return Err(ReceiptError::IngestRejected {
                status: status.as_u16(),
                message: bounded_message(&body),
            });
        }
        let ack: IngestAckBody =
            serde_json::from_slice(&body).map_err(|_| ReceiptError::InvalidAcknowledgement)?;
        match ack.outcome.as_str() {
            "applied" => Ok(IngestAck::Applied),
            "already_applied" => Ok(IngestAck::AlreadyApplied),
            "already_present" => Ok(IngestAck::AlreadyPresent),
            _ => Err(ReceiptError::InvalidAcknowledgement),
        }
    }
}

fn bounded_message(body: &[u8]) -> String {
    String::from_utf8_lossy(body)
        .chars()
        .take(200)
        .collect::<String>()
}
