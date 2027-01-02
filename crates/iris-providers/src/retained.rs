//! Shared retained-history query composition.
//!
//! All generated surfaces call this service so page validation, limit defaults,
//! thread-owner resolution and result typing are identical whether the caller
//! is HTTP, CLI or MCP. The service has no message provider and therefore no
//! path to upstream I/O.

use std::collections::BTreeSet;
use std::sync::Arc;

use iris_core::{
    Contact, DEFAULT_RETAINED_ACCESS_SCOPE, IngestedInboxReader, IrisError, Message, Result,
    RetainedError, RetainedOperation, RetainedPage, RetainedQuery, RetainedQueryResult, Thread,
};
use uuid::Uuid;

/// Shared, provider-free retained-history query service.
#[derive(Debug, Clone)]
pub struct RetainedQueryService {
    reader: Arc<dyn IngestedInboxReader>,
}

impl RetainedQueryService {
    /// Build the shared query service over one configured durable reader.
    #[must_use]
    pub fn new(reader: Arc<dyn IngestedInboxReader>) -> Self {
        Self { reader }
    }

    /// Read one messages page from the durable retained store.
    pub async fn list_messages(
        &self,
        thread_id: &str,
        limit: Option<u32>,
        cursor: Option<String>,
    ) -> Result<RetainedPage<Message>> {
        self.list_messages_scoped(thread_id, limit, cursor, None)
            .await
    }

    /// Read one messages page restricted to the caller's permitted instances.
    pub async fn list_messages_scoped(
        &self,
        thread_id: &str,
        limit: Option<u32>,
        cursor: Option<String>,
        allowed_provider_instances: Option<&BTreeSet<String>>,
    ) -> Result<RetainedPage<Message>> {
        let thread_id = Uuid::parse_str(thread_id).map_err(|error| {
            RetainedError::QueryInvalid(format!("thread_id is not a UUID: {error}"))
        })?;
        let query = query(
            RetainedOperation::Messages { thread_id },
            limit,
            cursor,
            allowed_provider_instances,
        )?;
        match self.reader.retained_page(query).await? {
            RetainedQueryResult::Messages(page) => Ok(page),
            _ => Err(RetainedError::StoreUnavailable(
                "retained reader returned a mismatched collection".to_owned(),
            )
            .into()),
        }
    }

    /// Read one threads page from the durable retained store.
    pub async fn list_threads(
        &self,
        limit: Option<u32>,
        cursor: Option<String>,
    ) -> Result<RetainedPage<Thread>> {
        self.list_threads_scoped(limit, cursor, None).await
    }

    /// Read one threads page restricted to the caller's permitted instances.
    pub async fn list_threads_scoped(
        &self,
        limit: Option<u32>,
        cursor: Option<String>,
        allowed_provider_instances: Option<&BTreeSet<String>>,
    ) -> Result<RetainedPage<Thread>> {
        let query = query(
            RetainedOperation::Threads,
            limit,
            cursor,
            allowed_provider_instances,
        )?;
        match self.reader.retained_page(query).await? {
            RetainedQueryResult::Threads(page) => Ok(page),
            _ => Err(RetainedError::StoreUnavailable(
                "retained reader returned a mismatched collection".to_owned(),
            )
            .into()),
        }
    }

    /// Read one contacts page from the durable retained store.
    pub async fn list_contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<String>,
    ) -> Result<RetainedPage<Contact>> {
        self.list_contacts_scoped(limit, cursor, None).await
    }

    /// Read one contacts page restricted to the caller's permitted instances.
    pub async fn list_contacts_scoped(
        &self,
        limit: Option<u32>,
        cursor: Option<String>,
        allowed_provider_instances: Option<&BTreeSet<String>>,
    ) -> Result<RetainedPage<Contact>> {
        let query = query(
            RetainedOperation::Contacts,
            limit,
            cursor,
            allowed_provider_instances,
        )?;
        match self.reader.retained_page(query).await? {
            RetainedQueryResult::Contacts(page) => Ok(page),
            _ => Err(RetainedError::StoreUnavailable(
                "retained reader returned a mismatched collection".to_owned(),
            )
            .into()),
        }
    }
}

fn query(
    operation: RetainedOperation,
    limit: Option<u32>,
    cursor: Option<String>,
    allowed_provider_instances: Option<&BTreeSet<String>>,
) -> Result<RetainedQuery> {
    let limit = RetainedQuery::normalize_limit(limit)?;
    if cursor.as_deref().is_some_and(str::is_empty) {
        return Err(RetainedError::CursorInvalid("cursor is empty".to_owned()).into());
    }
    Ok(RetainedQuery {
        operation,
        limit,
        cursor,
        access_scope: DEFAULT_RETAINED_ACCESS_SCOPE.to_owned(),
        allowed_provider_instances: allowed_provider_instances.cloned(),
    })
}

/// Map a retained error to a bounded machine-readable JSON value for CLI/MCP.
#[must_use]
pub fn retained_error_json(error: &IrisError) -> serde_json::Value {
    match error {
        IrisError::Retained(error) => serde_json::json!({
            "error": error.code(),
            "message": error.to_string(),
        }),
        IrisError::RetainedThreadNotFound(thread_id) => serde_json::json!({
            "error": "retained_thread_not_found",
            "message": "retained thread not found",
            "thread_id": thread_id,
        }),
        other => serde_json::json!({
            "error": "retained_store_unavailable",
            "message": other.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use chrono::Utc;
    use iris_core::{
        CoverageStatus, CoverageSummary, RETAINED_HISTORY_SCHEMA_VERSION, RetainedPage,
        RetainedQuery, RetainedQueryResult, SnapshotMetadata,
    };

    use super::*;

    #[derive(Debug)]
    struct CountingReader {
        calls: AtomicUsize,
        last_query: Mutex<Option<RetainedQuery>>,
    }

    #[async_trait]
    impl IngestedInboxReader for CountingReader {
        async fn retained_page(&self, query: RetainedQuery) -> Result<RetainedQueryResult> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let operation = query.operation;
            *self.last_query.lock().unwrap() = Some(query);
            let snapshot = SnapshotMetadata {
                schema_version: RETAINED_HISTORY_SCHEMA_VERSION.to_owned(),
                commit_generation: 1,
                captured_at: Utc::now(),
            };
            let coverage = CoverageSummary {
                status: CoverageStatus::NotAcquired,
                as_of_generation: 1,
                oldest_available_at: None,
                newest_available_at: None,
                attachment_content: iris_core::AttachmentContentStatus::NotApplicable,
                reason: Some("not_yet_synchronized".to_owned()),
            };
            Ok(match operation {
                RetainedOperation::Messages { .. } => RetainedQueryResult::Messages(RetainedPage {
                    items: vec![],
                    next_cursor: None,
                    snapshot,
                    coverage,
                }),
                RetainedOperation::Threads => RetainedQueryResult::Threads(RetainedPage {
                    items: vec![],
                    next_cursor: None,
                    snapshot,
                    coverage,
                }),
                RetainedOperation::Contacts => RetainedQueryResult::Contacts(RetainedPage {
                    items: vec![],
                    next_cursor: None,
                    snapshot,
                    coverage,
                }),
            })
        }
    }

    #[tokio::test]
    async fn rejects_invalid_limits_and_malformed_thread_ids_without_reading() {
        let reader = Arc::new(CountingReader {
            calls: AtomicUsize::new(0),
            last_query: Mutex::new(None),
        });
        let service = RetainedQueryService::new(reader.clone());
        assert!(
            service
                .list_threads(Some(0), None)
                .await
                .unwrap_err()
                .to_string()
                .contains("limit")
        );
        assert!(
            service
                .list_messages("not-a-uuid", None, None)
                .await
                .unwrap_err()
                .to_string()
                .contains("thread_id")
        );
        assert_eq!(reader.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn default_limit_and_missing_cursor_are_explicit() {
        let reader = Arc::new(CountingReader {
            calls: AtomicUsize::new(0),
            last_query: Mutex::new(None),
        });
        let service = RetainedQueryService::new(reader.clone());
        service.list_threads(None, None).await.unwrap();
        let query = reader.last_query.lock().unwrap().clone().unwrap();
        assert_eq!(query.limit, 50);
        assert_eq!(query.cursor, None);
        assert_eq!(query.access_scope, DEFAULT_RETAINED_ACCESS_SCOPE);
    }
}
