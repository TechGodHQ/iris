//! Shared live provider-backed list composition.
//!
//! All generated list surfaces call this service so provider selection, merge,
//! sort, cursor and limit behavior are identical whether the caller is HTTP,
//! CLI or stdio MCP. Each surface keeps only its own input parsing and error
//! formatting. HTTP's historical behavior is the reference.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use iris_core::{Contact, IrisError, Message, MessageProvider, Thread, ThreadFilter};
use uuid::Uuid;

const DEFAULT_THREAD_PAGE_SIZE: u32 = 50;

/// Best-effort thread-owner cache used by the HTTP surface.
///
/// The cache is an optimization only: a miss falls back to the authoritative
/// owner scan, and a stale entry that no longer maps to a configured provider
/// also falls back to the scan.
pub trait ThreadOwnerCache: Send + Sync {
    /// Return the provider id last observed as the owner of `thread_id`.
    fn cached_owner(&self, thread_id: &str) -> Option<String>;

    /// Remember that `provider_id` returned `threads`.
    ///
    /// Implementations must also drop any bounded absence recorded for these
    /// ids: a listing that contains the id supersedes the negative entry.
    fn remember(&self, provider_id: &str, threads: &[Thread]);

    /// True when a recent scan proved no configured provider lists
    /// `thread_id` and that bounded absence has not expired yet.
    fn cached_absence(&self, _thread_id: &str) -> bool {
        false
    }

    /// Remember that no configured provider listed `thread_id` for a bounded
    /// period.
    ///
    /// Implementations must never downgrade a positive entry recorded by a
    /// listing: only a vacant slot or an existing bounded absence may be
    /// (re)written.
    fn remember_absence(&self, _thread_id: &str) {}
}

/// Typed errors from the shared live list service.
///
/// Surfaces map these to their own wire/exit formats; the variants carry the
/// exact values each surface names in its diagnostics.
#[derive(Debug)]
pub enum LiveQueryError {
    /// One provider failed while answering a read.
    Provider {
        /// The configured provider instance that failed.
        provider_id: String,
        /// The provider's original error.
        source: IrisError,
    },
    /// A `provider_instance` input did not match any configured provider.
    UnknownProviderInstance(String),
    /// No provider owns the requested thread.
    ThreadNotFound(String),
    /// A thread cursor could not be parsed.
    ThreadCursorInvalid(String),
    /// A compound thread cursor did not identify an item in the merged list.
    ThreadCursorNotFound(String),
    /// A contact cursor could not be parsed.
    ContactCursorInvalid(String),
    /// A contact cursor did not identify an item in the merged list.
    ContactCursorNotFound(String),
}

impl fmt::Display for LiveQueryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Provider {
                provider_id,
                source,
            } => write!(formatter, "provider '{provider_id}' failed: {source}"),
            Self::UnknownProviderInstance(provider_instance) => {
                write!(formatter, "unknown provider_instance '{provider_instance}'")
            }
            Self::ThreadNotFound(thread_id) => write!(formatter, "thread not found: {thread_id}"),
            Self::ThreadCursorInvalid(message) | Self::ContactCursorInvalid(message) => {
                formatter.write_str(message)
            }
            Self::ThreadCursorNotFound(cursor) => {
                write!(formatter, "thread cursor not found: {cursor}")
            }
            Self::ContactCursorNotFound(cursor) => {
                write!(formatter, "contact cursor not found: {cursor}")
            }
        }
    }
}

impl std::error::Error for LiveQueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Provider { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Provider-backed live list reads shared by every generated surface.
#[derive(Clone)]
pub struct LiveQueryService {
    providers: Vec<Arc<dyn MessageProvider>>,
}

impl LiveQueryService {
    /// Build the shared service over the configured providers, in order.
    #[must_use]
    pub fn new(providers: Vec<Arc<dyn MessageProvider>>) -> Self {
        Self { providers }
    }

    /// List threads across configured providers (or one named instance).
    ///
    /// Providers are read concurrently for an unscoped list. A cursor requests
    /// unbounded provider pages so the global sort can place timestamp ties
    /// before the cursor is applied, matching the HTTP reference behavior.
    pub async fn list_threads(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
        filter: &ThreadFilter,
        owner_cache: Option<&dyn ThreadOwnerCache>,
    ) -> Result<Vec<Thread>, LiveQueryError> {
        // A cursor needs every thread in the provider window so global
        // sorting and cursor matching can see beyond the first page. Without
        // a cursor, a caller that omits `limit` keeps the historical default
        // page size of 50 threads per provider.
        let fetch_limit = if cursor.is_some() {
            None
        } else {
            Some(limit.unwrap_or(DEFAULT_THREAD_PAGE_SIZE))
        };
        let mut threads = if let Some(provider_instance) = provider_instance {
            let provider = self.provider_by_instance(provider_instance)?;
            let threads = provider
                .list_threads(fetch_limit, filter)
                .await
                .map_err(|error| LiveQueryError::Provider {
                    provider_id: provider.id().to_owned(),
                    source: error,
                })?;
            if let Some(cache) = owner_cache {
                cache.remember(provider.id(), &threads);
            }
            threads
        } else {
            let mut threads = Vec::new();
            let filter = filter.clone();
            for (provider, items) in self
                .read_all(move |provider| {
                    let filter = filter.clone();
                    async move { provider.list_threads(fetch_limit, &filter).await }
                })
                .await?
            {
                if let Some(cache) = owner_cache {
                    cache.remember(provider.id(), &items);
                }
                threads.extend(items);
            }
            threads
        };
        threads.sort_by(|a, b| {
            b.last_message_at
                .cmp(&a.last_message_at)
                .then_with(|| a.source.cmp(&b.source))
                .then_with(|| a.id.cmp(&b.id))
        });
        if let Some(cursor) = cursor {
            threads = threads_after_cursor(threads, cursor)?;
        }
        truncate_limit(&mut threads, limit);
        Ok(threads)
    }

    /// List contacts across configured providers.
    ///
    /// Providers are read concurrently with no per-provider limit, matching
    /// the HTTP reference behavior; the shared sort, cursor and limit apply
    /// to the merged list.
    pub async fn list_contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Vec<Contact>, LiveQueryError> {
        let mut contacts = Vec::new();
        for (_, items) in self
            .read_all(|provider| async move { provider.list_contacts(None).await })
            .await?
        {
            contacts.extend(items);
        }
        contacts.sort_by(|a, b| {
            a.display_name
                .cmp(&b.display_name)
                .then_with(|| a.source.cmp(&b.source))
                .then_with(|| a.source_id.cmp(&b.source_id))
                .then_with(|| a.id.cmp(&b.id))
        });
        if let Some(cursor) = cursor {
            contacts = contacts_after_cursor(contacts, cursor)?;
        }
        truncate_limit(&mut contacts, limit);
        Ok(contacts)
    }

    /// Resolve the provider that owns `thread_id`.
    ///
    /// This is the single ownership-discovery implementation shared by the
    /// HTTP send path and [`LiveQueryService::list_messages`]. A cached owner
    /// answers without provider I/O, and a cached bounded absence answers
    /// [`LiveQueryError::ThreadNotFound`] without provider I/O. Otherwise one
    /// `list_threads` task per provider is spawned at once, the same fan-out
    /// [`Self::read_all`] uses for listings; completed results are taken in
    /// provider order, so the first configured provider that lists the thread
    /// wins exactly as the previous serial scan did, and the remaining probes
    /// are aborted instead of awaited once a provider matches or fails.
    pub async fn resolve_thread_owner(
        &self,
        thread_id: &str,
        owner_cache: Option<&dyn ThreadOwnerCache>,
    ) -> Result<Arc<dyn MessageProvider>, LiveQueryError> {
        if let Some(cache) = owner_cache {
            if let Some(provider_id) = cache.cached_owner(thread_id)
                && let Some(provider) = self
                    .providers
                    .iter()
                    .find(|provider| provider.id() == provider_id)
            {
                return Ok(Arc::clone(provider));
            }
            if cache.cached_absence(thread_id) {
                return Err(LiveQueryError::ThreadNotFound(thread_id.to_owned()));
            }
        }
        let mut probes: Vec<_> = self
            .providers
            .iter()
            .map(|provider| {
                let provider = Arc::clone(provider);
                tokio::spawn(
                    async move { provider.list_threads(None, &ThreadFilter::default()).await },
                )
            })
            .collect();
        for index in 0..probes.len() {
            let outcome = {
                let probe = &mut probes[index];
                probe.await.unwrap_or_else(|error| {
                    Err(IrisError::Provider {
                        provider: self.providers[index].id().to_owned(),
                        message: format!("provider task failed: {error}"),
                    })
                })
            };
            match outcome {
                Ok(threads) => {
                    let provider = Arc::clone(&self.providers[index]);
                    if let Some(cache) = owner_cache {
                        cache.remember(provider.id(), &threads);
                    }
                    if threads
                        .iter()
                        .any(|thread| thread.id.to_string() == thread_id)
                    {
                        abort_probes(&probes[index + 1..]);
                        return Ok(provider);
                    }
                }
                Err(source) => {
                    abort_probes(&probes[index + 1..]);
                    return Err(LiveQueryError::Provider {
                        provider_id: self.providers[index].id().to_owned(),
                        source,
                    });
                }
            }
        }
        if let Some(cache) = owner_cache {
            cache.remember_absence(thread_id);
        }
        Err(LiveQueryError::ThreadNotFound(thread_id.to_owned()))
    }

    /// List messages in a thread, resolving the owning provider first.
    ///
    /// A `provider_instance` input is an explicit read directive: the named
    /// instance is used as-is, the thread must be one it lists, and the owner
    /// cache is neither consulted nor updated. Without it, ownership discovery
    /// (with the best-effort cache) is unchanged.
    pub async fn list_messages(
        &self,
        thread_id: &str,
        before: Option<DateTime<Utc>>,
        limit: Option<u32>,
        provider_instance: Option<&str>,
        owner_cache: Option<&dyn ThreadOwnerCache>,
    ) -> Result<Vec<Message>, LiveQueryError> {
        let provider = if let Some(provider_instance) = provider_instance {
            let provider = self.provider_by_instance(provider_instance)?;
            let threads = provider
                .list_threads(None, &ThreadFilter::default())
                .await
                .map_err(|error| LiveQueryError::Provider {
                    provider_id: provider.id().to_owned(),
                    source: error,
                })?;
            if !threads
                .iter()
                .any(|thread| thread.id.to_string() == thread_id)
            {
                return Err(LiveQueryError::ThreadNotFound(thread_id.to_owned()));
            }
            provider
        } else {
            self.resolve_thread_owner(thread_id, owner_cache).await?
        };
        let mut messages = provider
            .list_messages(thread_id, before, limit)
            .await
            .map_err(|error| LiveQueryError::Provider {
                provider_id: provider.id().to_owned(),
                source: error,
            })?;
        messages.sort_by(|a, b| a.timestamp.cmp(&b.timestamp).then_with(|| a.id.cmp(&b.id)));
        truncate_limit(&mut messages, limit);
        Ok(messages)
    }

    fn provider_by_instance(
        &self,
        provider_instance: &str,
    ) -> Result<Arc<dyn MessageProvider>, LiveQueryError> {
        self.providers
            .iter()
            .find(|provider| provider.id() == provider_instance)
            .map(Arc::clone)
            .ok_or_else(|| LiveQueryError::UnknownProviderInstance(provider_instance.to_owned()))
    }

    /// Run one read against every provider concurrently and return results in
    /// provider order. The first failing provider in that order decides the
    /// error, while every task is still joined before returning.
    async fn read_all<T, F, Fut>(
        &self,
        read: F,
    ) -> Result<Vec<(Arc<dyn MessageProvider>, Vec<T>)>, LiveQueryError>
    where
        T: Send + 'static,
        F: Fn(Arc<dyn MessageProvider>) -> Fut,
        Fut: Future<Output = iris_core::Result<Vec<T>>> + Send + 'static,
    {
        let tasks: Vec<_> = self
            .providers
            .iter()
            .map(|provider| {
                let provider = Arc::clone(provider);
                (Arc::clone(&provider), tokio::spawn(read(provider)))
            })
            .collect();
        let mut results = Vec::with_capacity(tasks.len());
        let mut first_error = None;
        for (provider, task) in tasks {
            let outcome = task.await.unwrap_or_else(|error| {
                Err(IrisError::Provider {
                    provider: provider.id().to_owned(),
                    message: format!("provider task failed: {error}"),
                })
            });
            match outcome {
                Ok(items) => results.push((provider, items)),
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(LiveQueryError::Provider {
                            provider_id: provider.id().to_owned(),
                            source: error,
                        });
                    }
                }
            }
        }
        first_error.map_or_else(|| Ok(results), Err)
    }
}

/// Abort provider probes that are no longer needed once ownership has been
/// decided, so a match never waits for slower remaining providers.
fn abort_probes<T>(probes: &[tokio::task::JoinHandle<T>]) {
    for probe in probes {
        probe.abort();
    }
}

fn truncate_limit<T>(items: &mut Vec<T>, limit: Option<u32>) {
    if let Some(limit) = limit {
        items.truncate(limit as usize);
    }
}

fn contacts_after_cursor(
    contacts: Vec<Contact>,
    cursor: &str,
) -> Result<Vec<Contact>, LiveQueryError> {
    let cursor = Uuid::parse_str(cursor)
        .map_err(|error| LiveQueryError::ContactCursorInvalid(error.to_string()))?;
    let Some(index) = contacts.iter().position(|contact| contact.id == cursor) else {
        return Err(LiveQueryError::ContactCursorNotFound(cursor.to_string()));
    };
    Ok(contacts.into_iter().skip(index + 1).collect())
}

enum ThreadCursor {
    Bare(DateTime<Utc>),
    Compound {
        timestamp: DateTime<Utc>,
        source: String,
        id: Uuid,
    },
}

fn threads_after_cursor(threads: Vec<Thread>, cursor: &str) -> Result<Vec<Thread>, LiveQueryError> {
    match parse_thread_cursor(cursor)? {
        ThreadCursor::Bare(timestamp) => Ok(threads
            .into_iter()
            .filter(|thread| thread.last_message_at < timestamp)
            .collect()),
        ThreadCursor::Compound {
            timestamp,
            source,
            id,
        } => {
            let Some(index) = threads.iter().position(|thread| {
                thread.last_message_at == timestamp && thread.source == source && thread.id == id
            }) else {
                return Err(LiveQueryError::ThreadCursorNotFound(cursor.to_owned()));
            };
            Ok(threads.into_iter().skip(index + 1).collect())
        }
    }
}

fn parse_thread_cursor(cursor: &str) -> Result<ThreadCursor, LiveQueryError> {
    let parts: Vec<_> = cursor.split('|').collect();
    match parts.as_slice() {
        [timestamp] => Ok(ThreadCursor::Bare(
            DateTime::parse_from_rfc3339(timestamp)
                .map(|timestamp| timestamp.with_timezone(&Utc))
                .map_err(|error| LiveQueryError::ThreadCursorInvalid(error.to_string()))?,
        )),
        [timestamp, source, id] => {
            let timestamp = DateTime::parse_from_rfc3339(timestamp)
                .map(|timestamp| timestamp.with_timezone(&Utc))
                .map_err(|error| LiveQueryError::ThreadCursorInvalid(error.to_string()))?;
            let id = Uuid::parse_str(id)
                .map_err(|error| LiveQueryError::ThreadCursorInvalid(error.to_string()))?;
            Ok(ThreadCursor::Compound {
                timestamp,
                source: (*source).to_owned(),
                id,
            })
        }
        _ => Err(LiveQueryError::ThreadCursorInvalid(
            "thread cursor must be RFC3339 or '<RFC3339>|<source>|<uuid>'".to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use chrono::TimeZone;
    use iris_core::{MessageKind, OutboundMessage, ProviderMetadata, ThreadFilter};
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Debug, Default)]
    struct StaticProvider {
        instance_id: String,
        threads: Vec<Thread>,
        contacts: Vec<Contact>,
        messages: Vec<Message>,
        fail: Option<&'static str>,
    }

    #[async_trait]
    impl MessageProvider for StaticProvider {
        fn metadata(&self) -> &ProviderMetadata {
            static METADATA: ProviderMetadata = ProviderMetadata {
                id: "static",
                name: "Static",
                capabilities: &[
                    iris_core::ProviderCapability::ListThreads,
                    iris_core::ProviderCapability::ListContacts,
                    iris_core::ProviderCapability::ListMessages,
                ],
            };
            &METADATA
        }

        fn id(&self) -> &str {
            &self.instance_id
        }

        async fn list_threads(
            &self,
            limit: Option<u32>,
            filter: &ThreadFilter,
        ) -> iris_core::Result<Vec<Thread>> {
            if self.fail == Some("list_threads") {
                return Err(IrisError::Provider {
                    provider: self.instance_id.clone(),
                    message: "failed".to_owned(),
                });
            }
            let mut threads: Vec<_> = self
                .threads
                .iter()
                .filter(|thread| filter.matches_thread(thread))
                .cloned()
                .collect();
            threads.sort_by_key(|thread| std::cmp::Reverse(thread.last_message_at));
            truncate_limit(&mut threads, limit);
            Ok(threads)
        }

        async fn list_messages(
            &self,
            thread_id: &str,
            before: Option<DateTime<Utc>>,
            limit: Option<u32>,
        ) -> iris_core::Result<Vec<Message>> {
            if self.fail == Some("list_messages") {
                return Err(IrisError::Provider {
                    provider: self.instance_id.clone(),
                    message: "failed".to_owned(),
                });
            }
            let mut messages: Vec<_> = self
                .messages
                .iter()
                .filter(|message| message.thread_id.to_string() == thread_id)
                .filter(|message| before.is_none_or(|before| message.timestamp < before))
                .cloned()
                .collect();
            truncate_limit(&mut messages, limit);
            Ok(messages)
        }

        async fn list_contacts(&self, limit: Option<u32>) -> iris_core::Result<Vec<Contact>> {
            if self.fail == Some("list_contacts") {
                return Err(IrisError::Provider {
                    provider: self.instance_id.clone(),
                    message: "failed".to_owned(),
                });
            }
            let mut contacts = self.contacts.clone();
            truncate_limit(&mut contacts, limit);
            Ok(contacts)
        }

        async fn send_message(
            &self,
            _thread_id: &str,
            _message: &OutboundMessage,
        ) -> iris_core::Result<Message> {
            Err(IrisError::UnsupportedCapability {
                provider: self.instance_id.clone(),
                capability: "SendMessages".to_owned(),
            })
        }
    }

    fn at(day: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 7, day, 12, 0, 0).unwrap()
    }

    fn thread(id: Uuid, source: &str, day: u32) -> Thread {
        Thread {
            id,
            source: source.to_owned(),
            provider_instance: None,
            source_id: format!("{source}-{id}"),
            title: None,
            participants: Vec::new(),
            last_message_at: at(day),
            unread_count: None,
            metadata: serde_json::Value::Null,
        }
    }

    fn contact(id: Uuid, source: &str, name: &str) -> Contact {
        Contact {
            id,
            source: source.to_owned(),
            provider_instance: None,
            source_id: name.to_owned(),
            display_name: Some(name.to_owned()),
            avatar_url: None,
            metadata: serde_json::Value::Null,
        }
    }

    fn message(id: Uuid, thread_id: Uuid, source: &str, day: u32, body: &str) -> Message {
        Message {
            id,
            thread_id,
            source: source.to_owned(),
            source_id: id.to_string(),
            sender: contact(Uuid::new_v4(), source, "Sender"),
            kind: MessageKind::Text,
            body: body.to_owned(),
            attachments: Vec::new(),
            timestamp: at(day),
            is_outbound: false,
            metadata: serde_json::Value::Null,
        }
    }

    fn providers(providers: Vec<StaticProvider>) -> Vec<Arc<dyn MessageProvider>> {
        providers
            .into_iter()
            .map(|provider| Arc::new(provider) as Arc<dyn MessageProvider>)
            .collect()
    }

    #[tokio::test]
    async fn threads_merge_sort_cursor_and_limit() {
        let a1 = Uuid::new_v4();
        let a2 = Uuid::new_v4();
        let b1 = Uuid::new_v4();
        let service = LiveQueryService::new(providers(vec![
            StaticProvider {
                instance_id: "a".to_owned(),
                threads: vec![thread(a1, "email", 16), thread(a2, "email", 12)],
                ..StaticProvider::default()
            },
            StaticProvider {
                instance_id: "b".to_owned(),
                threads: vec![thread(b1, "sms", 14)],
                ..StaticProvider::default()
            },
        ]));

        let all = service
            .list_threads(None, None, None, &ThreadFilter::default(), None)
            .await
            .unwrap();
        assert_eq!(
            all.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![a1, b1, a2]
        );

        let first = format!("2026-07-16T12:00:00Z|email|{a1}");
        let page = service
            .list_threads(None, Some(&first), None, &ThreadFilter::default(), None)
            .await
            .unwrap();
        assert_eq!(
            page.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![b1, a2]
        );

        let limited = service
            .list_threads(Some(2), None, None, &ThreadFilter::default(), None)
            .await
            .unwrap();
        assert_eq!(limited.len(), 2);
    }

    #[tokio::test]
    async fn query_filter_pages_each_match_once() {
        let mut threads = Vec::new();
        for index in 0..30_u32 {
            let mut thread = thread(Uuid::new_v4(), "email", index + 1);
            thread.title = Some(format!("alpha {index:02}"));
            threads.push(thread);
        }
        for index in 0..30_u32 {
            let mut thread = thread(Uuid::new_v4(), "email", index + 1);
            thread.title = Some(format!("beta {index:02}"));
            threads.push(thread);
        }
        let service = LiveQueryService::new(providers(vec![StaticProvider {
            instance_id: "email".to_owned(),
            threads,
            ..StaticProvider::default()
        }]));
        let filter = ThreadFilter {
            query: Some("alpha".into()),
            ..Default::default()
        };

        let first = service
            .list_threads(Some(20), None, None, &filter, None)
            .await
            .unwrap();
        assert_eq!(first.len(), 20);
        assert!(first.iter().all(|thread| {
            thread
                .title
                .as_deref()
                .is_some_and(|title| title.starts_with("alpha"))
        }));

        let last = first.last().expect("first page has a last item");
        let cursor = format!(
            "{}|{}|{}",
            last.last_message_at
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            last.source,
            last.id
        );
        let second = service
            .list_threads(Some(20), Some(&cursor), None, &filter, None)
            .await
            .unwrap();
        assert_eq!(second.len(), 10);
        let first_ids: std::collections::BTreeSet<_> =
            first.iter().map(|thread| thread.id).collect();
        assert!(
            second.iter().all(|thread| !first_ids.contains(&thread.id)),
            "paging must not repeat a match"
        );

        let unfiltered = service
            .list_threads(None, None, None, &ThreadFilter::default(), None)
            .await
            .unwrap();
        assert_eq!(
            unfiltered.len(),
            50,
            "omitting limit keeps the 50-thread default"
        );
    }

    #[tokio::test]
    async fn contacts_merge_sort_cursor_and_limit() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        let service = LiveQueryService::new(providers(vec![
            StaticProvider {
                instance_id: "a".to_owned(),
                contacts: vec![contact(c, "email", "Zed"), contact(a, "email", "Ada")],
                ..StaticProvider::default()
            },
            StaticProvider {
                instance_id: "b".to_owned(),
                contacts: vec![contact(b, "sms", "Mina")],
                ..StaticProvider::default()
            },
        ]));

        let all = service.list_contacts(None, None).await.unwrap();
        assert_eq!(
            all.iter().map(|contact| contact.id).collect::<Vec<_>>(),
            vec![a, b, c]
        );
        let page = service
            .list_contacts(None, Some(&a.to_string()))
            .await
            .unwrap();
        assert_eq!(
            page.iter().map(|contact| contact.id).collect::<Vec<_>>(),
            vec![b, c]
        );
        assert_eq!(service.list_contacts(Some(1), None).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn messages_resolve_the_owner_and_sort() {
        let owner_thread = Uuid::new_v4();
        let other_thread = Uuid::new_v4();
        let message_late = Uuid::new_v4();
        let message_early = Uuid::new_v4();
        let service = LiveQueryService::new(providers(vec![
            StaticProvider {
                instance_id: "a".to_owned(),
                threads: vec![thread(other_thread, "email", 17)],
                ..StaticProvider::default()
            },
            StaticProvider {
                instance_id: "b".to_owned(),
                threads: vec![thread(owner_thread, "email", 16)],
                messages: vec![
                    message(message_late, owner_thread, "email", 16, "late"),
                    message(message_early, owner_thread, "email", 15, "early"),
                ],
                ..StaticProvider::default()
            },
        ]));

        let messages = service
            .list_messages(&owner_thread.to_string(), None, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            messages
                .iter()
                .map(|message| message.id)
                .collect::<Vec<_>>(),
            vec![message_early, message_late]
        );
    }

    #[tokio::test]
    async fn unknown_instance_and_missing_thread_are_typed_errors() {
        let service = LiveQueryService::new(providers(vec![StaticProvider {
            instance_id: "a".to_owned(),
            ..StaticProvider::default()
        }]));
        assert!(matches!(
            service.list_threads(None, None, Some("missing"), &ThreadFilter::default(), None).await,
            Err(LiveQueryError::UnknownProviderInstance(instance)) if instance == "missing"
        ));
        assert!(matches!(
            service.list_messages("missing", None, None, None, None).await,
            Err(LiveQueryError::ThreadNotFound(thread_id)) if thread_id == "missing"
        ));
    }

    #[test]
    fn cursors_report_the_surface_messages() {
        assert!(matches!(
            parse_thread_cursor("not-a-cursor|x"),
            Err(LiveQueryError::ThreadCursorInvalid(message))
                if message.contains("thread cursor must be RFC3339")
        ));
        assert!(matches!(
            parse_thread_cursor("not-a-timestamp"),
            Err(LiveQueryError::ThreadCursorInvalid(_))
        ));
        assert!(matches!(
            contacts_after_cursor(Vec::new(), "not-a-uuid"),
            Err(LiveQueryError::ContactCursorInvalid(_))
        ));
        assert!(matches!(
            contacts_after_cursor(Vec::new(), &Uuid::new_v4().to_string()),
            Err(LiveQueryError::ContactCursorNotFound(_))
        ));
    }

    #[tokio::test]
    async fn first_failing_provider_in_order_decides_the_error() {
        let service = LiveQueryService::new(providers(vec![
            StaticProvider {
                instance_id: "first".to_owned(),
                fail: Some("list_threads"),
                ..StaticProvider::default()
            },
            StaticProvider {
                instance_id: "second".to_owned(),
                fail: Some("list_threads"),
                ..StaticProvider::default()
            },
        ]));
        let error = service
            .list_threads(None, None, None, &ThreadFilter::default(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, LiveQueryError::Provider { provider_id, .. } if provider_id == "first"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn owner_cache_short_circuits_the_thread_scan() {
        #[derive(Default)]
        struct Cache(Mutex<BTreeMap<String, String>>);
        impl ThreadOwnerCache for Cache {
            fn cached_owner(&self, thread_id: &str) -> Option<String> {
                self.0.lock().unwrap().get(thread_id).cloned()
            }
            fn remember(&self, provider_id: &str, threads: &[Thread]) {
                let mut owners = self.0.lock().unwrap();
                for thread in threads {
                    owners.insert(thread.id.to_string(), provider_id.to_owned());
                }
            }
        }

        let thread_id = Uuid::new_v4();
        let cache = Cache::default();
        let service = LiveQueryService::new(providers(vec![StaticProvider {
            instance_id: "a".to_owned(),
            threads: vec![thread(thread_id, "email", 16)],
            messages: vec![message(Uuid::new_v4(), thread_id, "email", 16, "body")],
            ..StaticProvider::default()
        }]));
        let messages = service
            .list_messages(&thread_id.to_string(), None, None, None, Some(&cache))
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(
            cache.cached_owner(&thread_id.to_string()),
            Some("a".to_owned())
        );
    }

    #[tokio::test]
    async fn scoped_message_reads_use_the_named_instance_only() {
        #[derive(Default)]
        struct Cache(Mutex<BTreeMap<String, String>>);
        impl ThreadOwnerCache for Cache {
            fn cached_owner(&self, thread_id: &str) -> Option<String> {
                self.0.lock().unwrap().get(thread_id).cloned()
            }
            fn remember(&self, provider_id: &str, threads: &[Thread]) {
                let mut owners = self.0.lock().unwrap();
                for thread in threads {
                    owners.insert(thread.id.to_string(), provider_id.to_owned());
                }
            }
        }

        let thread_id = Uuid::new_v4();
        let cache = Cache::default();
        let service = LiveQueryService::new(providers(vec![
            StaticProvider {
                instance_id: "a".to_owned(),
                threads: vec![thread(thread_id, "email", 16)],
                messages: vec![message(Uuid::new_v4(), thread_id, "email", 16, "from-a")],
                ..StaticProvider::default()
            },
            StaticProvider {
                instance_id: "b".to_owned(),
                threads: vec![thread(thread_id, "email", 16)],
                messages: vec![message(Uuid::new_v4(), thread_id, "email", 16, "from-b")],
                ..StaticProvider::default()
            },
        ]));
        let from_b = service
            .list_messages(&thread_id.to_string(), None, None, Some("b"), Some(&cache))
            .await
            .unwrap();
        assert_eq!(from_b[0].body, "from-b");
        let from_a = service
            .list_messages(&thread_id.to_string(), None, None, Some("a"), Some(&cache))
            .await
            .unwrap();
        assert_eq!(from_a[0].body, "from-a");
        assert_eq!(
            cache.cached_owner(&thread_id.to_string()),
            None,
            "a scoped read must not write the owner cache"
        );
        assert!(matches!(
            service
                .list_messages(&thread_id.to_string(), None, None, Some("missing"), Some(&cache))
                .await,
            Err(LiveQueryError::UnknownProviderInstance(instance)) if instance == "missing"
        ));
        let absent = Uuid::new_v4();
        assert!(matches!(
            service
                .list_messages(&absent.to_string(), None, None, Some("a"), Some(&cache))
                .await,
            Err(LiveQueryError::ThreadNotFound(thread_id)) if thread_id == absent.to_string()
        ));
    }
}
