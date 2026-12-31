//! Bounded capacity, retention and retry policy for the COD-496 spool.

use chrono::{DateTime, Duration, Utc};

use crate::entry::TerminalCause;

/// Settled per-event normalized bound: 1 MiB.
pub const MAX_EVENT_BYTES: u64 = 1024 * 1024;

/// Settled entry-count bound.
pub const DEFAULT_MAX_ENTRIES: usize = 10_000;

/// Settled on-disk byte bound: 256 MiB.
pub const DEFAULT_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Settled acknowledged-entry retention: 7 days.
pub const DEFAULT_ACKNOWLEDGED_RETENTION_DAYS: i64 = 7;

/// Default bounded delivery attempts before a terminal state.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 8;

/// Default first retry delay.
pub const DEFAULT_BASE_DELAY_SECS: i64 = 1;

/// Default maximum exponential retry delay.
pub const DEFAULT_MAX_DELAY_SECS: i64 = 300;

/// Default upper bound applied to a server-supplied `Retry-After`.
pub const DEFAULT_RETRY_AFTER_CAP_SECS: i64 = 1800;

/// Capacity and retention limits for one spool root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolLimits {
    /// Largest accepted normalized batch, in bytes.
    pub max_event_bytes: u64,
    /// Largest number of live spool entries.
    pub max_entries: usize,
    /// Largest total on-disk footprint of records, entries and quarantine.
    pub max_bytes: u64,
    /// How long acknowledged entries are retained before pruning.
    pub acknowledged_retention: Duration,
}

impl Default for SpoolLimits {
    fn default() -> Self {
        Self {
            max_event_bytes: MAX_EVENT_BYTES,
            max_entries: DEFAULT_MAX_ENTRIES,
            max_bytes: DEFAULT_MAX_BYTES,
            acknowledged_retention: Duration::days(DEFAULT_ACKNOWLEDGED_RETENTION_DAYS),
        }
    }
}

impl SpoolLimits {
    /// Validate that every bound is usable.
    ///
    /// # Errors
    /// Returns a description of the first unusable bound.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_event_bytes == 0 {
            return Err("max_event_bytes must be at least 1".to_owned());
        }
        if self.max_entries == 0 {
            return Err("max_entries must be at least 1".to_owned());
        }
        if self.max_bytes == 0 {
            return Err("max_bytes must be at least 1".to_owned());
        }
        if self.acknowledged_retention <= Duration::zero() {
            return Err("acknowledged_retention must be positive".to_owned());
        }
        Ok(())
    }
}

/// Bounded retry policy for delivery attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts allowed before a retryable failure becomes terminal.
    pub max_attempts: u32,
    /// First backoff delay.
    pub base_delay: Duration,
    /// Cap on any single backoff delay.
    pub max_delay: Duration,
    /// Cap on a server-supplied `Retry-After` delay.
    pub retry_after_cap: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            base_delay: Duration::seconds(DEFAULT_BASE_DELAY_SECS),
            max_delay: Duration::seconds(DEFAULT_MAX_DELAY_SECS),
            retry_after_cap: Duration::seconds(DEFAULT_RETRY_AFTER_CAP_SECS),
        }
    }
}

impl RetryPolicy {
    /// Validate that the policy is usable.
    ///
    /// # Errors
    /// Returns a description of the first unusable bound.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_attempts == 0 {
            return Err("max_attempts must be at least 1".to_owned());
        }
        if self.base_delay <= Duration::zero() {
            return Err("base_delay must be positive".to_owned());
        }
        if self.max_delay < self.base_delay {
            return Err("max_delay must not be shorter than base_delay".to_owned());
        }
        if self.retry_after_cap < Duration::zero() {
            return Err("retry_after_cap must not be negative".to_owned());
        }
        Ok(())
    }
}

/// A content-free classification of one failed delivery attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptFailure {
    /// The request did not complete: transport error, timeout or dropped connection.
    Transport,
    /// The endpoint returned a non-success status.
    Http {
        /// HTTP status code.
        status: u16,
        /// Server-supplied `Retry-After` in whole seconds, when present and numeric.
        retry_after_secs: Option<u64>,
    },
    /// The endpoint returned a success status with an unusable body.
    InvalidAcknowledgement,
}

/// The policy decision for one failed attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryDecision {
    /// Retry no earlier than the given time.
    Retry {
        /// Earliest next attempt time.
        at: DateTime<Utc>,
    },
    /// Stop retrying and record this explicit terminal cause.
    Terminal {
        /// Terminal cause to record.
        cause: TerminalCause,
    },
}

impl RetryPolicy {
    /// Decide how to handle a failed attempt that increased the entry's attempt count.
    #[must_use]
    pub fn decide(
        &self,
        attempts_made: u32,
        failure: AttemptFailure,
        now: DateTime<Utc>,
    ) -> RetryDecision {
        match failure {
            AttemptFailure::Http {
                status,
                retry_after_secs,
            } => match status {
                401 | 403 => RetryDecision::Terminal {
                    cause: TerminalCause::AuthFailed { status },
                },
                409 => RetryDecision::Terminal {
                    cause: TerminalCause::ReplayConflict,
                },
                408 | 425 | 429 | 500..=599 => {
                    self.retry_or_exhaust(attempts_made, retry_after_secs, now)
                }
                _ => RetryDecision::Terminal {
                    cause: TerminalCause::InvalidRequest { status },
                },
            },
            AttemptFailure::Transport | AttemptFailure::InvalidAcknowledgement => {
                self.retry_or_exhaust(attempts_made, None, now)
            }
        }
    }

    fn retry_or_exhaust(
        &self,
        attempts_made: u32,
        retry_after_secs: Option<u64>,
        now: DateTime<Utc>,
    ) -> RetryDecision {
        if attempts_made >= self.max_attempts {
            return RetryDecision::Terminal {
                cause: TerminalCause::RetryExhausted,
            };
        }
        let delay = retry_after_secs.map_or_else(
            || self.backoff(attempts_made),
            |seconds| {
                let seconds = i64::try_from(seconds).unwrap_or(i64::MAX);
                Duration::seconds(seconds).min(self.retry_after_cap)
            },
        );
        RetryDecision::Retry { at: now + delay }
    }

    /// Bounded exponential backoff: `base * 2^(attempts_made - 1)`, capped.
    fn backoff(&self, attempts_made: u32) -> Duration {
        let shift = attempts_made.saturating_sub(1).min(31);
        let factor = 1_i64.checked_shl(shift).unwrap_or(i64::MAX);
        let millis = self
            .base_delay
            .num_milliseconds()
            .saturating_mul(factor)
            .min(self.max_delay.num_milliseconds());
        Duration::milliseconds(millis)
    }
}
