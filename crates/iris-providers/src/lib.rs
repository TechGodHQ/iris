//! Iris message providers.
//!
//! Each module implements [`iris_core::MessageProvider`] for a specific
//! messaging source. Providers are independent — adding a new source is
//! just adding a new module here.

pub mod capture;
pub mod claude_hooks;
pub mod config;
pub mod email;
pub mod forward_poll;
pub mod herdr;
pub mod instagram;
pub mod live;
pub mod mock;
pub mod retained;
pub mod sms;
pub mod telegram;

pub use forward_poll::{ForwardPollError, ForwardPollService};
pub use live::{LiveQueryError, LiveQueryService, ThreadOwnerCache};
pub use retained::{RetainedQueryService, retained_error_json};
