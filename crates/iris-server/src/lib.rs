//! Iris HTTP server — exposes the unified messaging API over REST.
//!
//! This crate is a thin transport layer. All business logic lives in
//! iris-core and iris-providers. The server's routes are auto-generated
//! from the core API definition by iris-codegen.

pub mod app;
pub mod auth;
pub mod mcp;
pub mod ownership;
pub mod publication;
pub mod routes;
pub mod sse;
pub mod trusted_context;

mod cors;
mod replay_broker;

pub use app::{
    ForwardPollSettings, create_app, create_app_with_auth_settings, create_app_with_forward_poll,
    create_app_with_ingest, create_app_with_ingest_sse_and_api_token,
    create_app_with_ingest_sse_api_token_and_cors,
    create_app_with_ingest_sse_api_token_and_publication, create_app_with_sse,
};
pub use auth::{AuthModeSetting, AuthSettings, Operation, RequestAuth, ScopedAuthSettings};
pub use cors::parse_allowed_origins;
pub use publication::{IngestPublicationSettings, IngestPublisher};
pub use sse::SseSettings;
pub use trusted_context::{
    ForwardPollContextRejection, ResolvedPrincipal, TrustedContextConfig,
    extract_forward_poll_context, map_forward_poll_context_rejection, require_reader_principal,
};
