//! Iris code generation — now a thin configuration layer over
//! [hydra](https://github.com/TechGodHQ/hydra), `TechGodHQ`'s shared
//! projection layer.
//!
//! Iris keeps its `api/operations.yaml` contract and its committed
//! `generated/` artifacts. The definition model, validation, and surface
//! emitters moved to hydra after the server-less spike
//! (`docs/spikes/server-less.md`); this crate pins iris's per-project
//! generation knobs and re-exports the hydra API so existing imports keep
//! working.

pub use hydra_codegen::{
    DescribeConfig, GenerateConfig, GeneratedArtifacts, generate_all, verify_generated,
    write_generated,
};
pub use hydra_core::{
    ApiDefinition, Delivery, HttpMethod, Operation, Parameter, ParameterLocation, Surface,
    load_api_definition,
};

/// Hydra generation knobs for iris: generated HTTP handlers dispatch to the
/// server's shared operation executor with iris's application state.
#[must_use]
pub fn iris_generate_config() -> GenerateConfig {
    GenerateConfig {
        http_dispatch_fn: "super::execute_generated_operation".to_string(),
        http_state_type: "crate::app::AppState".to_string(),
        sse_binding_prefix: "super::".to_string(),
        http_raw_dispatch_fn: "super::execute_generated_raw_operation".to_string(),
        http_raw_response_dispatch_fn: "super::execute_generated_raw_response".to_string(),
        generator_name: "hydra (iris)".to_string(),
        ts_client_name: "IrisClient".to_string(),
        // Opt in to the generated describe surfaces (both read the same
        // compiled-in contract document): the `iris describe` CLI subcommand
        // and a read-only GET route at the static `/contract` path.
        describe: DescribeConfig {
            cli: true,
            http_path: Some("/contract".to_string()),
        },
    }
}
