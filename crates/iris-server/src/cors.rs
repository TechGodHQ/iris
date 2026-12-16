//! CORS allowlist parsing and layer construction for the public HTTP surface.

use axum::http::{HeaderValue, Method, Uri, header};
use tower_http::cors::{AllowOrigin, CorsLayer};

/// Parse a comma-separated list of exact browser origins.
///
/// Blank entries are ignored, so an empty or whitespace-only value yields an
/// empty allowlist. Each entry must be an absolute `http`/`https` origin with
/// no path, query or fragment; the wildcard `*` is rejected because this
/// contract is an exact allowlist and never enables credentials mode.
///
/// # Errors
/// Returns a descriptive message when an entry is not an exact origin.
pub fn parse_allowed_origins(raw: &str) -> Result<Vec<HeaderValue>, String> {
    raw.split(',')
        .map(str::trim)
        .filter(|origin| !origin.is_empty())
        .map(|origin| {
            if origin == "*" {
                return Err(
                    "IRIS_CORS_ALLOWED_ORIGINS must list exact origins; `*` is not allowed"
                        .to_string(),
                );
            }
            let uri: Uri = origin.parse().map_err(|error| {
                format!("IRIS_CORS_ALLOWED_ORIGINS contains an invalid origin `{origin}`: {error}")
            })?;
            if !matches!(uri.scheme_str(), Some("http" | "https"))
                || uri.authority().is_none()
                || !matches!(uri.path(), "" | "/")
                || uri.query().is_some()
            {
                return Err(format!(
                    "IRIS_CORS_ALLOWED_ORIGINS must list absolute origins without paths or queries; got `{origin}`"
                ));
            }
            HeaderValue::from_str(origin).map_err(|error| {
                format!("IRIS_CORS_ALLOWED_ORIGINS contains an invalid origin `{origin}`: {error}")
            })
        })
        .collect()
}

/// Build the exact-origin CORS layer.
///
/// Methods are limited to GET, POST and OPTIONS, request headers to
/// Authorization and Content-Type, and credentials mode is left disabled.
/// Preflight responses are answered by this layer before authentication; the
/// router applies an outer hook to correct tower-http's default 200 status to
/// the contracted 204.
pub fn layer(allowed_origins: Vec<HeaderValue>) -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::list(allowed_origins))
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_exact_origins_and_trims_whitespace() {
        let origins =
            parse_allowed_origins(" https://app.example.com , https://admin.example.com , ")
                .expect("valid allowlist");
        assert_eq!(
            origins,
            vec![
                HeaderValue::from_static("https://app.example.com"),
                HeaderValue::from_static("https://admin.example.com"),
            ]
        );
    }

    #[test]
    fn empty_or_blank_value_yields_no_origins() {
        assert_eq!(
            parse_allowed_origins("").expect("empty allowlist"),
            Vec::<HeaderValue>::new()
        );
        assert_eq!(
            parse_allowed_origins("   ,  ").expect("blank allowlist"),
            Vec::<HeaderValue>::new()
        );
    }

    #[test]
    fn rejects_wildcard_and_non_origin_values() {
        let wildcard = parse_allowed_origins("https://app.example.com,*").unwrap_err();
        assert!(wildcard.contains("`*` is not allowed"), "{wildcard}");

        let invalid = parse_allowed_origins("not an origin").unwrap_err();
        assert!(invalid.contains("invalid origin"), "{invalid}");

        let path = parse_allowed_origins("https://app.example.com/login").unwrap_err();
        assert!(path.contains("without paths or queries"), "{path}");

        let relative = parse_allowed_origins("app.example.com").unwrap_err();
        assert!(relative.contains("without paths or queries"), "{relative}");
    }
}
