//! CORS allowlist parsing and layer construction for the public HTTP surface.

use axum::http::{HeaderValue, Method, Uri, header};
use tower_http::cors::{AllowOrigin, CorsLayer};

/// Parse a comma-separated list of exact browser origins.
///
/// Blank entries are ignored, so an empty or whitespace-only value yields an
/// empty allowlist. Each entry must be an absolute `http`/`https` origin with
/// no path, query, fragment or userinfo; the wildcard `*` is rejected because
/// this contract is an exact allowlist and never enables credentials mode.
///
/// Accepted entries are canonicalized to the serialization a browser sends in
/// `Origin`: scheme and host are lowercased, a trailing `/` is dropped, and a
/// default port (`:80` for `http`, `:443` for `https`) is omitted, so
/// tower-http's byte-exact comparison always sees the browser form.
///
/// # Errors
/// Returns a descriptive message when an entry is not an exact origin.
pub fn parse_allowed_origins(raw: &str) -> Result<Vec<HeaderValue>, String> {
    raw.split(',')
        .map(str::trim)
        .filter(|origin| !origin.is_empty())
        .map(canonical_origin)
        .collect()
}

/// Canonicalize one configured entry to the browser `Origin` serialization.
fn canonical_origin(origin: &str) -> Result<HeaderValue, String> {
    if origin == "*" {
        return Err(
            "IRIS_CORS_ALLOWED_ORIGINS must list exact origins; `*` is not allowed".to_string(),
        );
    }
    if origin.contains('#') {
        return Err(format!(
            "IRIS_CORS_ALLOWED_ORIGINS must list origins without fragments; got `{origin}`"
        ));
    }
    let uri: Uri = origin.parse().map_err(|error| {
        format!("IRIS_CORS_ALLOWED_ORIGINS contains an invalid origin `{origin}`: {error}")
    })?;
    let scheme = match uri.scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case("http") => "http",
        Some(scheme) if scheme.eq_ignore_ascii_case("https") => "https",
        _ => {
            return Err(format!(
                "IRIS_CORS_ALLOWED_ORIGINS must list absolute http(s) origins without paths or queries; got `{origin}`"
            ));
        }
    };
    let authority = uri.authority().ok_or_else(|| {
        format!(
            "IRIS_CORS_ALLOWED_ORIGINS must list absolute http(s) origins without paths or queries; got `{origin}`"
        )
    })?;
    if authority.as_str().contains('@') {
        return Err(format!(
            "IRIS_CORS_ALLOWED_ORIGINS must list origins without userinfo; got `{origin}`"
        ));
    }
    if !matches!(uri.path(), "" | "/") || uri.query().is_some() {
        return Err(format!(
            "IRIS_CORS_ALLOWED_ORIGINS must list absolute origins without paths or queries; got `{origin}`"
        ));
    }
    let host = authority.host();
    if host.is_empty() || host.contains('*') {
        return Err(format!(
            "IRIS_CORS_ALLOWED_ORIGINS must list exact origins without wildcards; got `{origin}`"
        ));
    }
    let host = host.to_ascii_lowercase();
    let port = match uri.port_u16() {
        Some(80) if scheme == "http" => None,
        Some(443) if scheme == "https" => None,
        port => port,
    };
    let canonical = port.map_or_else(
        || format!("{scheme}://{host}"),
        |port| format!("{scheme}://{host}:{port}"),
    );
    HeaderValue::from_str(&canonical).map_err(|error| {
        format!("IRIS_CORS_ALLOWED_ORIGINS contains an invalid origin `{origin}`: {error}")
    })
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

    #[test]
    fn canonicalizes_case_trailing_slash_and_default_ports() {
        let origins = parse_allowed_origins(
            "https://app.example.com/, HTTPS://APP.Example.COM:443, http://Admin.Example.COM:80/",
        )
        .expect("canonicalizable origins");
        assert_eq!(
            origins,
            vec![
                HeaderValue::from_static("https://app.example.com"),
                HeaderValue::from_static("https://app.example.com"),
                HeaderValue::from_static("http://admin.example.com"),
            ]
        );
    }

    #[test]
    fn preserves_non_default_ports() {
        let origins =
            parse_allowed_origins("https://app.example.com:8443, http://app.example.com:8080")
                .expect("non-default ports");
        assert_eq!(
            origins,
            vec![
                HeaderValue::from_static("https://app.example.com:8443"),
                HeaderValue::from_static("http://app.example.com:8080"),
            ]
        );
    }

    #[test]
    fn rejects_fragments_userinfo_and_wildcard_hosts() {
        let fragment = parse_allowed_origins("https://app.example.com#section").unwrap_err();
        assert!(fragment.contains("without fragments"), "{fragment}");

        let userinfo = parse_allowed_origins("https://user@app.example.com").unwrap_err();
        assert!(userinfo.contains("without userinfo"), "{userinfo}");

        let host_wildcard = parse_allowed_origins("https://*.example.com").unwrap_err();
        assert!(
            host_wildcard.contains("without wildcards"),
            "{host_wildcard}"
        );
    }
}
