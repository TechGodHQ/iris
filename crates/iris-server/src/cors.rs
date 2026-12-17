//! CORS allowlist parsing and layer construction for the public HTTP surface.

use std::fmt::Write as _;
use std::net::Ipv6Addr;

use axum::http::{HeaderValue, Method, Uri, header};
use tower_http::cors::{AllowOrigin, CorsLayer};

/// Parse a comma-separated list of exact browser origins.
///
/// Blank entries are ignored, so an empty or whitespace-only value yields an
/// empty allowlist. Each entry must be an absolute `http`/`https` origin with
/// no path, query, fragment or userinfo, and any explicit port must be a
/// decimal number from 0 to 65535; the wildcard `*` is rejected because this
/// contract is an exact allowlist and never enables credentials mode.
///
/// Accepted entries are canonicalized to the serialization a browser sends in
/// `Origin`: scheme and host are lowercased, a trailing `/` is dropped, IPv6
/// literals are serialized with the WHATWG URL algorithm (lowercase hex
/// groups, including IPv4-mapped forms such as `::ffff:c000:201` rather than
/// a dotted IPv4 suffix), and a default port (`:80` for `http`, `:443` for
/// `https`) is omitted, so tower-http's byte-exact comparison always sees the
/// browser form.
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
    let host = if let Some(literal) = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        let address: Ipv6Addr = literal.parse().map_err(|_| {
            format!("IRIS_CORS_ALLOWED_ORIGINS contains an invalid IPv6 host in `{origin}`")
        })?;
        format!("[{}]", serialize_ipv6(address))
    } else {
        host
    };
    let invalid_port = || {
        format!(
            "IRIS_CORS_ALLOWED_ORIGINS contains an invalid port in `{origin}`; ports must be a decimal number from 0 to 65535"
        )
    };
    let port = match explicit_port_text(authority.as_str()) {
        None => None,
        Some(port_text) => {
            if port_text.is_empty() || !port_text.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(invalid_port());
            }
            let port: u16 = port_text.parse().map_err(|_| invalid_port())?;
            match port {
                80 if scheme == "http" => None,
                443 if scheme == "https" => None,
                port => Some(port),
            }
        }
    };
    let canonical = port.map_or_else(
        || format!("{scheme}://{host}"),
        |port| format!("{scheme}://{host}:{port}"),
    );
    HeaderValue::from_str(&canonical).map_err(|error| {
        format!("IRIS_CORS_ALLOWED_ORIGINS contains an invalid origin `{origin}`: {error}")
    })
}

/// Serialize an IPv6 host per the WHATWG URL IPv6 serialization algorithm.
///
/// `Ipv6Addr`'s `Display` implementation special-cases IPv4-mapped addresses
/// and renders them with a dotted IPv4 suffix (`::ffff:192.0.2.1`), but a
/// browser's `Origin` header carries the WHATWG form (`::ffff:c000:201`), so
/// using `Display` here would make configured IPv4-mapped origins unmatchable.
/// This serializer emits lowercase hexadecimal groups, compresses the first
/// longest run of two or more zero groups to `::`, and never uses the dotted
/// IPv4 form.
fn serialize_ipv6(address: Ipv6Addr) -> String {
    let pieces = address.segments();
    let mut compress = None;
    let mut compress_len = 1;
    let mut index = 0;
    while index < pieces.len() {
        if pieces[index] == 0 {
            let mut run_len = 1;
            while index + run_len < pieces.len() && pieces[index + run_len] == 0 {
                run_len += 1;
            }
            if run_len > compress_len {
                compress = Some(index);
                compress_len = run_len;
            }
            index += run_len;
        } else {
            index += 1;
        }
    }

    let mut output = String::new();
    let mut ignore0 = false;
    for (index, &piece) in pieces.iter().enumerate() {
        if ignore0 && piece == 0 {
            continue;
        }
        ignore0 = false;
        if compress == Some(index) {
            if index == 0 {
                output.push_str("::");
            } else {
                output.push(':');
            }
            ignore0 = true;
            continue;
        }
        write!(output, "{piece:x}").expect("writing to a String cannot fail");
        if index != pieces.len() - 1 {
            output.push(':');
        }
    }
    output
}

/// Extract the raw port text when the authority carries an explicit port
/// delimiter, including an empty, signed or out-of-range port.
///
/// `Uri::port_u16()` (via `Authority::port()`) maps an explicit port that
/// fails `u16` parsing to `None`, indistinguishable from an absent port, so
/// fail-closed callers must inspect the authority text before accepting an
/// entry.
fn explicit_port_text(authority: &str) -> Option<&str> {
    if let Some(bracketed) = authority.strip_prefix('[') {
        // Bracketed IPv6 literal: only text after the closing bracket can be
        // a port separator, so colons inside the literal are ignored.
        let (_, after_host) = bracketed.split_once(']')?;
        after_host.strip_prefix(':')
    } else {
        authority.split_once(':').map(|(_, port)| port)
    }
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
    fn preserves_ipv6_non_default_ports() {
        let origins = parse_allowed_origins("http://[::1]:8080").expect("ipv6 origin with port");
        assert_eq!(origins, vec![HeaderValue::from_static("http://[::1]:8080")]);
    }

    #[test]
    fn canonicalizes_expanded_ipv6_literals() {
        let origins = parse_allowed_origins(
            "http://[0:0:0:0:0:0:0:1]:8080, https://[2001:0DB8:0000:0000:0000:0000:0000:0001]",
        )
        .expect("expanded ipv6 origins");
        assert_eq!(
            origins,
            vec![
                HeaderValue::from_static("http://[::1]:8080"),
                HeaderValue::from_static("https://[2001:db8::1]"),
            ]
        );
    }

    #[test]
    fn canonicalizes_ipv4_mapped_ipv6_literals_to_whatwg_hex_form() {
        // `Ipv6Addr`'s Display renders an IPv4-mapped address with a dotted
        // IPv4 suffix, but browsers serialize the `Origin` host in lowercase
        // hex groups. Both accepted spellings must canonicalize to the
        // browser form so the exact-origin comparison can match.
        let origins =
            parse_allowed_origins("http://[::ffff:192.0.2.1]:8080, http://[::ffff:c000:201]:8080")
                .expect("ipv4-mapped ipv6 origins");
        assert_eq!(
            origins,
            vec![
                HeaderValue::from_static("http://[::ffff:c000:201]:8080"),
                HeaderValue::from_static("http://[::ffff:c000:201]:8080"),
            ]
        );
    }

    #[test]
    fn rejects_invalid_or_empty_ports() {
        // `Uri::port_u16` returns `None` for both an absent port and an
        // explicit port that fails `u16` parsing; these entries must fail
        // closed instead of silently allowlisting the default-port origin.
        // A signed port also parses as a `u16`, so require explicit ASCII
        // digits rather than accepting the leading `+`.
        for origin in [
            "https://app.example.com:65536",
            "https://app.example.com:99999",
            "http://[::1]:99999",
            "https://app.example.com:",
            "https://app.example.com:+443",
            "http://app.example.com:+80",
            "https://app.example.com:+0",
            "http://[::1]:+8080",
        ] {
            let error = parse_allowed_origins(origin).unwrap_err();
            assert!(error.contains("invalid port"), "{origin}: {error}");
        }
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
