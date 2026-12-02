use super::*;
use axum::http::HeaderValue;

#[test]
fn exact_public_origins_only() {
    // Arrange
    let policy =
        Policy::parse("https://play.example.com,https://beta-20260910.example-pages.pages.dev")
            .unwrap();
    for (origin, expected) in [
        ("https://play.example.com", true),
        ("https://beta-20260910.example-pages.pages.dev", true),
        ("https://unlisted.invalid", false),
        ("https://play.example.com.evil.invalid", false),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(header::ORIGIN, HeaderValue::from_str(origin).unwrap());
        // Act
        let allowed = policy.allows(&headers);
        // Assert
        assert_eq!(allowed, expected);
    }
}

#[test]
fn empty_allowlist_preserves_non_browser_tools_only() {
    // Arrange
    let policy = Policy::parse("").unwrap();
    let mut browser = HeaderMap::new();
    browser.insert(
        header::ORIGIN,
        HeaderValue::from_static("https://play.example.com"),
    );
    // Act
    let result = (policy.allows(&HeaderMap::new()), policy.allows(&browser));
    // Assert
    assert_eq!(result, (true, false));
}

#[test]
fn malformed_and_duplicate_origin_headers_fail_closed() {
    for values in [
        vec![HeaderValue::from_bytes(&[0xff]).unwrap()],
        vec![HeaderValue::from_static("https://play.example.com"); 2],
    ] {
        // Arrange
        let policy = Policy::parse("https://play.example.com").unwrap();
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(header::ORIGIN, value);
        }
        // Act
        let allowed = policy.allows(&headers);
        // Assert
        assert!(!allowed);
    }
}

#[test]
fn invalid_configuration_is_not_a_wildcard() {
    for value in [
        "*",
        "https://*.example.com",
        "https://user@example.com",
        "https://play.example.com/game",
        "https://play.example.com/?x=1",
        "file://example.com",
    ] {
        // Arrange
        let configured = value;
        // Act
        let result = Policy::parse(configured);
        // Assert
        assert!(result.is_err(), "{value}");
    }
}
