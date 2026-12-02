//! Fail-closed rules for every HTTP route owned by the game server.

use axum::{
    extract::Request,
    http::{header, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};

fn json_media_type(value: &str) -> bool {
    let media_type = value
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    media_type == "application/json" || media_type == "text/json" || media_type.ends_with("+json")
}

fn json_path(path: &str) -> bool {
    path.split('/').any(|segment| {
        let name = segment.split_once('?').map_or(segment, |(name, _)| name);
        name.rsplit_once('.')
            .is_some_and(|(_, extension)| extension.eq_ignore_ascii_case("json"))
    })
}

/// Reject JSON-shaped requests and suppress an accidentally introduced JSON
/// response before it can cross the production HTTP boundary.
pub async fn forbid_json_serving(request: Request, next: Next) -> Response {
    if json_path(request.uri().path()) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "JSON serving is disabled",
        )
            .into_response();
    }

    enforce_response(next.run(request).await)
}

fn enforce_response(response: Response) -> Response {
    let returns_json = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(json_media_type);
    if returns_json {
        tracing::error!("blocked a forbidden JSON response");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "JSON responses are forbidden",
        )
            .into_response();
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_every_json_media_type() {
        assert!(json_media_type("application/json"));
        assert!(json_media_type("application/json; charset=utf-8"));
        assert!(json_media_type("text/json"));
        assert!(json_media_type("application/problem+json"));
        assert!(!json_media_type("application/vnd.google.flatbuffers"));
        assert!(!json_media_type("image/png"));
    }

    #[test]
    fn rejects_json_paths_case_insensitively() {
        assert!(json_path(&format!("/assets/catalogue.{}", "json")));
        assert!(json_path(&format!("/assets/CATALOGUE.{}", "JSON")));
        assert!(!json_path("/assets/catalogue.fbs"));
        assert!(!json_path("/asset/item-visual/abc"));
    }

    #[test]
    fn replaces_a_json_response_before_it_crosses_the_boundary() {
        let forbidden = (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/problem+json")],
            "{}",
        )
            .into_response();
        let blocked = enforce_response(forbidden);
        assert_eq!(blocked.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            blocked.headers()[header::CONTENT_TYPE],
            "text/plain; charset=utf-8"
        );
    }
}
