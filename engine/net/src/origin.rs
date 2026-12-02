//! Exact-match browser Origin allowlist for the WebSocket and HTTP edge.
//! The game decides where the list comes from (an environment variable,
//! a config file) and hands it to [`Policy::parse`].
use anyhow::{ensure, Result};
use axum::http::{header, HeaderMap, Uri};
use std::collections::HashSet;

#[derive(Clone)]
pub struct Policy(HashSet<String>);

impl Policy {
    /// A comma-separated list of exact `scheme://host[:port]` origins; an
    /// empty list admits only requests without an `Origin` header.
    pub fn parse(configured: &str) -> Result<Self> {
        let mut allowed = HashSet::new();
        for origin in configured
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let uri: Uri = origin.parse()?;
            let scheme = uri.scheme_str().unwrap_or_default();
            let authority = uri.authority().map(|v| v.as_str()).unwrap_or_default();
            ensure!(
                matches!(scheme, "http" | "https")
                    && !authority.is_empty()
                    && !authority.contains('@')
                    && !authority.contains('*')
                    && uri.path_and_query().map(|v| v.as_str()).unwrap_or("/") == "/",
                "invalid WebSocket origin configuration"
            );
            allowed.insert(format!(
                "{}://{}",
                scheme.to_ascii_lowercase(),
                authority.to_ascii_lowercase()
            ));
        }
        Ok(Self(allowed))
    }

    pub fn allows(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(header::ORIGIN).iter();
        let Some(origin) = values.next() else {
            return true;
        };
        values.next().is_none()
            && origin
                .to_str()
                .ok()
                .is_some_and(|value| self.0.contains(value))
    }
}

#[cfg(test)]
mod tests;
