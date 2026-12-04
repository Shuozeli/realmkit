//! Salted Argon2id password hashes (PHC strings).

use anyhow::{anyhow, Result};
use argon2::password_hash::{phc::PasswordHash, PasswordHasher, PasswordVerifier};
use argon2::Argon2;

pub fn hash(password: &str) -> Result<String> {
    Ok(Argon2::default()
        .hash_password(password.as_bytes())
        .map_err(|error| anyhow!("hash password: {error}"))?
        .to_string())
}

/// Whether `stored` is an Argon2 hash, the only kind [`hash`] writes. A game
/// that still holds rows in an older format checks this before [`verify`].
pub fn is_hash(stored: &str) -> bool {
    stored.starts_with("$argon2")
}

/// Whether `password` matches the Argon2 hash `stored`. Anything that is not
/// a valid Argon2 hash never matches.
pub fn verify(stored: &str, password: &str) -> bool {
    is_hash(stored)
        && PasswordHash::new(stored).is_ok_and(|parsed| {
            Argon2::default()
                .verify_password(password.as_bytes(), &parsed)
                .is_ok()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashed_password_verifies_and_rejects_wrong_password() {
        // Arrange
        let stored = hash("correct horse").unwrap();

        // Act
        let right = verify(&stored, "correct horse");
        let wrong = verify(&stored, "battery staple");

        // Assert
        assert!(stored.starts_with("$argon2id$"));
        assert!(right);
        assert!(!wrong);
    }

    #[test]
    fn a_row_that_is_not_an_argon2_hash_never_matches() {
        // Arrange
        let stored = "correct horse";

        // Act
        let result = verify(stored, "correct horse");

        // Assert
        assert!(!is_hash(stored));
        assert!(!result);
    }

    #[test]
    fn a_malformed_argon2_string_never_matches() {
        // Arrange
        let stored = "$argon2id$not-a-hash";

        // Act
        let result = verify(stored, "anything");

        // Assert
        assert!(!result);
    }
}
