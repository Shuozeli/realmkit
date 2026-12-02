//! Salted Argon2id password hashes (PHC strings). Rows written before
//! hashing hold the plaintext; `check` reports those so callers can upgrade.

use anyhow::{anyhow, Result};
use argon2::password_hash::{phc::PasswordHash, PasswordHasher, PasswordVerifier};
use argon2::Argon2;

#[derive(Debug, PartialEq, Eq)]
pub enum Check {
    Match,
    LegacyMatch,
    Mismatch,
}

pub fn hash(password: &str) -> Result<String> {
    Ok(Argon2::default()
        .hash_password(password.as_bytes())
        .map_err(|error| anyhow!("hash password: {error}"))?
        .to_string())
}

pub fn check(stored: &str, password: &str) -> Check {
    if stored.starts_with("$argon2") {
        return match PasswordHash::new(stored) {
            Ok(parsed)
                if Argon2::default()
                    .verify_password(password.as_bytes(), &parsed)
                    .is_ok() =>
            {
                Check::Match
            }
            _ => Check::Mismatch,
        };
    }
    // Legacy plaintext row: constant-time compare, then caller rehashes.
    let (a, b) = (stored.as_bytes(), password.as_bytes());
    let mut diff = a.len() ^ b.len();
    for (x, y) in a.iter().zip(b) {
        diff |= usize::from(x ^ y);
    }
    if diff == 0 {
        Check::LegacyMatch
    } else {
        Check::Mismatch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashed_password_verifies_and_rejects_wrong_password() {
        // Arrange
        let stored = hash("correct horse").unwrap();

        // Act
        let right = check(&stored, "correct horse");
        let wrong = check(&stored, "battery staple");

        // Assert
        assert!(stored.starts_with("$argon2id$"));
        assert_eq!(right, Check::Match);
        assert_eq!(wrong, Check::Mismatch);
    }

    #[test]
    fn legacy_plaintext_row_is_reported_for_upgrade() {
        // Arrange
        let stored = "old-pass";

        // Act
        let result = check(stored, "old-pass");

        // Assert
        assert_eq!(result, Check::LegacyMatch);
        assert_eq!(check(stored, "old-pas"), Check::Mismatch);
    }
}
