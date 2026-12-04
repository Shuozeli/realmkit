//! Who owns each character: the account-level online table.
//!
//! A character is online with exactly one owner: a *linked* session (a client
//! is attached; it holds the token the game chose when the session claimed
//! the character) or a *parked* owner without a client (offline play, or a
//! character kept for a newer login after a takeover). An account owns at
//! most one character at a time. Logins, takeovers, disconnects and renames
//! check and change ownership only through [`Online`], so these rules live in
//! one place; the game keeps its own per-owner state in `L` (a linked
//! session) and `P` (a parked owner).

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};

/// Why a character cannot be claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Busy {
    /// The character already has an owner.
    Character,
    /// The account already owns a character.
    Account,
}

/// A character's linked session: the account, the session's token and the
/// game's state for the attached client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Linked<L> {
    pub account: String,
    pub token: String,
    pub link: L,
}

impl<L> Deref for Linked<L> {
    type Target = L;

    fn deref(&self) -> &L {
        &self.link
    }
}

impl<L> DerefMut for Linked<L> {
    fn deref_mut(&mut self) -> &mut L {
        &mut self.link
    }
}

/// A character's owner without a client: the account and the game's state
/// for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parked<P> {
    pub account: String,
    pub state: P,
}

impl<P> Deref for Parked<P> {
    type Target = P;

    fn deref(&self) -> &P {
        &self.state
    }
}

impl<P> DerefMut for Parked<P> {
    fn deref_mut(&mut self) -> &mut P {
        &mut self.state
    }
}

/// The online table. `linked` and `parked` are readable for the game's own
/// lookups; claims, releases and moves between them go through the methods,
/// which keep a character to one owner and an account to one character.
#[derive(Debug)]
pub struct Online<L, P> {
    pub linked: HashMap<String, Linked<L>>,
    pub parked: HashMap<String, Parked<P>>,
}

impl<L, P> Default for Online<L, P> {
    fn default() -> Self {
        Self {
            linked: HashMap::new(),
            parked: HashMap::new(),
        }
    }
}

impl<L, P> Online<L, P> {
    /// Whether `character` has an owner, linked or parked.
    pub fn is_online(&self, character: &str) -> bool {
        self.linked.contains_key(character) || self.parked.contains_key(character)
    }

    /// Whether `account` owns a character, linked or parked.
    pub fn account_online(&self, account: &str) -> bool {
        self.linked.values().any(|owner| owner.account == account)
            || self.parked.values().any(|owner| owner.account == account)
    }

    /// The account that owns `character`.
    pub fn account_of(&self, character: &str) -> Option<&str> {
        self.linked
            .get(character)
            .map(|owner| owner.account.as_str())
            .or_else(|| {
                self.parked
                    .get(character)
                    .map(|owner| owner.account.as_str())
            })
    }

    /// Claim `character` for a new linked session of `account`, identified
    /// by `token`. Fails when the character has an owner or the account
    /// already owns a character.
    pub fn claim(
        &mut self,
        character: &str,
        account: &str,
        token: String,
        link: L,
    ) -> Result<(), Busy> {
        if self.is_online(character) {
            return Err(Busy::Character);
        }
        if self.account_online(account) {
            return Err(Busy::Account);
        }
        self.linked.insert(
            character.to_owned(),
            Linked {
                account: account.to_owned(),
                token,
                link,
            },
        );
        Ok(())
    }

    /// Whether the linked session `account` / `token` owns `character`.
    pub fn owns(&self, character: &str, account: &str, token: &str) -> bool {
        self.linked
            .get(character)
            .is_some_and(|owner| owner.account == account && owner.token == token)
    }

    /// End the linked session `account` / `token` of `character`, returning
    /// its state. Any other caller (a replaced session that left late)
    /// changes nothing and gets `None`.
    pub fn release(&mut self, character: &str, account: &str, token: &str) -> Option<Linked<L>> {
        if !self.owns(character, account, token) {
            return None;
        }
        self.linked.remove(character)
    }

    /// Hand `character` from its linked session `account` / `token` to a
    /// parked owner with `state`. `Err` gives `state` back when that session
    /// does not own the character or it is already parked.
    pub fn park(
        &mut self,
        character: &str,
        account: &str,
        token: &str,
        state: P,
    ) -> Result<Linked<L>, P> {
        if !self.owns(character, account, token) || self.parked.contains_key(character) {
            return Err(state);
        }
        let linked = self
            .linked
            .remove(character)
            .expect("an owned character is linked");
        self.parked.insert(
            character.to_owned(),
            Parked {
                account: account.to_owned(),
                state,
            },
        );
        Ok(linked)
    }

    /// Hand a parked `character` back to a new linked session of its own
    /// account (a reconnect or a takeover rebinding it), returning the
    /// parked state. `Err` gives `link` back when the character is not
    /// parked under `account`.
    pub fn unpark(
        &mut self,
        character: &str,
        account: &str,
        token: String,
        link: L,
    ) -> Result<Parked<P>, L> {
        if self
            .parked
            .get(character)
            .is_none_or(|owner| owner.account != account)
        {
            return Err(link);
        }
        let parked = self
            .parked
            .remove(character)
            .expect("a parked character is parked");
        self.linked.insert(
            character.to_owned(),
            Linked {
                account: account.to_owned(),
                token,
                link,
            },
        );
        Ok(parked)
    }

    /// Move `old`'s owner to `new` (a renamed character).
    pub fn rekey(&mut self, old: &str, new: &str) {
        if let Some(owner) = self.linked.remove(old) {
            self.linked.insert(new.to_owned(), owner);
        }
        if let Some(owner) = self.parked.remove(old) {
            self.parked.insert(new.to_owned(), owner);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Table = Online<&'static str, &'static str>;

    fn claimed(character: &str, account: &str, token: &str) -> Table {
        let mut online = Table::default();
        online
            .claim(character, account, token.to_owned(), "link")
            .unwrap();
        online
    }

    #[test]
    fn a_free_character_is_claimed_by_its_account() {
        // Arrange
        let mut online = Table::default();

        // Act
        let claimed = online.claim("甲", "账号一", "令牌".into(), "link");

        // Assert
        assert_eq!(claimed, Ok(()));
        assert!(online.owns("甲", "账号一", "令牌"));
        assert_eq!(online.account_of("甲"), Some("账号一"));
    }

    #[test]
    fn an_owned_character_cannot_be_claimed_again() {
        // Arrange
        let mut online = claimed("甲", "账号一", "令牌");

        // Act
        let again = online.claim("甲", "账号二", "另一个".into(), "link");

        // Assert
        assert_eq!(again, Err(Busy::Character));
        assert!(online.owns("甲", "账号一", "令牌"));
    }

    #[test]
    fn an_account_owns_one_character_at_a_time() {
        // Arrange: the account's character is parked, not linked.
        let mut online = claimed("甲", "账号一", "令牌");
        online.park("甲", "账号一", "令牌", "parked").unwrap();

        // Act
        let second = online.claim("乙", "账号一", "新令牌".into(), "link");

        // Assert
        assert_eq!(second, Err(Busy::Account));
        assert!(!online.is_online("乙"));
    }

    #[test]
    fn only_the_owning_session_releases_a_character() {
        // Arrange
        let mut online = claimed("甲", "账号一", "令牌");

        // Act
        let stale = online.release("甲", "账号一", "旧令牌");
        let owner = online.release("甲", "账号一", "令牌");

        // Assert
        assert!(stale.is_none());
        assert_eq!(owner.map(|owner| owner.token), Some("令牌".to_owned()));
        assert!(!online.is_online("甲"));
    }

    #[test]
    fn parking_hands_the_character_to_an_owner_without_a_client() {
        // Arrange
        let mut online = claimed("甲", "账号一", "令牌");

        // Act
        let linked = online.park("甲", "账号一", "令牌", "parked");

        // Assert
        assert_eq!(linked.map(|linked| linked.link), Ok("link"));
        assert!(online.linked.is_empty());
        assert_eq!(online.parked["甲"].account, "账号一");
        assert_eq!(*online.parked["甲"], "parked");
        assert!(!online.owns("甲", "账号一", "令牌"));
    }

    #[test]
    fn a_parked_character_goes_back_only_to_its_own_account() {
        // Arrange
        let mut online = claimed("甲", "账号一", "令牌");
        online.park("甲", "账号一", "令牌", "parked").unwrap();

        // Act
        let stranger = online.unpark("甲", "账号二", "外人".into(), "link");
        let own = online.unpark("甲", "账号一", "新令牌".into(), "new link");

        // Assert
        assert_eq!(stranger.err(), Some("link"));
        assert_eq!(own.map(|parked| parked.state), Ok("parked"));
        assert!(online.owns("甲", "账号一", "新令牌"));
        assert!(online.parked.is_empty());
    }

    #[test]
    fn a_rename_moves_the_owner() {
        // Arrange
        let mut online = claimed("旧名", "账号一", "令牌");

        // Act
        online.rekey("旧名", "新名");

        // Assert
        assert!(online.owns("新名", "账号一", "令牌"));
        assert!(!online.is_online("旧名"));
    }
}
