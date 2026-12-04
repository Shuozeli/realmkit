//! What each client has been told (docs/design/engine-framework.md §4.9,
//! stage 3c).
//!
//! A [`Known`] set is one client's knowledge: the entities it has been
//! introduced to and not told to forget. The game decides who should be
//! visible by its own rules (a view rectangle, `engine_space::Interest`, a
//! team that stays introduced beyond the view); `Known` turns each decision
//! into what to send, so a client is never introduced to an entity twice
//! and never told to forget one it does not know. [`Known::refresh`]
//! replaces the whole set at once (a full near-list rebuild, entering a
//! map) and reports the difference.
//!
//! Sets are ordered by key, so every report lists entities in the same order
//! and a replay sends the same messages in the same order.

use std::borrow::Borrow;
use std::collections::BTreeSet;

/// The entities one client knows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Known<K> {
    ids: BTreeSet<K>,
}

impl<K> Default for Known<K> {
    fn default() -> Self {
        Self {
            ids: BTreeSet::new(),
        }
    }
}

/// What a [`Known::refresh`] changed: the entities to introduce and the ones
/// to forget, each in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delta<K> {
    pub appeared: Vec<K>,
    pub vanished: Vec<K>,
}

impl<K> Delta<K> {
    pub fn is_empty(&self) -> bool {
        self.appeared.is_empty() && self.vanished.is_empty()
    }
}

impl<K: Ord + Clone> Known<K> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the client knows `id`.
    pub fn knows<Q>(&self, id: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.ids.contains(id)
    }

    /// Introduce `id`: `true` when the client did not know it, so the
    /// introduction must be sent.
    pub fn introduce(&mut self, id: K) -> bool {
        self.ids.insert(id)
    }

    /// Forget `id`: `true` when the client knew it, so the removal must be
    /// sent.
    pub fn forget<Q>(&mut self, id: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.ids.remove(id)
    }

    /// Forget every entity `forget` picks, returning them in key order.
    pub fn forget_where(&mut self, mut forget: impl FnMut(&K) -> bool) -> Vec<K> {
        let gone: Vec<K> = self.ids.iter().filter(|id| forget(id)).cloned().collect();
        for id in &gone {
            self.ids.remove(id);
        }
        gone
    }

    /// Replace the whole set with `visible`, reporting what changed.
    pub fn refresh(&mut self, visible: impl IntoIterator<Item = K>) -> Delta<K> {
        let next: BTreeSet<K> = visible.into_iter().collect();
        let delta = Delta {
            appeared: next.difference(&self.ids).cloned().collect(),
            vanished: self.ids.difference(&next).cloned().collect(),
        };
        self.ids = next;
        delta
    }

    /// Forget everything (the client left the map), returning what it knew.
    pub fn clear(&mut self) -> Vec<K> {
        std::mem::take(&mut self.ids).into_iter().collect()
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// The known entities, in key order.
    pub fn iter(&self) -> impl Iterator<Item = &K> {
        self.ids.iter()
    }
}

impl<K: Ord> IntoIterator for Known<K> {
    type Item = K;
    type IntoIter = std::collections::btree_set::IntoIter<K>;

    fn into_iter(self) -> Self::IntoIter {
        self.ids.into_iter()
    }
}

impl<'a, K: Ord> IntoIterator for &'a Known<K> {
    type Item = &'a K;
    type IntoIter = std::collections::btree_set::Iter<'a, K>;

    fn into_iter(self) -> Self::IntoIter {
        self.ids.iter()
    }
}

impl<K: Ord + Clone> FromIterator<K> for Known<K> {
    fn from_iter<I: IntoIterator<Item = K>>(ids: I) -> Self {
        Self {
            ids: ids.into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entity_is_introduced_once() {
        // Arrange
        let mut known = Known::new();

        // Act
        let first = known.introduce("怪");
        let again = known.introduce("怪");

        // Assert
        assert!(first);
        assert!(!again);
        assert!(known.knows("怪"));
    }

    #[test]
    fn only_a_known_entity_is_forgotten() {
        // Arrange
        let mut known: Known<String> = ["甲".to_owned()].into_iter().collect();

        // Act
        let stranger = known.forget("乙");
        let friend = known.forget("甲");

        // Assert
        assert!(!stranger);
        assert!(friend);
        assert!(known.is_empty());
    }

    #[test]
    fn a_refresh_reports_the_difference_in_key_order() {
        // Arrange
        let mut known: Known<u32> = [1, 2, 3].into_iter().collect();

        // Act
        let delta = known.refresh([5, 3, 4, 1]);

        // Assert
        assert_eq!(delta.appeared, [4, 5]);
        assert_eq!(delta.vanished, [2]);
        assert_eq!(known.iter().copied().collect::<Vec<_>>(), [1, 3, 4, 5]);
    }

    #[test]
    fn forgetting_by_rule_returns_what_went() {
        // Arrange
        let mut known: Known<u32> = (1..=6).collect();

        // Act
        let gone = known.forget_where(|id| id % 2 == 0);

        // Assert
        assert_eq!(gone, [2, 4, 6]);
        assert_eq!(known.len(), 3);
    }

    #[test]
    fn clearing_returns_everything_the_client_knew() {
        // Arrange
        let mut known: Known<u32> = [2, 1].into_iter().collect();

        // Act
        let gone = known.clear();

        // Assert
        assert_eq!(gone, [1, 2]);
        assert!(known.is_empty());
    }
}
