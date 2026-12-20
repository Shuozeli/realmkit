//! Deterministic MMORPG leaderboards and Top-N ranking projections.
//!
//! Provides both stateless ranking helpers ([`top_n`], [`rank_map`]) for batch
//! snapshots (e.g. hourly database refreshes) and a live [`Leaderboard`] for
//! incrementally updated scoreboards, all with deterministic tie-breaking
//! (higher `Score` first, then lower `Key` ascending).

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::hash::Hash;

/// Return up to `limit` references from `items`, ordered by `score_of`
/// descending and `tie_key_of` ascending on ties.
pub fn top_n<'a, T, Score, Key>(
    items: &'a [T],
    limit: usize,
    mut score_of: impl FnMut(&T) -> Score,
    mut tie_key_of: impl FnMut(&T) -> Key,
) -> Vec<&'a T>
where
    Score: Ord,
    Key: Ord,
{
    if limit == 0 || items.is_empty() {
        return Vec::new();
    }
    let mut keyed: Vec<(Score, Key, &'a T)> = items
        .iter()
        .map(|item| (score_of(item), tie_key_of(item), item))
        .collect();
    keyed.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
    keyed
        .into_iter()
        .take(limit)
        .map(|(_, _, item)| item)
        .collect()
}

/// Build a 1-based rank lookup (`id -> 1..=limit`) for the top `limit` entries
/// in `items`, ordered by `score_of` descending and `id_of` ascending on ties.
pub fn rank_map<T, Score, Id>(
    items: &[T],
    limit: usize,
    mut score_of: impl FnMut(&T) -> Score,
    mut id_of: impl FnMut(&T) -> Id,
) -> HashMap<Id, usize>
where
    Score: Ord,
    Id: Ord + Hash,
{
    if limit == 0 || items.is_empty() {
        return HashMap::new();
    }
    let mut keyed: Vec<(Score, Id)> = items
        .iter()
        .map(|item| (score_of(item), id_of(item)))
        .collect();
    keyed.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
    keyed
        .into_iter()
        .take(limit)
        .enumerate()
        .map(|(index, (_, id))| (id, index + 1))
        .collect()
}

/// Live incrementally-updated leaderboard keyed by `Id`, ordered by `Score`
/// descending and `Id` ascending on ties.
#[derive(Clone, Debug)]
pub struct Leaderboard<Id, Score, Meta = ()> {
    by_id: HashMap<Id, (Score, Meta)>,
    ordered: BTreeSet<(Reverse<Score>, Id)>,
}

impl<Id: Clone + Ord + Hash, Score: Clone + Ord, Meta> Default for Leaderboard<Id, Score, Meta> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Id: Clone + Ord + Hash, Score: Clone + Ord, Meta> Leaderboard<Id, Score, Meta> {
    /// Create an empty leaderboard.
    pub fn new() -> Self {
        Self {
            by_id: HashMap::new(),
            ordered: BTreeSet::new(),
        }
    }

    /// Number of ranked entries.
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Whether the leaderboard is empty.
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// Insert or update an entry's score and metadata.
    pub fn upsert(&mut self, id: Id, score: Score, meta: Meta) {
        if let Some((old_score, _)) = self.by_id.remove(&id) {
            self.ordered.remove(&(Reverse(old_score), id.clone()));
        }
        self.ordered.insert((Reverse(score.clone()), id.clone()));
        self.by_id.insert(id, (score, meta));
    }

    /// Remove an entry by ID.
    pub fn remove(&mut self, id: &Id) -> Option<(Score, Meta)> {
        let (old_score, meta) = self.by_id.remove(id)?;
        self.ordered
            .remove(&(Reverse(old_score.clone()), id.clone()));
        Some((old_score, meta))
    }

    /// Return the top `limit` entries as `(&Id, &Score, &Meta)`.
    pub fn top(&self, limit: usize) -> Vec<(&Id, &Score, &Meta)> {
        self.ordered
            .iter()
            .take(limit)
            .filter_map(|(_, id)| {
                let (score, meta) = self.by_id.get(id)?;
                Some((id, score, meta))
            })
            .collect()
    }

    /// Return the 1-based rank of `id`, or `None` if not present.
    pub fn rank_of(&self, id: &Id) -> Option<usize> {
        let (score, _) = self.by_id.get(id)?;
        let target = (Reverse(score.clone()), id.clone());
        self.ordered
            .iter()
            .position(|entry| entry == &target)
            .map(|pos| pos + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top_n_and_rank_map_order_desc_score_then_asc_key() {
        let players = vec![
            ("bob", (0u8, 50i64)),
            ("alice", (0u8, 50i64)),
            ("carol", (1u8, 10i64)),
            ("dave", (0u8, 99i64)),
        ];

        let top = top_n(&players, 3, |p| p.1, |p| p.0);
        let names: Vec<_> = top.iter().map(|p| p.0).collect();
        assert_eq!(names, vec!["carol", "dave", "alice"]);

        let ranks = rank_map(&players, 3, |p| p.1, |p| p.0);
        assert_eq!(ranks.get("carol"), Some(&1));
        assert_eq!(ranks.get("dave"), Some(&2));
        assert_eq!(ranks.get("alice"), Some(&3));
        assert_eq!(ranks.get("bob"), None);
    }

    #[test]
    fn live_leaderboard_updates_ranks_on_upsert_and_remove() {
        let mut lb: Leaderboard<String, u64, &str> = Leaderboard::new();
        lb.upsert("alice".into(), 100, "mage");
        lb.upsert("bob".into(), 200, "warrior");
        assert_eq!(lb.rank_of(&"bob".into()), Some(1));
        assert_eq!(lb.rank_of(&"alice".into()), Some(2));

        lb.upsert("alice".into(), 300, "mage");
        assert_eq!(lb.rank_of(&"alice".into()), Some(1));
        assert_eq!(lb.rank_of(&"bob".into()), Some(2));

        let top = lb.top(1);
        assert_eq!(top.len(), 1);
        assert_eq!(top[0].0, "alice");
        assert_eq!(*top[0].1, 300);

        lb.remove(&"alice".into());
        assert_eq!(lb.rank_of(&"bob".into()), Some(1));
        assert_eq!(lb.len(), 1);
    }
}
