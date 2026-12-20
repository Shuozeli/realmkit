//! O(1) lookup indices over a compact `Vec<T>` with `swap_remove` support.
//!
//! Many game maps keep their entities (NPCs, projectiles, floor items) in a
//! `Vec<T>` for cache-friendly tick iteration. [`SlotIndex`] maintains a
//! primary `Id -> usize` map and an optional secondary `GroupKey -> Vec<usize>`
//! map (e.g. owned pets/summons by owner) in O(1) across pushes and
//! `swap_remove`s, while self-healing if external code or tests mutate the
//! backing `Vec` directly.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

/// Parallel O(1) primary + secondary-group index over a `Vec<T>`.
#[derive(Debug)]
pub struct SlotIndex<Id, GroupKey = ()> {
    by_id: HashMap<Id, usize>,
    by_group: HashMap<GroupKey, Vec<usize>>,
    indexed_len: usize,
}

impl<Id, GroupKey> Default for SlotIndex<Id, GroupKey> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Id, GroupKey> SlotIndex<Id, GroupKey> {
    /// Create an empty index.
    pub fn new() -> Self {
        Self {
            by_id: HashMap::new(),
            by_group: HashMap::new(),
            indexed_len: 0,
        }
    }

    /// Whether the backing slice length diverged from what was indexed.
    pub const fn is_dirty(&self, slice_len: usize) -> bool {
        self.indexed_len != slice_len
    }
}

impl<Id: Eq + Hash, GroupKey: Eq + Hash> SlotIndex<Id, GroupKey> {
    /// Rebuild all indices from scratch from `items`.
    pub fn rebuild<T>(
        &mut self,
        items: &[T],
        mut id_of: impl FnMut(&T) -> Id,
        mut group_of: impl FnMut(&T) -> Option<GroupKey>,
    ) {
        self.by_id.clear();
        self.by_group.clear();
        self.by_id.reserve(items.len());
        for (index, item) in items.iter().enumerate() {
            self.insert_entry(index, id_of(item), group_of(item));
        }
        self.indexed_len = items.len();
    }

    /// Update the index after `items.push(item)` placed `item` at `index`.
    pub fn on_push<T>(
        &mut self,
        index: usize,
        item: &T,
        items: &[T],
        mut id_of: impl FnMut(&T) -> Id,
        mut group_of: impl FnMut(&T) -> Option<GroupKey>,
    ) {
        if self.indexed_len != index {
            self.rebuild(items, id_of, group_of);
            return;
        }
        self.insert_entry(index, id_of(item), group_of(item));
        self.indexed_len = items.len();
    }

    /// Update the index after `items.swap_remove(index)` returned `removed`.
    pub fn on_swap_remove<T>(
        &mut self,
        index: usize,
        removed: &T,
        items: &[T],
        mut id_of: impl FnMut(&T) -> Id,
        mut group_of: impl FnMut(&T) -> Option<GroupKey>,
    ) {
        if self.indexed_len != items.len() + 1 {
            self.rebuild(items, id_of, group_of);
            return;
        }
        self.remove_entry(index, &id_of(removed), group_of(removed).as_ref());
        let old_tail = items.len();
        if let Some(moved) = items.get(index) {
            let moved_id = id_of(moved);
            let moved_group = group_of(moved);
            self.remove_entry(old_tail, &moved_id, moved_group.as_ref());
            self.insert_entry(index, moved_id, moved_group);
        }
        self.indexed_len = items.len();
    }

    /// Look up an item's index by ID without mutating the index (falls back to
    /// a linear scan if the backing slice was modified directly).
    pub fn find_id<T, Q: ?Sized + Eq + Hash>(
        &self,
        items: &[T],
        id: &Q,
        mut matches_id: impl FnMut(&T, &Q) -> bool,
    ) -> Option<usize>
    where
        Id: Borrow<Q>,
    {
        if let Some(&index) = self.by_id.get(id) {
            if items.get(index).is_some_and(|item| matches_id(item, id)) {
                return Some(index);
            }
        }
        if self.indexed_len == items.len() {
            return None;
        }
        items.iter().position(|item| matches_id(item, id))
    }

    /// Look up an item's index by ID, rebuilding first if dirty.
    pub fn find_id_mut<T, Q: ?Sized + Eq + Hash>(
        &mut self,
        items: &[T],
        id: &Q,
        id_of: impl FnMut(&T) -> Id,
        group_of: impl FnMut(&T) -> Option<GroupKey>,
        mut matches_id: impl FnMut(&T, &Q) -> bool,
    ) -> Option<usize>
    where
        Id: Borrow<Q>,
    {
        if let Some(&index) = self.by_id.get(id) {
            if items.get(index).is_some_and(|item| matches_id(item, id)) {
                return Some(index);
            }
        }
        if self.indexed_len == items.len() {
            return None;
        }
        self.rebuild(items, id_of, group_of);
        self.by_id
            .get(id)
            .copied()
            .filter(|&index| items.get(index).is_some_and(|item| matches_id(item, id)))
    }

    /// Return the indexed slot positions for `group`, or `None` if the index
    /// is dirty relative to `slice_len` (caller should fall back to scanning).
    pub fn group_indices<Q: ?Sized + Eq + Hash>(
        &self,
        slice_len: usize,
        group: &Q,
    ) -> Option<&[usize]>
    where
        GroupKey: Borrow<Q>,
    {
        if self.indexed_len != slice_len {
            return None;
        }
        Some(self.by_group.get(group).map_or(&[], Vec::as_slice))
    }

    /// Return the indexed slot positions for `group`, rebuilding first if dirty.
    pub fn group_indices_mut<T, Q: ?Sized + Eq + Hash>(
        &mut self,
        items: &[T],
        group: &Q,
        id_of: impl FnMut(&T) -> Id,
        group_of: impl FnMut(&T) -> Option<GroupKey>,
    ) -> &[usize]
    where
        GroupKey: Borrow<Q>,
    {
        if self.indexed_len != items.len() {
            self.rebuild(items, id_of, group_of);
        }
        self.by_group.get(group).map_or(&[], Vec::as_slice)
    }

    fn insert_entry(&mut self, index: usize, id: Id, group: Option<GroupKey>) {
        self.by_id.insert(id, index);
        if let Some(group) = group {
            let slots = self.by_group.entry(group).or_default();
            if !slots.contains(&index) {
                slots.push(index);
            }
        }
    }

    fn remove_entry(&mut self, index: usize, id: &Id, group: Option<&GroupKey>) {
        if self.by_id.get(id) == Some(&index) {
            self.by_id.remove(id);
        }
        if let Some(group) = group {
            let remove_key = if let Some(slots) = self.by_group.get_mut(group) {
                if let Some(pos) = slots.iter().position(|&slot| slot == index) {
                    slots.swap_remove(pos);
                }
                slots.is_empty()
            } else {
                false
            };
            if remove_key {
                self.by_group.remove(group);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Entity {
        id: String,
        owner: Option<String>,
    }

    #[test]
    fn push_swap_remove_and_group_lookup_stay_consistent() {
        let mut items: Vec<Entity> = Vec::new();
        let mut idx: SlotIndex<String, String> = SlotIndex::new();

        for (id, owner) in [
            ("e1", Some("alice")),
            ("e2", Some("bob")),
            ("e3", Some("alice")),
            ("e4", None),
        ] {
            let entity = Entity {
                id: id.into(),
                owner: owner.map(String::from),
            };
            let pos = items.len();
            items.push(entity);
            idx.on_push(
                pos,
                &items[pos],
                &items,
                |e| e.id.clone(),
                |e| e.owner.clone(),
            );
        }

        assert_eq!(idx.find_id(&items, "e3", |e, id| e.id == id), Some(2));
        assert_eq!(idx.group_indices(items.len(), "alice"), Some(&[0, 2][..]));

        // swap_remove index 0 ("e1"): tail ("e4") moves into slot 0.
        let removed = items.swap_remove(0);
        idx.on_swap_remove(0, &removed, &items, |e| e.id.clone(), |e| e.owner.clone());

        assert_eq!(idx.find_id(&items, "e1", |e, id| e.id == id), None);
        assert_eq!(idx.find_id(&items, "e4", |e, id| e.id == id), Some(0));
        assert_eq!(idx.group_indices(items.len(), "alice"), Some(&[2][..]));
    }

    #[test]
    fn direct_vec_mutation_self_heals_on_lookup() {
        let mut items = vec![Entity {
            id: "direct".into(),
            owner: Some("alice".into()),
        }];
        let mut idx: SlotIndex<String, String> = SlotIndex::new();
        assert!(idx.is_dirty(items.len()));
        assert_eq!(idx.find_id(&items, "direct", |e, id| e.id == id), Some(0));
        assert_eq!(idx.group_indices(items.len(), "alice"), None);

        let slots = idx.group_indices_mut(&items, "alice", |e| e.id.clone(), |e| e.owner.clone());
        assert_eq!(slots, &[0]);
        assert!(!idx.is_dirty(items.len()));

        items.clear();
        assert!(idx.is_dirty(items.len()));
    }
}
