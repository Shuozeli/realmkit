//! Area of interest (docs/design/engine-framework.md §4.9, stage 3c).
//!
//! An [`Interest`] keeps every entity of one map on a grid of cells and,
//! for every viewer, the set of entities that viewer has been told about.
//! A viewer sees an entity when the entity stands inside the viewer's view
//! rectangle ([`View`]). The rectangle is the same for every viewer, so two
//! viewers see each other or neither does.
//!
//! [`Interest::enter`], [`Interest::move_to`] and [`Interest::leave`] keep
//! the known sets up to date and return the [`Changes`] the game must send:
//! which viewer to introduce to which entity, which viewer must forget which
//! entity, and which viewers watch an entity that moved within their view.
//! Every other event of an entity (a chat bubble, an attack) goes to
//! [`Interest::viewers_of`] it.
//!
//! Each viewer's knowledge is an `engine_sync::Known` set.
//!
//! The owner of the map's state (for example an `engine_host::Owner`) calls
//! these from its jobs and routes each change to the viewer's mailbox, so no
//! per-map broadcast channel is needed. Results are ordered by key, so a
//! replay sends the same messages in the same order.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use engine_sync::Known;

/// A position on the map, in the game's world units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Point {
    pub x: i32,
    pub y: i32,
}

impl Point {
    pub const fn new(x: i32, y: i32) -> Self {
        Self { x, y }
    }
}

/// The rectangle a viewer sees around its own position: everything within
/// `half_width` horizontally and `half_height` vertically, edges included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct View {
    pub half_width: i32,
    pub half_height: i32,
}

impl View {
    pub const fn new(half_width: i32, half_height: i32) -> Self {
        Self {
            half_width,
            half_height,
        }
    }

    /// Whether a viewer at `from` sees `to`.
    pub fn contains(&self, from: Point, to: Point) -> bool {
        (i64::from(to.x) - i64::from(from.x)).abs() <= i64::from(self.half_width)
            && (i64::from(to.y) - i64::from(from.y)).abs() <= i64::from(self.half_height)
    }
}

/// What one call changed for the viewers, as the messages to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changes<K> {
    /// `(viewer, entity)`: introduce `entity` to `viewer` (send it in full).
    pub appeared: Vec<(K, K)>,
    /// `(viewer, entity)`: `viewer` must forget `entity`.
    pub vanished: Vec<(K, K)>,
    /// Viewers that saw the entity before and after a move: send them the
    /// move. The mover itself is not included.
    pub moved_for: Vec<K>,
}

impl<K> Default for Changes<K> {
    fn default() -> Self {
        Self {
            appeared: Vec::new(),
            vanished: Vec::new(),
            moved_for: Vec::new(),
        }
    }
}

impl<K> Changes<K> {
    pub fn is_empty(&self) -> bool {
        self.appeared.is_empty() && self.vanished.is_empty() && self.moved_for.is_empty()
    }
}

struct Entity<K> {
    at: Point,
    /// What this entity, as a viewer, has been told about; `None` for an
    /// entity that does not watch (an NPC, an item).
    knows: Option<Known<K>>,
    /// The viewers that have been told about this entity.
    known_by: BTreeSet<K>,
}

/// Who sees whom on one map.
pub struct Interest<K> {
    view: View,
    /// Cell size: the view's half extents, so a view rectangle touches at
    /// most three cells in each direction.
    cell: (i32, i32),
    cells: HashMap<(i32, i32), BTreeSet<K>>,
    entities: BTreeMap<K, Entity<K>>,
}

impl<K: Ord + Clone> Interest<K> {
    /// An empty map where every viewer sees `view` around itself.
    pub fn new(view: View) -> Self {
        Self {
            view,
            cell: (view.half_width.max(1), view.half_height.max(1)),
            cells: HashMap::new(),
            entities: BTreeMap::new(),
        }
    }

    pub fn view(&self) -> View {
        self.view
    }

    pub fn len(&self) -> usize {
        self.entities.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entities.is_empty()
    }

    pub fn contains(&self, key: &K) -> bool {
        self.entities.contains_key(key)
    }

    pub fn position(&self, key: &K) -> Option<Point> {
        self.entities.get(key).map(|entity| entity.at)
    }

    /// The viewers that know `key`: the audience of its events.
    pub fn viewers_of(&self, key: &K) -> impl Iterator<Item = &K> {
        self.entities
            .get(key)
            .into_iter()
            .flat_map(|entity| entity.known_by.iter())
    }

    /// What `viewer` has been told about (empty for a non-viewer).
    pub fn known_by(&self, viewer: &K) -> impl Iterator<Item = &K> {
        self.entities
            .get(viewer)
            .and_then(|entity| entity.knows.as_ref())
            .into_iter()
            .flatten()
    }

    /// Whether `viewer` has been told about `entity`.
    pub fn knows(&self, viewer: &K, entity: &K) -> bool {
        self.entities
            .get(entity)
            .is_some_and(|entity| entity.known_by.contains(viewer))
    }

    /// Put `key` on the map at `at`; a `viewer` also learns what it sees.
    /// Entering again first leaves the old place.
    pub fn enter(&mut self, key: K, at: Point, viewer: bool) -> Changes<K> {
        let mut changes = self.leave(&key);
        self.place(&key, at);
        self.entities.insert(
            key.clone(),
            Entity {
                at,
                knows: viewer.then(Known::new),
                known_by: BTreeSet::new(),
            },
        );
        let seen: Vec<K> = self
            .in_view(at)
            .into_iter()
            .filter(|other| *other != key)
            .collect();
        for other in seen {
            if self.is_viewer(&other) {
                self.introduce(&other, &key);
                changes.appeared.push((other.clone(), key.clone()));
            }
            if viewer {
                self.introduce(&key, &other);
                changes.appeared.push((key.clone(), other));
            }
        }
        changes.appeared.sort();
        changes
    }

    /// Move `key` to `to`. Unknown keys change nothing.
    pub fn move_to(&mut self, key: &K, to: Point) -> Changes<K> {
        let mut changes = Changes::default();
        let Some(from) = self.position(key) else {
            return changes;
        };
        if from == to {
            changes.moved_for = self.viewers_of(key).cloned().collect();
            return changes;
        }
        self.unplace(key, from);
        self.place(key, to);
        if let Some(entity) = self.entities.get_mut(key) {
            entity.at = to;
        }
        // The viewers watching `key`.
        let watching: Vec<K> = self.viewers_of(key).cloned().collect();
        for viewer in watching {
            let at = self.entities[&viewer].at;
            if self.view.contains(at, to) {
                changes.moved_for.push(viewer);
            } else {
                self.forget(&viewer, key);
                changes.vanished.push((viewer, key.clone()));
            }
        }
        // Who sees `key` now, and what `key` sees now.
        let viewer = self.is_viewer(key);
        let around: Vec<K> = self
            .in_view(to)
            .into_iter()
            .filter(|other| other != key)
            .collect();
        for other in &around {
            if self.is_viewer(other) && !self.knows(other, key) {
                self.introduce(other, key);
                changes.appeared.push((other.clone(), key.clone()));
            }
            if viewer && !self.knows(key, other) {
                self.introduce(key, other);
                changes.appeared.push((key.clone(), other.clone()));
            }
        }
        if viewer {
            let known: Vec<K> = self.known_by(key).cloned().collect();
            for other in known {
                let at = self.entities[&other].at;
                if !self.view.contains(to, at) {
                    self.forget(key, &other);
                    changes.vanished.push((key.clone(), other));
                }
            }
        }
        changes.appeared.sort();
        changes.vanished.sort();
        changes
    }

    /// Take `key` off the map: every viewer that knew it forgets it.
    pub fn leave(&mut self, key: &K) -> Changes<K> {
        let mut changes = Changes::default();
        let Some(entity) = self.entities.remove(key) else {
            return changes;
        };
        self.unplace(key, entity.at);
        for viewer in entity.known_by {
            if let Some(knows) = self
                .entities
                .get_mut(&viewer)
                .and_then(|viewer| viewer.knows.as_mut())
            {
                knows.forget(key);
            }
            changes.vanished.push((viewer, key.clone()));
        }
        for other in entity.knows.into_iter().flatten() {
            if let Some(other) = self.entities.get_mut(&other) {
                other.known_by.remove(key);
            }
        }
        changes
    }

    fn is_viewer(&self, key: &K) -> bool {
        self.entities
            .get(key)
            .is_some_and(|entity| entity.knows.is_some())
    }

    fn introduce(&mut self, viewer: &K, entity: &K) {
        if let Some(knows) = self
            .entities
            .get_mut(viewer)
            .and_then(|viewer| viewer.knows.as_mut())
        {
            knows.introduce(entity.clone());
        }
        if let Some(entity) = self.entities.get_mut(entity) {
            entity.known_by.insert(viewer.clone());
        }
    }

    fn forget(&mut self, viewer: &K, entity: &K) {
        if let Some(knows) = self
            .entities
            .get_mut(viewer)
            .and_then(|viewer| viewer.knows.as_mut())
        {
            knows.forget(entity);
        }
        if let Some(entity) = self.entities.get_mut(entity) {
            entity.known_by.remove(viewer);
        }
    }

    fn cell_of(&self, at: Point) -> (i32, i32) {
        (at.x.div_euclid(self.cell.0), at.y.div_euclid(self.cell.1))
    }

    fn place(&mut self, key: &K, at: Point) {
        let cell = self.cell_of(at);
        self.cells.entry(cell).or_default().insert(key.clone());
    }

    fn unplace(&mut self, key: &K, at: Point) {
        let cell = self.cell_of(at);
        if let Some(keys) = self.cells.get_mut(&cell) {
            keys.remove(key);
            if keys.is_empty() {
                self.cells.remove(&cell);
            }
        }
    }

    /// Every entity inside the view rectangle around `at`, in key order.
    fn in_view(&self, at: Point) -> BTreeSet<K> {
        let low = self.cell_of(Point::new(
            at.x.saturating_sub(self.view.half_width),
            at.y.saturating_sub(self.view.half_height),
        ));
        let high = self.cell_of(Point::new(
            at.x.saturating_add(self.view.half_width),
            at.y.saturating_add(self.view.half_height),
        ));
        let mut found = BTreeSet::new();
        for cx in low.0..=high.0 {
            for cy in low.1..=high.1 {
                for key in self.cells.get(&(cx, cy)).into_iter().flatten() {
                    if self.view.contains(at, self.entities[key].at) {
                        found.insert(key.clone());
                    }
                }
            }
        }
        found
    }
}

#[cfg(test)]
mod tests;
