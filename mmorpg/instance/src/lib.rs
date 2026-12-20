//! Generic instanced-map / dungeon lifecycle registry.
//!
//! `mmorpg-instance` manages private map copies keyed as `<base>@<kind>:<id>`:
//!
//! - Allocates unique instance keys and maps `(kind, owner) -> key` in O(1).
//! - Tracks occupancy (`mark_occupied` / `mark_empty`) and reclaims empty
//!   instances once their idle TTL expires (`expire_idle`).
//! - Completely decoupled from map terrain, entities, or game rules (`Meta`).

use std::collections::HashMap;
use std::hash::Hash;
use std::time::{Duration, Instant};

/// Format a canonical instance map key: `<base>@<kind>:<id>`.
pub fn format_instance_key(base_map: &str, kind: &str, id: u64) -> String {
    format!("{base_map}@{kind}:{id}")
}

/// Whether `key` is an instance key (contains `'@'`).
pub fn is_instance_key(key: &str) -> bool {
    key.contains('@')
}

/// Extract the base map name from an instance key, or return `key` unchanged
/// if it is already a public map key.
pub fn base_map(key: &str) -> &str {
    key.split_once('@').map_or(key, |(base, _)| base)
}

/// Common owner discriminator for solo or party-owned instances.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum InstanceOwner<PlayerId, PartyId> {
    Player(PlayerId),
    Party(PartyId),
}

/// One live map instance tracked by [`InstanceRegistry`].
#[derive(Clone, Debug)]
pub struct InstanceEntry<Owner, Meta> {
    pub key: String,
    pub base_map: String,
    pub kind: String,
    pub owner: Owner,
    pub created_at: Instant,
    pub empty_since: Option<Instant>,
    pub idle_ttl: Duration,
    pub meta: Meta,
}

/// Server-wide registry of active map instances with O(1) lookup by key or
/// `(kind, owner)` and idle expiration.
#[derive(Debug)]
pub struct InstanceRegistry<Owner, Meta = ()> {
    instances: HashMap<String, InstanceEntry<Owner, Meta>>,
    by_owner: HashMap<(String, Owner), String>,
    next_id: u64,
}

impl<Owner: Clone + Eq + Hash, Meta> Default for InstanceRegistry<Owner, Meta> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Owner: Clone + Eq + Hash, Meta> InstanceRegistry<Owner, Meta> {
    /// Create an empty instance registry.
    pub fn new() -> Self {
        Self {
            instances: HashMap::new(),
            by_owner: HashMap::new(),
            next_id: 1,
        }
    }

    /// Number of active instances.
    pub fn len(&self) -> usize {
        self.instances.len()
    }

    /// Whether no instances are active.
    pub fn is_empty(&self) -> bool {
        self.instances.is_empty()
    }

    /// Iterate over all active instances.
    pub fn iter(&self) -> impl Iterator<Item = &InstanceEntry<Owner, Meta>> {
        self.instances.values()
    }

    /// Look up an instance by key.
    pub fn get(&self, key: &str) -> Option<&InstanceEntry<Owner, Meta>> {
        self.instances.get(key)
    }

    /// Mutably look up an instance by key.
    pub fn get_mut(&mut self, key: &str) -> Option<&mut InstanceEntry<Owner, Meta>> {
        self.instances.get_mut(key)
    }

    /// Find the active instance key for `(kind, owner)`, if any.
    pub fn find_for_owner(&self, kind: &str, owner: &Owner) -> Option<&str> {
        self.by_owner
            .get(&(kind.to_string(), owner.clone()))
            .map(String::as_str)
    }

    /// Allocate and register a new instance for `(kind, owner)`, replacing any
    /// previous index entry for that `(kind, owner)`.
    pub fn allocate(
        &mut self,
        base_map: impl Into<String>,
        kind: impl Into<String>,
        owner: Owner,
        idle_ttl: Duration,
        now: Instant,
        meta: Meta,
    ) -> String {
        let base_map = base_map.into();
        let kind = kind.into();
        let id = self.next_id;
        self.next_id += 1;
        let key = format_instance_key(&base_map, &kind, id);
        let owner_key = (kind.clone(), owner.clone());
        let entry = InstanceEntry {
            key: key.clone(),
            base_map,
            kind,
            owner,
            created_at: now,
            empty_since: Some(now),
            idle_ttl,
            meta,
        };
        self.by_owner.insert(owner_key, key.clone());
        self.instances.insert(key.clone(), entry);
        key
    }

    /// Mark an instance as occupied (clears `empty_since`).
    pub fn mark_occupied(&mut self, key: &str) {
        if let Some(entry) = self.instances.get_mut(key) {
            entry.empty_since = None;
        }
    }

    /// Mark an instance as empty starting at `now` (idempotent if already
    /// empty so the idle timer does not reset).
    pub fn mark_empty(&mut self, key: &str, now: Instant) {
        if let Some(entry) = self.instances.get_mut(key) {
            entry.empty_since.get_or_insert(now);
        }
    }

    /// Remove and return an instance by key, cleaning up its owner index.
    pub fn remove(&mut self, key: &str) -> Option<InstanceEntry<Owner, Meta>> {
        let entry = self.instances.remove(key)?;
        let owner_key = (entry.kind.clone(), entry.owner.clone());
        if self.by_owner.get(&owner_key).map(String::as_str) == Some(key) {
            self.by_owner.remove(&owner_key);
        }
        Some(entry)
    }

    /// Reclaim all instances that have been continuously empty for at least
    /// their `idle_ttl` as of `now`.
    pub fn expire_idle(&mut self, now: Instant) -> Vec<InstanceEntry<Owner, Meta>> {
        let expired_keys: Vec<String> = self
            .instances
            .values()
            .filter(|entry| {
                entry
                    .empty_since
                    .is_some_and(|since| now.saturating_duration_since(since) >= entry.idle_ttl)
            })
            .map(|entry| entry.key.clone())
            .collect();
        expired_keys
            .into_iter()
            .filter_map(|key| self.remove(&key))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_helpers_parse_public_and_instance_keys() {
        let key = format_instance_key("arena", "tower", 7);
        assert_eq!(key, "arena@tower:7");
        assert!(is_instance_key(&key));
        assert_eq!(base_map(&key), "arena");
        assert!(!is_instance_key("arena"));
        assert_eq!(base_map("arena"), "arena");
    }

    #[test]
    fn allocate_occupy_empty_and_expire_idle() {
        let mut reg: InstanceRegistry<InstanceOwner<String, u64>, u8> = InstanceRegistry::new();
        let t0 = Instant::now();
        let owner = InstanceOwner::Player("alice".into());
        let key = reg.allocate(
            "tower_map",
            "tower",
            owner.clone(),
            Duration::from_secs(60),
            t0,
            1,
        );

        assert_eq!(reg.find_for_owner("tower", &owner), Some(key.as_str()));

        // Occupied instance does not expire even past TTL.
        reg.mark_occupied(&key);
        assert!(reg.expire_idle(t0 + Duration::from_secs(120)).is_empty());

        // Becomes empty at t1; stays alive for 59s, expires at 60s.
        let t1 = t0 + Duration::from_secs(120);
        reg.mark_empty(&key, t1);
        assert!(reg.expire_idle(t1 + Duration::from_secs(59)).is_empty());

        let expired = reg.expire_idle(t1 + Duration::from_secs(60));
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].key, key);
        assert!(reg.is_empty());
        assert!(reg.find_for_owner("tower", &owner).is_none());
    }
}
