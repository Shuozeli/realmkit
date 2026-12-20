//! Generic server-authoritative MMORPG party / group state machine.
//!
//! `mmorpg-party` owns roster membership, leadership, reconnect grace periods,
//! round-robin rotation, and O(1) reverse lookup by member ID. It is completely
//! decoupled from any game's player struct, wire protocol, or transport:
//!
//! - `Id`: player/character identifier (e.g. `String`, `u64`, `Uuid`).
//! - `M`: game-defined per-member snapshot metadata (level, HP, class, ...),
//!   or `()` if none is needed.
//! - `P`: game-defined party settings/policy (exp share mode, loot mode, ...),
//!   or `()` if none is needed.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::time::{Duration, Instant};

/// Stable runtime identity for a party. Survives leadership transfers and
/// member renames.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartyId(pub u64);

impl fmt::Display for PartyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "party-{}", self.0)
    }
}

/// Configuration for [`PartyRegistry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartyConfig {
    /// Maximum total slots (present + absent in grace period).
    pub max_size: usize,
    /// How long a disconnected member keeps their slot before expiring.
    pub grace_period: Duration,
}

impl Default for PartyConfig {
    fn default() -> Self {
        Self {
            max_size: 6,
            grace_period: Duration::from_secs(60),
        }
    }
}

/// Errors returned by party mutations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartyError {
    /// The target party does not exist.
    NotFound,
    /// The player is already a member (or in an absent grace slot) of a party.
    AlreadyInParty,
    /// The party has reached `max_size` (counting absent grace slots).
    PartyFull,
    /// Only the party leader may perform this action.
    NotLeader,
    /// The target is not in this party.
    NotMember,
    /// The leader cannot kick themselves (use `remove_member` or `disband`).
    CannotKickSelf,
}

impl fmt::Display for PartyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => write!(f, "party not found"),
            Self::AlreadyInParty => write!(f, "player is already in a party"),
            Self::PartyFull => write!(f, "party is full"),
            Self::NotLeader => write!(f, "only the party leader can do that"),
            Self::NotMember => write!(f, "player is not a member of this party"),
            Self::CannotKickSelf => write!(f, "leader cannot kick themselves"),
        }
    }
}

impl std::error::Error for PartyError {}

/// One present member in a [`Party`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberEntry<Id, M> {
    pub id: Id,
    pub meta: M,
}

/// One disconnected member holding their slot during the reconnect grace period.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbsentEntry<Id, M> {
    pub id: Id,
    pub meta: M,
    /// Position in `members` when they disconnected.
    pub index: usize,
    /// Whether they led the party when they dropped; leadership returns to
    /// them if they reconnect before `deadline`.
    pub was_leader: bool,
    pub deadline: Instant,
}

/// One entry in the display-ordered roster (present and absent interleaved at
/// their original positions).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RosterSlot<'a, Id, M> {
    pub id: &'a Id,
    pub meta: &'a M,
    pub is_absent: bool,
}

/// Result of removing or kicking a member from a party.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaveOutcome<Id> {
    pub party_id: PartyId,
    /// `None` when the party dissolved (no present members left).
    pub new_leader: Option<Id>,
    /// Remaining present member IDs to notify (empty if dissolved).
    pub remaining_present: Vec<Id>,
    /// Absent member IDs that were also cleared if the party dissolved.
    pub cleared_absent: Vec<Id>,
}

/// Result of moving a disconnected member into the reconnect grace period.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbsenceOutcome<Id> {
    pub party_id: PartyId,
    /// Current leader (may have temporarily shifted to another present member).
    pub leader: Id,
    /// Present member IDs still in the party to notify.
    pub remaining_present: Vec<Id>,
}

/// Result of restoring a reconnecting member from the grace period.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreOutcome<Id> {
    pub party_id: PartyId,
    pub restored_leader: bool,
    pub present_members: Vec<Id>,
}

/// One grace period that expired in [`PartyRegistry::expire_absent`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpiredAbsence<Id> {
    pub party_id: PartyId,
    pub id: Id,
    pub was_leader: bool,
    /// Present members left in the party, or empty if the party dissolved.
    pub remaining_present: Vec<Id>,
    pub dissolved: bool,
}

/// One active party.
#[derive(Clone, Debug)]
pub struct Party<Id, M = (), P = ()> {
    id: PartyId,
    leader: Id,
    members: Vec<MemberEntry<Id, M>>,
    absent: Vec<AbsentEntry<Id, M>>,
    pub policy: P,
    round_robin_cursor: Option<Id>,
}

impl<Id: Clone + Eq, M, P> Party<Id, M, P> {
    /// Stable runtime identity of this party.
    pub const fn id(&self) -> PartyId {
        self.id
    }

    /// Current leader ID.
    pub fn leader(&self) -> &Id {
        &self.leader
    }

    /// Present members in join order.
    pub fn members(&self) -> &[MemberEntry<Id, M>] {
        &self.members
    }

    /// Mutable slice of present members (for updating live stats like HP/level).
    pub fn members_mut(&mut self) -> &mut [MemberEntry<Id, M>] {
        &mut self.members
    }

    /// Disconnected members currently holding grace slots.
    pub fn absent(&self) -> &[AbsentEntry<Id, M>] {
        &self.absent
    }

    /// Total occupied slots (present + absent).
    pub fn occupied_slots(&self) -> usize {
        self.members.len() + self.absent.len()
    }

    /// Whether `id` is currently a present member.
    pub fn contains_present(&self, id: &Id) -> bool {
        self.members.iter().any(|m| &m.id == id)
    }

    /// Present member IDs in join order.
    pub fn present_ids(&self) -> Vec<Id> {
        self.members.iter().map(|m| m.id.clone()).collect()
    }

    /// Look up one present member's metadata.
    pub fn member(&self, id: &Id) -> Option<&MemberEntry<Id, M>> {
        self.members.iter().find(|m| &m.id == id)
    }

    /// Mutably look up one present member's metadata.
    pub fn member_mut(&mut self, id: &Id) -> Option<&mut MemberEntry<Id, M>> {
        self.members.iter_mut().find(|m| &m.id == id)
    }

    /// Return the combined display roster with absent members reinserted at
    /// their saved slot indices.
    pub fn display_roster(&self) -> Vec<RosterSlot<'_, Id, M>> {
        let mut slots: Vec<RosterSlot<'_, Id, M>> = self
            .members
            .iter()
            .map(|m| RosterSlot {
                id: &m.id,
                meta: &m.meta,
                is_absent: false,
            })
            .collect();
        let mut absent: Vec<&AbsentEntry<Id, M>> = self.absent.iter().collect();
        absent.sort_by_key(|a| a.index);
        for a in absent {
            let at = a.index.min(slots.len());
            slots.insert(
                at,
                RosterSlot {
                    id: &a.id,
                    meta: &a.meta,
                    is_absent: true,
                },
            );
        }
        slots
    }

    /// Advance and return the next present member ID in round-robin order.
    pub fn next_round_robin(&mut self) -> Option<Id> {
        if self.members.is_empty() {
            return None;
        }
        let current = match &self.round_robin_cursor {
            Some(cursor) if self.contains_present(cursor) => cursor.clone(),
            _ => self.members[0].id.clone(),
        };
        if let Some(pos) = self.members.iter().position(|m| m.id == current) {
            let next = (pos + 1) % self.members.len();
            self.round_robin_cursor = Some(self.members[next].id.clone());
        }
        Some(current)
    }
}

/// Server-wide registry of all active parties, with O(1) lookup by party ID
/// or member ID.
#[derive(Debug)]
pub struct PartyRegistry<Id, M = (), P = ()> {
    config: PartyConfig,
    parties: HashMap<PartyId, Party<Id, M, P>>,
    member_index: HashMap<Id, PartyId>,
    absent_index: HashMap<Id, PartyId>,
    next_id: u64,
}

impl<Id: Clone + Eq + Hash, M, P: Default> Default for PartyRegistry<Id, M, P> {
    fn default() -> Self {
        Self::new(PartyConfig::default())
    }
}

impl<Id: Clone + Eq + Hash, M, P: Default> PartyRegistry<Id, M, P> {
    /// Create an empty registry with the given configuration.
    pub fn new(config: PartyConfig) -> Self {
        Self {
            config,
            parties: HashMap::new(),
            member_index: HashMap::new(),
            absent_index: HashMap::new(),
            next_id: 1,
        }
    }

    /// Active configuration.
    pub const fn config(&self) -> &PartyConfig {
        &self.config
    }

    /// Number of active parties.
    pub fn len(&self) -> usize {
        self.parties.len()
    }

    /// Whether there are no active parties.
    pub fn is_empty(&self) -> bool {
        self.parties.is_empty()
    }

    /// Iterate over all active parties.
    pub fn iter(&self) -> impl Iterator<Item = &Party<Id, M, P>> {
        self.parties.values()
    }

    /// Look up a party by ID.
    pub fn get(&self, id: PartyId) -> Option<&Party<Id, M, P>> {
        self.parties.get(&id)
    }

    /// Mutably look up a party by ID.
    pub fn get_mut(&mut self, id: PartyId) -> Option<&mut Party<Id, M, P>> {
        self.parties.get_mut(&id)
    }

    /// Look up the party that a present member belongs to.
    pub fn find_by_member(&self, member_id: &Id) -> Option<&Party<Id, M, P>> {
        let party_id = *self.member_index.get(member_id)?;
        self.parties.get(&party_id)
    }

    /// Mutably look up the party that a present member belongs to.
    pub fn find_by_member_mut(&mut self, member_id: &Id) -> Option<&mut Party<Id, M, P>> {
        let party_id = *self.member_index.get(member_id)?;
        self.parties.get_mut(&party_id)
    }

    /// Whether `id` is currently holding an absent reconnect grace slot.
    pub fn is_absent(&self, id: &Id) -> bool {
        self.absent_index.contains_key(id)
    }

    /// Whether `id` is currently in any party (present or absent in grace).
    pub fn is_in_party(&self, id: &Id) -> bool {
        self.member_index.contains_key(id) || self.absent_index.contains_key(id)
    }

    /// Create a new single-member party led by `leader_id`.
    pub fn create(&mut self, leader_id: Id, leader_meta: M) -> Result<PartyId, PartyError> {
        if self.is_in_party(&leader_id) {
            return Err(PartyError::AlreadyInParty);
        }
        let party_id = PartyId(self.next_id);
        self.next_id += 1;
        let party = Party {
            id: party_id,
            leader: leader_id.clone(),
            members: vec![MemberEntry {
                id: leader_id.clone(),
                meta: leader_meta,
            }],
            absent: Vec::new(),
            policy: P::default(),
            round_robin_cursor: Some(leader_id.clone()),
        };
        self.member_index.insert(leader_id, party_id);
        self.parties.insert(party_id, party);
        Ok(party_id)
    }

    /// Add a new member to an existing party.
    pub fn add_member(
        &mut self,
        party_id: PartyId,
        member_id: Id,
        member_meta: M,
    ) -> Result<(), PartyError> {
        if self.is_in_party(&member_id) {
            return Err(PartyError::AlreadyInParty);
        }
        let party = self
            .parties
            .get_mut(&party_id)
            .ok_or(PartyError::NotFound)?;
        if party.occupied_slots() >= self.config.max_size {
            return Err(PartyError::PartyFull);
        }
        party.members.push(MemberEntry {
            id: member_id.clone(),
            meta: member_meta,
        });
        self.member_index.insert(member_id, party_id);
        Ok(())
    }

    /// Remove a present member from their party. Auto-promotes the next
    /// present member if the leader left, or dissolves the party if no present
    /// members remain.
    pub fn remove_member(&mut self, member_id: &Id) -> Option<LeaveOutcome<Id>> {
        let party_id = self.member_index.remove(member_id)?;
        let party = self.parties.get_mut(&party_id)?;
        party.members.retain(|m| &m.id != member_id);

        if party.members.is_empty() {
            let dissolved = self.parties.remove(&party_id)?;
            let cleared_absent: Vec<Id> = dissolved
                .absent
                .into_iter()
                .map(|a| {
                    self.absent_index.remove(&a.id);
                    a.id
                })
                .collect();
            return Some(LeaveOutcome {
                party_id,
                new_leader: None,
                remaining_present: Vec::new(),
                cleared_absent,
            });
        }

        if &party.leader == member_id {
            party.leader = party.members[0].id.clone();
        }
        let new_leader = Some(party.leader.clone());
        let remaining_present = party.present_ids();
        Some(LeaveOutcome {
            party_id,
            new_leader,
            remaining_present,
            cleared_absent: Vec::new(),
        })
    }

    /// Kick a present or absent member (leader-only).
    pub fn kick_member(
        &mut self,
        actor_id: &Id,
        target_id: &Id,
    ) -> Result<LeaveOutcome<Id>, PartyError> {
        let party_id = *self
            .member_index
            .get(actor_id)
            .ok_or(PartyError::NotFound)?;
        let (is_leader, is_present, is_absent) = {
            let party = self.parties.get(&party_id).ok_or(PartyError::NotFound)?;
            (
                &party.leader == actor_id,
                party.contains_present(target_id),
                party.absent.iter().any(|a| &a.id == target_id),
            )
        };
        if !is_leader {
            return Err(PartyError::NotLeader);
        }
        if actor_id == target_id {
            return Err(PartyError::CannotKickSelf);
        }
        if is_present {
            return self.remove_member(target_id).ok_or(PartyError::NotMember);
        }
        if is_absent {
            let party = self
                .parties
                .get_mut(&party_id)
                .ok_or(PartyError::NotFound)?;
            party.absent.retain(|a| &a.id != target_id);
            self.absent_index.remove(target_id);
            return Ok(LeaveOutcome {
                party_id,
                new_leader: Some(party.leader.clone()),
                remaining_present: party.present_ids(),
                cleared_absent: vec![target_id.clone()],
            });
        }
        Err(PartyError::NotMember)
    }

    /// Transfer leadership to another present member (leader-only).
    pub fn transfer_leader(
        &mut self,
        actor_id: &Id,
        new_leader_id: &Id,
    ) -> Result<PartyId, PartyError> {
        let party_id = *self
            .member_index
            .get(actor_id)
            .ok_or(PartyError::NotFound)?;
        let party = self
            .parties
            .get_mut(&party_id)
            .ok_or(PartyError::NotFound)?;
        if &party.leader != actor_id {
            return Err(PartyError::NotLeader);
        }
        if !party.contains_present(new_leader_id) {
            return Err(PartyError::NotMember);
        }
        party.leader = new_leader_id.clone();
        // Explicit transfer overrides any absent former leader's claim.
        for a in &mut party.absent {
            a.was_leader = false;
        }
        Ok(party_id)
    }

    /// Disband the party (leader-only). Returns all present member IDs.
    pub fn disband(&mut self, actor_id: &Id) -> Result<Vec<Id>, PartyError> {
        let party_id = *self
            .member_index
            .get(actor_id)
            .ok_or(PartyError::NotFound)?;
        let is_leader = self
            .parties
            .get(&party_id)
            .is_some_and(|p| &p.leader == actor_id);
        if !is_leader {
            return Err(PartyError::NotLeader);
        }
        let party = self.parties.remove(&party_id).ok_or(PartyError::NotFound)?;
        let present: Vec<Id> = party
            .members
            .into_iter()
            .map(|m| {
                self.member_index.remove(&m.id);
                m.id
            })
            .collect();
        for a in party.absent {
            self.absent_index.remove(&a.id);
        }
        Ok(present)
    }

    /// Move a disconnected member into the reconnect grace period using the
    /// registry's configured `grace_period`.
    pub fn mark_absent(&mut self, member_id: &Id, now: Instant) -> Option<AbsenceOutcome<Id>> {
        self.mark_absent_with_grace(member_id, now, self.config.grace_period)
    }

    /// Move a disconnected member into the reconnect grace period with an
    /// explicit `grace` duration.
    ///
    /// If the leader disconnected and other present members remain, leadership
    /// shifts temporarily to the first present member; `was_leader = true` is
    /// recorded so reconnecting before the deadline restores leadership.
    pub fn mark_absent_with_grace(
        &mut self,
        member_id: &Id,
        now: Instant,
        grace: Duration,
    ) -> Option<AbsenceOutcome<Id>> {
        let party_id = self.member_index.remove(member_id)?;
        let party = self.parties.get_mut(&party_id)?;
        let index = party.members.iter().position(|m| &m.id == member_id)?;
        let entry = party.members.remove(index);
        let was_leader = &party.leader == member_id;
        if was_leader {
            if let Some(next) = party.members.first() {
                party.leader = next.id.clone();
            }
        }
        party.absent.push(AbsentEntry {
            id: entry.id,
            meta: entry.meta,
            index,
            was_leader,
            deadline: now + grace,
        });
        self.absent_index.insert(member_id.clone(), party_id);
        Some(AbsenceOutcome {
            party_id,
            leader: party.leader.clone(),
            remaining_present: party.present_ids(),
        })
    }

    /// Restore a reconnecting member from their grace slot with updated
    /// metadata. Reinserts them at their saved slot index and restores
    /// leadership if `was_leader` was set (or if nobody else is present).
    pub fn restore_absent(&mut self, member_id: &Id, fresh_meta: M) -> Option<RestoreOutcome<Id>> {
        let party_id = self.absent_index.remove(member_id)?;
        let party = self.parties.get_mut(&party_id)?;
        let pos = party.absent.iter().position(|a| &a.id == member_id)?;
        let absent = party.absent.remove(pos);
        let restore_lead = absent.was_leader || party.members.is_empty();
        let insert_at = absent.index.min(party.members.len());
        party.members.insert(
            insert_at,
            MemberEntry {
                id: absent.id.clone(),
                meta: fresh_meta,
            },
        );
        self.member_index.insert(absent.id.clone(), party_id);
        if restore_lead {
            party.leader = absent.id;
        }
        Some(RestoreOutcome {
            party_id,
            restored_leader: restore_lead,
            present_members: party.present_ids(),
        })
    }

    /// Expire all grace periods whose deadline is `<= now`. Dissolves any
    /// party that has neither present nor remaining absent members.
    pub fn expire_absent(&mut self, now: Instant) -> Vec<ExpiredAbsence<Id>> {
        let mut expired = Vec::new();
        let mut to_remove_parties = Vec::new();

        for (&party_id, party) in &mut self.parties {
            let mut i = 0;
            while i < party.absent.len() {
                if party.absent[i].deadline <= now {
                    let entry = party.absent.remove(i);
                    self.absent_index.remove(&entry.id);
                    let dissolved = party.members.is_empty() && party.absent.is_empty();
                    let remaining_present = party.present_ids();
                    expired.push(ExpiredAbsence {
                        party_id,
                        id: entry.id,
                        was_leader: entry.was_leader,
                        remaining_present,
                        dissolved,
                    });
                } else {
                    i += 1;
                }
            }
            if party.members.is_empty() && party.absent.is_empty() {
                to_remove_parties.push(party_id);
            }
        }

        for party_id in to_remove_parties {
            self.parties.remove(&party_id);
        }
        expired
    }

    /// Rekey a present member (e.g. after a character rename) without altering
    /// party identity, slot order, or leadership.
    pub fn rekey_member(&mut self, old_id: &Id, new_id: Id) -> Option<PartyId> {
        if old_id == &new_id || self.is_in_party(&new_id) {
            return None;
        }
        let party_id = self.member_index.remove(old_id)?;
        let party = self.parties.get_mut(&party_id)?;
        let member = party.members.iter_mut().find(|m| &m.id == old_id)?;
        member.id = new_id.clone();
        if &party.leader == old_id {
            party.leader = new_id.clone();
        }
        if party.round_robin_cursor.as_ref() == Some(old_id) {
            party.round_robin_cursor = Some(new_id.clone());
        }
        self.member_index.insert(new_id, party_id);
        Some(party_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_join_full_and_leave_promotes_leader() {
        let mut reg: PartyRegistry<String> = PartyRegistry::new(PartyConfig {
            max_size: 3,
            grace_period: Duration::from_secs(60),
        });

        let pid = reg.create("alice".into(), ()).unwrap();
        assert_eq!(
            reg.create("alice".into(), ()),
            Err(PartyError::AlreadyInParty)
        );

        reg.add_member(pid, "bob".into(), ()).unwrap();
        reg.add_member(pid, "carol".into(), ()).unwrap();
        assert_eq!(
            reg.add_member(pid, "dave".into(), ()),
            Err(PartyError::PartyFull)
        );

        let outcome = reg.remove_member(&"alice".to_string()).unwrap();
        assert_eq!(outcome.party_id, pid);
        assert_eq!(outcome.new_leader.as_deref(), Some("bob"));
        assert_eq!(outcome.remaining_present, vec!["bob", "carol"]);
        assert_eq!(reg.get(pid).unwrap().leader(), "bob");
    }

    #[test]
    fn kick_and_transfer_enforce_leader_only() {
        let mut reg: PartyRegistry<u64> = PartyRegistry::default();
        let pid = reg.create(1, ()).unwrap();
        reg.add_member(pid, 2, ()).unwrap();
        reg.add_member(pid, 3, ()).unwrap();

        assert_eq!(reg.kick_member(&2, &3), Err(PartyError::NotLeader));
        assert_eq!(reg.kick_member(&1, &1), Err(PartyError::CannotKickSelf));
        assert_eq!(reg.transfer_leader(&2, &3), Err(PartyError::NotLeader));

        let kicked = reg.kick_member(&1, &3).unwrap();
        assert_eq!(kicked.remaining_present, vec![1, 2]);
        assert!(!reg.is_in_party(&3));

        reg.transfer_leader(&1, &2).unwrap();
        assert_eq!(reg.get(pid).unwrap().leader(), &2);

        let present = reg.disband(&2).unwrap();
        assert_eq!(present, vec![1, 2]);
        assert!(reg.is_empty());
    }

    #[test]
    fn leader_can_kick_absent_member() {
        let mut reg: PartyRegistry<String> = PartyRegistry::default();
        let t0 = Instant::now();
        let pid = reg.create("alice".into(), ()).unwrap();
        reg.add_member(pid, "bob".into(), ()).unwrap();
        reg.mark_absent(&"bob".to_string(), t0).unwrap();

        let kicked = reg
            .kick_member(&"alice".to_string(), &"bob".to_string())
            .unwrap();
        assert_eq!(kicked.party_id, pid);
        assert_eq!(kicked.remaining_present, vec!["alice"]);
        assert_eq!(kicked.cleared_absent, vec!["bob"]);
        assert!(!reg.is_absent(&"bob".to_string()));
        assert!(reg.restore_absent(&"bob".to_string(), ()).is_none());
    }

    #[test]
    fn absent_grace_preserves_slot_and_restores_leadership() {
        let mut reg: PartyRegistry<String, u32> = PartyRegistry::new(PartyConfig {
            max_size: 2,
            grace_period: Duration::from_secs(60),
        });
        let t0 = Instant::now();
        let pid = reg.create("alice".into(), 100).unwrap();
        reg.add_member(pid, "bob".into(), 90).unwrap();

        // Alice (leader) drops: Bob becomes temp leader, Alice keeps slot 0.
        let abs = reg.mark_absent(&"alice".to_string(), t0).unwrap();
        assert_eq!(abs.leader, "bob");
        assert_eq!(abs.remaining_present, vec!["bob"]);
        // Party is still full because Alice's grace slot is reserved.
        assert_eq!(
            reg.add_member(pid, "carol".into(), 80),
            Err(PartyError::PartyFull)
        );
        // Display roster shows Alice at index 0 (absent), Bob at index 1 (present).
        let roster = reg.get(pid).unwrap().display_roster();
        assert_eq!(roster.len(), 2);
        assert_eq!(
            (roster[0].id.as_str(), roster[0].is_absent),
            ("alice", true)
        );
        assert_eq!((roster[1].id.as_str(), roster[1].is_absent), ("bob", false));

        // Alice reconnects within grace: restored to index 0 and leader again.
        let res = reg.restore_absent(&"alice".to_string(), 105).unwrap();
        assert!(res.restored_leader);
        assert_eq!(res.present_members, vec!["alice", "bob"]);
        assert_eq!(reg.get(pid).unwrap().leader(), "alice");
        assert_eq!(
            reg.get(pid)
                .unwrap()
                .member(&"alice".to_string())
                .unwrap()
                .meta,
            105
        );
    }

    #[test]
    fn expire_absent_frees_slot_and_dissolves_empty_party() {
        let mut reg: PartyRegistry<String> = PartyRegistry::new(PartyConfig {
            max_size: 2,
            grace_period: Duration::from_secs(60),
        });
        let t0 = Instant::now();
        let pid = reg.create("solo".into(), ()).unwrap();
        reg.mark_absent(&"solo".to_string(), t0).unwrap();

        assert!(reg.expire_absent(t0 + Duration::from_secs(59)).is_empty());
        let expired = reg.expire_absent(t0 + Duration::from_secs(60));
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].party_id, pid);
        assert!(expired[0].dissolved);
        assert!(reg.is_empty());
        assert!(!reg.is_in_party(&"solo".to_string()));
    }

    #[test]
    fn round_robin_and_rekey_stay_consistent() {
        let mut reg: PartyRegistry<String> = PartyRegistry::default();
        let pid = reg.create("a".into(), ()).unwrap();
        reg.add_member(pid, "b".into(), ()).unwrap();

        let p = reg.get_mut(pid).unwrap();
        assert_eq!(p.next_round_robin().as_deref(), Some("a"));
        assert_eq!(p.next_round_robin().as_deref(), Some("b"));

        reg.rekey_member(&"a".to_string(), "a2".into()).unwrap();
        assert_eq!(
            reg.find_by_member(&"a2".to_string()).unwrap().leader(),
            "a2"
        );
        assert_eq!(
            reg.get_mut(pid).unwrap().next_round_robin().as_deref(),
            Some("a2")
        );
    }
}
