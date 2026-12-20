//! Generic two-phase direct player-to-player trade state machine.
//!
//! `mmorpg-trade` manages pending trade invitations, active two-party trade
//! sessions, offer slots, currency amounts, and the lock -> confirm -> commit
//! handshake that prevents bait-and-switch scams:
//!
//! 1. Either player can stage/unstage items or adjust currency only while their
//!    own side is unlocked and the session is not committing.
//! 2. Unlocking resets **both** sides' `confirmed` flags so neither party can
//!    silently swap an offer after the other confirmed.
//! 3. `confirm` requires **both** sides to be locked. Once both confirm, the
//!    caller transitions the session into `committing` via `begin_commit` and
//!    performs the game's atomic inventory/currency exchange.
//! 4. Disconnecting, moving away, or cancelling tears down both pending
//!    invitations and any active session via [`TradeRegistry::cancel_for`].

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

/// Stable runtime identifier for an active trade session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TradeId(pub u64);

impl fmt::Display for TradeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "trade-{}", self.0)
    }
}

/// Configuration for [`TradeRegistry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TradeConfig {
    /// Number of item offer slots per side.
    pub max_slots: usize,
    /// Maximum currency allowed on one side of a trade.
    pub max_currency: u64,
}

impl Default for TradeConfig {
    fn default() -> Self {
        Self {
            max_slots: 24,
            max_currency: 99_999_999,
        }
    }
}

/// Errors returned by trade operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeError {
    CannotTradeSelf,
    AlreadyInTrade,
    PartnerBusy,
    NoPendingInvite,
    NotFound,
    NotParticipant,
    SlotOutOfRange,
    SlotOccupied,
    SlotEmpty,
    SideLocked,
    CurrencyOutOfRange,
    BothMustLockFirst,
    AlreadyCommitting,
}

impl fmt::Display for TradeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CannotTradeSelf => write!(f, "cannot trade with self"),
            Self::AlreadyInTrade => write!(f, "player is already in a trade"),
            Self::PartnerBusy => write!(f, "partner is already in a trade or has a pending invite"),
            Self::NoPendingInvite => write!(f, "no matching trade invitation"),
            Self::NotFound => write!(f, "trade session not found"),
            Self::NotParticipant => write!(f, "player is not part of this trade"),
            Self::SlotOutOfRange => write!(f, "trade offer slot out of range"),
            Self::SlotOccupied => write!(f, "trade offer slot is already occupied"),
            Self::SlotEmpty => write!(f, "trade offer slot is empty"),
            Self::SideLocked => write!(f, "cannot modify offers while locked"),
            Self::CurrencyOutOfRange => write!(f, "offered currency exceeds trade limit"),
            Self::BothMustLockFirst => write!(f, "both sides must lock before confirming"),
            Self::AlreadyCommitting => write!(f, "trade is already committing"),
        }
    }
}

impl std::error::Error for TradeError {}

/// One participant's staged offers and handshake flags.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradeSide<Id, Item> {
    pub id: Id,
    pub offers: Vec<Option<Item>>,
    pub currency: u64,
    pub locked: bool,
    pub confirmed: bool,
}

impl<Id, Item> TradeSide<Id, Item> {
    fn new(id: Id, max_slots: usize) -> Self {
        let mut offers = Vec::with_capacity(max_slots);
        offers.resize_with(max_slots, || None);
        Self {
            id,
            offers,
            currency: 0,
            locked: false,
            confirmed: false,
        }
    }

    /// Iterate over `(slot_index, &Item)` for all occupied offer slots.
    pub fn occupied_offers(&self) -> impl Iterator<Item = (usize, &Item)> {
        self.offers
            .iter()
            .enumerate()
            .filter_map(|(idx, item)| item.as_ref().map(|item| (idx, item)))
    }
}

/// One active two-party trade session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradeSession<Id, Item> {
    pub id: TradeId,
    pub left: TradeSide<Id, Item>,
    pub right: TradeSide<Id, Item>,
    pub committing: bool,
}

/// Borrowed `(own_side, partner_side)` pair for one participant.
pub type TradeSides<'a, Id, Item> = (&'a TradeSide<Id, Item>, &'a TradeSide<Id, Item>);
/// Mutably borrowed `(own_side, partner_side)` pair for one participant.
pub type TradeSidesMut<'a, Id, Item> = (&'a mut TradeSide<Id, Item>, &'a mut TradeSide<Id, Item>);

impl<Id: Eq, Item> TradeSession<Id, Item> {
    /// Construct a standalone trade session (useful in tests or custom flows).
    pub fn new(id: TradeId, left: Id, right: Id, max_slots: usize) -> Self {
        Self {
            id,
            left: TradeSide::new(left, max_slots),
            right: TradeSide::new(right, max_slots),
            committing: false,
        }
    }

    /// Whether `player` is one of the two participants.
    pub fn contains(&self, player: &Id) -> bool {
        &self.left.id == player || &self.right.id == player
    }

    /// Return `(own_side, partner_side)` for `player`.
    pub fn sides(&self, player: &Id) -> Option<TradeSides<'_, Id, Item>> {
        if &self.left.id == player {
            Some((&self.left, &self.right))
        } else if &self.right.id == player {
            Some((&self.right, &self.left))
        } else {
            None
        }
    }

    /// Mutably return `(own_side, partner_side)` for `player`.
    pub fn sides_mut(&mut self, player: &Id) -> Option<TradeSidesMut<'_, Id, Item>> {
        if &self.left.id == player {
            Some((&mut self.left, &mut self.right))
        } else if &self.right.id == player {
            Some((&mut self.right, &mut self.left))
        } else {
            None
        }
    }

    /// Stage `item` into `slot` for `player`. Fails if committing, locked,
    /// out of range, or occupied. Clears both sides' confirmation flags.
    pub fn set_offer(&mut self, player: &Id, slot: usize, item: Item) -> Result<(), TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        let (own, partner) = self.sides_mut(player).ok_or(TradeError::NotParticipant)?;
        if own.locked {
            return Err(TradeError::SideLocked);
        }
        let cell = own.offers.get_mut(slot).ok_or(TradeError::SlotOutOfRange)?;
        if cell.is_some() {
            return Err(TradeError::SlotOccupied);
        }
        *cell = Some(item);
        own.confirmed = false;
        partner.confirmed = false;
        Ok(())
    }

    /// Remove and return the item staged at `slot` for `player`.
    pub fn remove_offer(&mut self, player: &Id, slot: usize) -> Result<Item, TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        let (own, partner) = self.sides_mut(player).ok_or(TradeError::NotParticipant)?;
        if own.locked {
            return Err(TradeError::SideLocked);
        }
        let cell = own.offers.get_mut(slot).ok_or(TradeError::SlotOutOfRange)?;
        let item = cell.take().ok_or(TradeError::SlotEmpty)?;
        own.confirmed = false;
        partner.confirmed = false;
        Ok(item)
    }

    /// Set the offered currency for `player`, enforcing `max_currency`.
    pub fn set_currency(
        &mut self,
        player: &Id,
        amount: u64,
        max_currency: u64,
    ) -> Result<(), TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        if amount > max_currency {
            return Err(TradeError::CurrencyOutOfRange);
        }
        let (own, partner) = self.sides_mut(player).ok_or(TradeError::NotParticipant)?;
        if own.locked {
            return Err(TradeError::SideLocked);
        }
        own.currency = amount;
        own.confirmed = false;
        partner.confirmed = false;
        Ok(())
    }

    /// Lock `player`'s side so offers cannot be edited without unlocking.
    pub fn lock(&mut self, player: &Id) -> Result<(), TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        let (own, _) = self.sides_mut(player).ok_or(TradeError::NotParticipant)?;
        own.locked = true;
        Ok(())
    }

    /// Unlock `player`'s side and reset **both** sides' `confirmed` flags.
    pub fn unlock(&mut self, player: &Id) -> Result<(), TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        let (own, partner) = self.sides_mut(player).ok_or(TradeError::NotParticipant)?;
        own.locked = false;
        own.confirmed = false;
        partner.confirmed = false;
        Ok(())
    }

    /// Confirm the trade for `player`. Both sides must already be locked.
    /// Returns `Ok(true)` when **both** sides are now confirmed and ready to
    /// commit, or `Ok(false)` while waiting for the partner.
    pub fn confirm(&mut self, player: &Id) -> Result<bool, TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        let (own, partner) = self.sides_mut(player).ok_or(TradeError::NotParticipant)?;
        if !own.locked || !partner.locked {
            return Err(TradeError::BothMustLockFirst);
        }
        own.confirmed = true;
        Ok(own.confirmed && partner.confirmed)
    }

    /// Mark the session as committing so no further edits or double-commits can
    /// race with persistence.
    pub fn begin_commit(&mut self) -> Result<(), TradeError> {
        if self.committing {
            return Err(TradeError::AlreadyCommitting);
        }
        if !self.left.confirmed || !self.right.confirmed {
            return Err(TradeError::BothMustLockFirst);
        }
        self.committing = true;
        Ok(())
    }
}

/// Everything torn down when [`TradeRegistry::cancel_for`] runs for a player.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CancelOutcome<Id, Item> {
    /// `(target, requester)` pairs for any pending invitations cleared.
    pub cancelled_invites: Vec<(Id, Id)>,
    /// The active session removed, if any, so the caller can return staged
    /// items and notify both participants.
    pub cancelled_session: Option<TradeSession<Id, Item>>,
}

/// Server-wide registry of pending trade invitations and active trade sessions.
#[derive(Debug)]
pub struct TradeRegistry<Id, Item> {
    config: TradeConfig,
    /// `target -> requester`
    pending_invites: HashMap<Id, Id>,
    sessions: HashMap<TradeId, TradeSession<Id, Item>>,
    by_player: HashMap<Id, TradeId>,
    next_id: u64,
}

impl<Id: Clone + Eq + Hash, Item> Default for TradeRegistry<Id, Item> {
    fn default() -> Self {
        Self::new(TradeConfig::default())
    }
}

impl<Id: Clone + Eq + Hash, Item> TradeRegistry<Id, Item> {
    /// Create an empty trade registry.
    pub fn new(config: TradeConfig) -> Self {
        Self {
            config,
            pending_invites: HashMap::new(),
            sessions: HashMap::new(),
            by_player: HashMap::new(),
            next_id: 1,
        }
    }

    /// Active configuration.
    pub const fn config(&self) -> &TradeConfig {
        &self.config
    }

    /// Whether `player` is currently in an active trade session.
    pub fn is_in_trade(&self, player: &Id) -> bool {
        self.by_player.contains_key(player)
    }

    /// Active session ID for `player`, if any.
    pub fn session_id_for(&self, player: &Id) -> Option<TradeId> {
        self.by_player.get(player).copied()
    }

    /// Pending requester who invited `target`, if any.
    pub fn pending_invite_for(&self, target: &Id) -> Option<&Id> {
        self.pending_invites.get(target)
    }

    /// Remove and return the pending requester who invited `target`, if any.
    pub fn remove_pending_invite(&mut self, target: &Id) -> Option<Id> {
        self.pending_invites.remove(target)
    }

    /// Whether `requester` or `target` is involved in any pending invitation
    /// other than `(target <- requester)`.
    pub fn has_conflicting_invite(&self, requester: &Id, target: &Id) -> bool {
        self.pending_invites
            .iter()
            .any(|(pending_target, pending_requester)| {
                (pending_target == requester
                    || pending_requester == requester
                    || pending_target == target
                    || pending_requester == target)
                    && !(pending_target == target && pending_requester == requester)
            })
    }

    /// Drain all pending invitations involving `player`, returning
    /// `(target, requester)` pairs.
    pub fn drain_pending_invites_for(&mut self, player: &Id) -> Vec<(Id, Id)> {
        let cancelled: Vec<(Id, Id)> = self
            .pending_invites
            .iter()
            .filter(|(target, requester)| *target == player || *requester == player)
            .map(|(target, requester)| (target.clone(), requester.clone()))
            .collect();
        for (target, _) in &cancelled {
            self.pending_invites.remove(target);
        }
        cancelled
    }

    /// Send a trade invitation from `requester` to `target`. Re-sending the
    /// exact same `(requester, target)` invitation is idempotent.
    pub fn invite(&mut self, requester: Id, target: Id) -> Result<(), TradeError> {
        if requester == target {
            return Err(TradeError::CannotTradeSelf);
        }
        if self.is_in_trade(&requester) {
            return Err(TradeError::AlreadyInTrade);
        }
        if self.is_in_trade(&target) || self.has_conflicting_invite(&requester, &target) {
            return Err(TradeError::PartnerBusy);
        }
        self.pending_invites.insert(target, requester);
        Ok(())
    }

    /// Accept a pending invitation from `requester` to `target`, creating an
    /// active trade session.
    pub fn accept_invite(&mut self, target: &Id, requester: &Id) -> Result<TradeId, TradeError> {
        let Some(pending_requester) = self.pending_invites.get(target) else {
            return Err(TradeError::NoPendingInvite);
        };
        if pending_requester != requester {
            return Err(TradeError::NoPendingInvite);
        }
        if self.is_in_trade(target) || self.is_in_trade(requester) {
            return Err(TradeError::AlreadyInTrade);
        }
        self.pending_invites.remove(target);
        let id = TradeId(self.next_id);
        self.next_id += 1;
        let session = TradeSession {
            id,
            left: TradeSide::new(requester.clone(), self.config.max_slots),
            right: TradeSide::new(target.clone(), self.config.max_slots),
            committing: false,
        };
        self.by_player.insert(requester.clone(), id);
        self.by_player.insert(target.clone(), id);
        self.sessions.insert(id, session);
        Ok(id)
    }

    /// Look up a session by ID.
    pub fn get(&self, id: TradeId) -> Option<&TradeSession<Id, Item>> {
        self.sessions.get(&id)
    }

    /// Mutably look up a session by ID.
    pub fn get_mut(&mut self, id: TradeId) -> Option<&mut TradeSession<Id, Item>> {
        self.sessions.get_mut(&id)
    }

    /// Look up the active trade session for `player`.
    pub fn find_by_player(&self, player: &Id) -> Option<&TradeSession<Id, Item>> {
        let id = *self.by_player.get(player)?;
        self.sessions.get(&id)
    }

    /// Mutably look up the active trade session for `player`.
    pub fn find_by_player_mut(&mut self, player: &Id) -> Option<&mut TradeSession<Id, Item>> {
        let id = *self.by_player.get(player)?;
        self.sessions.get_mut(&id)
    }

    /// Remove an active session by ID (e.g. after commit completes).
    pub fn remove_session(&mut self, id: TradeId) -> Option<TradeSession<Id, Item>> {
        let session = self.sessions.remove(&id)?;
        self.by_player.remove(&session.left.id);
        self.by_player.remove(&session.right.id);
        Some(session)
    }

    /// Cancel all pending invitations and any active trade session involving
    /// `player` (e.g. on disconnect, map change, or explicit cancel).
    pub fn cancel_for(&mut self, player: &Id) -> CancelOutcome<Id, Item> {
        let cancelled_invites: Vec<(Id, Id)> = self
            .pending_invites
            .iter()
            .filter(|(target, requester)| *target == player || *requester == player)
            .map(|(target, requester)| (target.clone(), requester.clone()))
            .collect();
        for (target, _) in &cancelled_invites {
            self.pending_invites.remove(target);
        }
        let cancelled_session = self
            .by_player
            .get(player)
            .copied()
            .and_then(|id| self.remove_session(id));
        CancelOutcome {
            cancelled_invites,
            cancelled_session,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_two_phase_handshake_and_anti_tamper_unlock() {
        let mut reg: TradeRegistry<String, &'static str> = TradeRegistry::default();
        let max_gold = reg.config().max_currency;

        reg.invite("alice".into(), "bob".into()).unwrap();
        let tid = reg
            .accept_invite(&"bob".to_string(), &"alice".to_string())
            .unwrap();

        let s = reg.get_mut(tid).unwrap();
        s.set_offer(&"alice".to_string(), 0, "sword").unwrap();
        s.set_currency(&"bob".to_string(), 500, max_gold).unwrap();

        // Cannot confirm before both lock.
        assert_eq!(
            s.confirm(&"alice".to_string()),
            Err(TradeError::BothMustLockFirst)
        );

        s.lock(&"alice".to_string()).unwrap();
        // Locked side cannot edit.
        assert_eq!(
            s.set_offer(&"alice".to_string(), 1, "shield"),
            Err(TradeError::SideLocked)
        );
        // Still cannot confirm until partner also locks.
        assert_eq!(
            s.confirm(&"alice".to_string()),
            Err(TradeError::BothMustLockFirst)
        );

        s.lock(&"bob".to_string()).unwrap();
        assert_eq!(s.confirm(&"alice".to_string()), Ok(false));

        // Bob unlocks to try to tamper: Alice's confirmation MUST be cleared.
        s.unlock(&"bob".to_string()).unwrap();
        assert!(!s.left.confirmed);
        assert!(!s.right.confirmed);

        // Re-lock and both confirm.
        s.set_currency(&"bob".to_string(), 600, max_gold).unwrap();
        s.lock(&"bob".to_string()).unwrap();
        assert_eq!(s.confirm(&"alice".to_string()), Ok(false));
        assert_eq!(s.confirm(&"bob".to_string()), Ok(true));

        s.begin_commit().unwrap();
        assert_eq!(
            s.unlock(&"bob".to_string()),
            Err(TradeError::AlreadyCommitting)
        );
        let done = reg.remove_session(tid).unwrap();
        assert_eq!(done.right.currency, 600);
        assert!(!reg.is_in_trade(&"alice".to_string()));
    }

    #[test]
    fn cancel_for_clears_invites_and_active_session() {
        let mut reg: TradeRegistry<u64, u32> = TradeRegistry::default();
        reg.invite(1, 2).unwrap();
        let out = reg.cancel_for(&1);
        assert_eq!(out.cancelled_invites, vec![(2, 1)]);
        assert!(out.cancelled_session.is_none());

        reg.invite(1, 2).unwrap();
        let tid = reg.accept_invite(&2, &1).unwrap();
        reg.get_mut(tid).unwrap().set_offer(&1, 0, 99).unwrap();

        let out = reg.cancel_for(&2);
        assert!(out.cancelled_invites.is_empty());
        let sess = out.cancelled_session.unwrap();
        assert_eq!(sess.id, tid);
        assert_eq!(sess.left.offers[0], Some(99));
        assert!(!reg.is_in_trade(&1));
        assert!(!reg.is_in_trade(&2));
    }
}
