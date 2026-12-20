//! Generic server-authoritative MMORPG guild / clan registry.
//!
//! `mmorpg-guild` owns guild membership, insertion-ordered rosters, role
//! permissions, expiring invitations and applications, notice boards,
//! leadership transfer, member rekeying, and O(1) reverse lookup by member ID.
//!
//! All timestamps are caller-supplied millisecond integers (`u64`) so tests are
//! completely deterministic and zero system clocks are touched.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

/// Role hierarchy inside a guild.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum GuildRole {
    #[default]
    Member,
    Officer,
    Deputy,
    Master,
}

impl GuildRole {
    /// Whether this role can invite players or approve applications.
    pub const fn can_recruit(self) -> bool {
        matches!(self, Self::Master | Self::Deputy | Self::Officer)
    }

    /// Whether this role can kick `target`.
    pub const fn can_kick(self, target: Self) -> bool {
        matches!(
            (self, target),
            (Self::Master, Self::Deputy | Self::Officer | Self::Member)
                | (Self::Deputy, Self::Officer | Self::Member)
        )
    }

    /// Whether this role can post or remove guild notices.
    pub const fn can_manage_notices(self) -> bool {
        matches!(self, Self::Master | Self::Deputy)
    }

    /// Whether this role can change another member's role (only the master).
    pub const fn can_assign_role(self) -> bool {
        matches!(self, Self::Master)
    }
}

/// Configuration for [`GuildRegistry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GuildConfig {
    /// Default TTL in milliseconds for pending invitations and applications.
    pub capability_ttl_ms: u64,
    /// Maximum notices retained per guild (oldest dropped on overflow).
    pub max_notices: usize,
}

impl Default for GuildConfig {
    fn default() -> Self {
        Self {
            capability_ttl_ms: 60_000,
            max_notices: 20,
        }
    }
}

/// Errors returned by guild mutations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuildError {
    GuildAlreadyExists,
    GuildNotFound,
    AlreadyInGuild,
    NotInGuild,
    NotMember,
    PermissionDenied,
    GuildFull,
    MasterMustTransferOrDisband,
    NoPendingCapability,
    CapabilityExpired,
    CannotTargetSelf,
}

impl fmt::Display for GuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GuildAlreadyExists => write!(f, "guild already exists"),
            Self::GuildNotFound => write!(f, "guild not found"),
            Self::AlreadyInGuild => write!(f, "player is already in a guild"),
            Self::NotInGuild => write!(f, "player is not in a guild"),
            Self::NotMember => write!(f, "target is not a member of this guild"),
            Self::PermissionDenied => write!(f, "insufficient guild role"),
            Self::GuildFull => write!(f, "guild has reached its member capacity"),
            Self::MasterMustTransferOrDisband => {
                write!(f, "guild master must transfer leadership or disband")
            }
            Self::NoPendingCapability => write!(f, "no pending invitation or application"),
            Self::CapabilityExpired => write!(f, "invitation or application has expired"),
            Self::CannotTargetSelf => write!(f, "cannot perform this action on self"),
        }
    }
}

impl std::error::Error for GuildError {}

/// One member entry inside a [`Guild`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuildMemberEntry<PlayerId, MemberMeta> {
    pub id: PlayerId,
    pub role: GuildRole,
    pub meta: MemberMeta,
}

/// One notice on a guild's notice board.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuildNotice<PlayerId> {
    pub id: u64,
    pub author: PlayerId,
    pub text: String,
    pub created_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingCapability<PlayerId> {
    actor: PlayerId,
    expires_at_ms: u64,
}

/// One guild with ordered roster, role lookup, notice board, and game metadata.
#[derive(Clone, Debug)]
pub struct Guild<GuildId, PlayerId, MemberMeta = (), GuildMeta = ()> {
    pub id: GuildId,
    master: PlayerId,
    max_members: usize,
    members: HashMap<PlayerId, GuildMemberEntry<PlayerId, MemberMeta>>,
    member_order: Vec<PlayerId>,
    notices: Vec<GuildNotice<PlayerId>>,
    next_notice_id: u64,
    pub meta: GuildMeta,
}

impl<GuildId, PlayerId: Clone + Eq + Hash, MemberMeta, GuildMeta>
    Guild<GuildId, PlayerId, MemberMeta, GuildMeta>
{
    /// Current guild master ID.
    pub fn master(&self) -> &PlayerId {
        &self.master
    }

    /// Configured member capacity for this guild.
    pub const fn max_members(&self) -> usize {
        self.max_members
    }

    /// Update the guild's member capacity (e.g. on guild level-up).
    pub fn set_max_members(&mut self, max_members: usize) {
        self.max_members = max_members;
    }

    /// Number of current members.
    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    /// Whether the guild is at or above capacity.
    pub fn is_full(&self) -> bool {
        self.members.len() >= self.max_members
    }

    /// Look up one member by ID.
    pub fn member(&self, id: &PlayerId) -> Option<&GuildMemberEntry<PlayerId, MemberMeta>> {
        self.members.get(id)
    }

    /// Mutably look up one member by ID.
    pub fn member_mut(
        &mut self,
        id: &PlayerId,
    ) -> Option<&mut GuildMemberEntry<PlayerId, MemberMeta>> {
        self.members.get_mut(id)
    }

    /// Iterate over members in deterministic join order.
    pub fn ordered_members(&self) -> impl Iterator<Item = &GuildMemberEntry<PlayerId, MemberMeta>> {
        self.member_order
            .iter()
            .filter_map(|id| self.members.get(id))
    }

    /// Member IDs in deterministic join order.
    pub fn member_order(&self) -> &[PlayerId] {
        &self.member_order
    }

    /// Current notices on the guild notice board.
    pub fn notices(&self) -> &[GuildNotice<PlayerId>] {
        &self.notices
    }
}

/// Server-wide registry of all guilds with O(1) member lookup and process-local
/// expiring invitations/applications.
#[derive(Debug)]
pub struct GuildRegistry<GuildId, PlayerId, MemberMeta = (), GuildMeta = ()> {
    config: GuildConfig,
    guilds: HashMap<GuildId, Guild<GuildId, PlayerId, MemberMeta, GuildMeta>>,
    member_to_guild: HashMap<PlayerId, GuildId>,
    /// `guild_id -> (invitee_id -> inviter + expiry)`
    pending_invites: HashMap<GuildId, HashMap<PlayerId, PendingCapability<PlayerId>>>,
    /// `guild_id -> (applicant_id -> officer + expiry)`
    pending_applications: HashMap<GuildId, HashMap<PlayerId, PendingCapability<PlayerId>>>,
}

impl<GuildId: Clone + Eq + Hash, PlayerId: Clone + Eq + Hash, MemberMeta, GuildMeta> Default
    for GuildRegistry<GuildId, PlayerId, MemberMeta, GuildMeta>
{
    fn default() -> Self {
        Self::new(GuildConfig::default())
    }
}

impl<GuildId: Clone + Eq + Hash, PlayerId: Clone + Eq + Hash, MemberMeta, GuildMeta>
    GuildRegistry<GuildId, PlayerId, MemberMeta, GuildMeta>
{
    /// Create an empty guild registry.
    pub fn new(config: GuildConfig) -> Self {
        Self {
            config,
            guilds: HashMap::new(),
            member_to_guild: HashMap::new(),
            pending_invites: HashMap::new(),
            pending_applications: HashMap::new(),
        }
    }

    /// Number of guilds in the registry.
    pub fn len(&self) -> usize {
        self.guilds.len()
    }

    /// Whether there are no guilds.
    pub fn is_empty(&self) -> bool {
        self.guilds.is_empty()
    }

    /// Iterate over all guilds.
    pub fn iter(&self) -> impl Iterator<Item = &Guild<GuildId, PlayerId, MemberMeta, GuildMeta>> {
        self.guilds.values()
    }

    /// Look up a guild by ID.
    pub fn get(&self, id: &GuildId) -> Option<&Guild<GuildId, PlayerId, MemberMeta, GuildMeta>> {
        self.guilds.get(id)
    }

    /// Mutably look up a guild by ID.
    pub fn get_mut(
        &mut self,
        id: &GuildId,
    ) -> Option<&mut Guild<GuildId, PlayerId, MemberMeta, GuildMeta>> {
        self.guilds.get_mut(id)
    }

    /// Look up the guild a player belongs to in O(1).
    pub fn find_by_member(
        &self,
        player_id: &PlayerId,
    ) -> Option<&Guild<GuildId, PlayerId, MemberMeta, GuildMeta>> {
        let guild_id = self.member_to_guild.get(player_id)?;
        self.guilds.get(guild_id)
    }

    /// Mutably look up the guild a player belongs to in O(1).
    pub fn find_by_member_mut(
        &mut self,
        player_id: &PlayerId,
    ) -> Option<&mut Guild<GuildId, PlayerId, MemberMeta, GuildMeta>> {
        let guild_id = self.member_to_guild.get(player_id)?.clone();
        self.guilds.get_mut(&guild_id)
    }

    /// Create a new guild with `founder_id` as [`GuildRole::Master`].
    pub fn create(
        &mut self,
        guild_id: GuildId,
        founder_id: PlayerId,
        founder_meta: MemberMeta,
        max_members: usize,
        guild_meta: GuildMeta,
    ) -> Result<(), GuildError> {
        if self.guilds.contains_key(&guild_id) {
            return Err(GuildError::GuildAlreadyExists);
        }
        if self.member_to_guild.contains_key(&founder_id) {
            return Err(GuildError::AlreadyInGuild);
        }
        let mut members = HashMap::new();
        members.insert(
            founder_id.clone(),
            GuildMemberEntry {
                id: founder_id.clone(),
                role: GuildRole::Master,
                meta: founder_meta,
            },
        );
        let guild = Guild {
            id: guild_id.clone(),
            master: founder_id.clone(),
            max_members: max_members.max(1),
            members,
            member_order: vec![founder_id.clone()],
            notices: Vec::new(),
            next_notice_id: 1,
            meta: guild_meta,
        };
        self.member_to_guild.insert(founder_id, guild_id.clone());
        self.guilds.insert(guild_id, guild);
        Ok(())
    }

    /// Issue a time-limited guild invitation from `inviter_id` to `invitee_id`.
    pub fn invite(
        &mut self,
        inviter_id: &PlayerId,
        invitee_id: PlayerId,
        now_ms: u64,
    ) -> Result<GuildId, GuildError> {
        if self.member_to_guild.contains_key(&invitee_id) {
            return Err(GuildError::AlreadyInGuild);
        }
        let guild_id = self
            .member_to_guild
            .get(inviter_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        let inviter = guild.member(inviter_id).ok_or(GuildError::NotMember)?;
        if !inviter.role.can_recruit() {
            return Err(GuildError::PermissionDenied);
        }
        if guild.is_full() {
            return Err(GuildError::GuildFull);
        }
        self.pending_invites
            .entry(guild_id.clone())
            .or_default()
            .insert(
                invitee_id,
                PendingCapability {
                    actor: inviter_id.clone(),
                    expires_at_ms: now_ms.saturating_add(self.config.capability_ttl_ms),
                },
            );
        Ok(guild_id)
    }

    /// Accept a pending invitation to `guild_id`.
    pub fn accept_invite(
        &mut self,
        guild_id: &GuildId,
        invitee_id: PlayerId,
        member_meta: MemberMeta,
        now_ms: u64,
    ) -> Result<(), GuildError> {
        if self.member_to_guild.contains_key(&invitee_id) {
            return Err(GuildError::AlreadyInGuild);
        }
        let cap = self
            .pending_invites
            .get_mut(guild_id)
            .and_then(|map| map.remove(&invitee_id))
            .ok_or(GuildError::NoPendingCapability)?;
        if now_ms > cap.expires_at_ms {
            return Err(GuildError::CapabilityExpired);
        }
        self.add_member_internal(guild_id, invitee_id, member_meta)
    }

    /// Submit a time-limited application from `applicant_id` to `guild_id`.
    pub fn apply(
        &mut self,
        guild_id: &GuildId,
        applicant_id: PlayerId,
        now_ms: u64,
    ) -> Result<(), GuildError> {
        if self.member_to_guild.contains_key(&applicant_id) {
            return Err(GuildError::AlreadyInGuild);
        }
        let guild = self.guilds.get(guild_id).ok_or(GuildError::GuildNotFound)?;
        if guild.is_full() {
            return Err(GuildError::GuildFull);
        }
        self.pending_applications
            .entry(guild_id.clone())
            .or_default()
            .insert(
                applicant_id.clone(),
                PendingCapability {
                    actor: applicant_id,
                    expires_at_ms: now_ms.saturating_add(self.config.capability_ttl_ms),
                },
            );
        Ok(())
    }

    /// Approve a pending application (officer/deputy/master only).
    pub fn approve_application(
        &mut self,
        officer_id: &PlayerId,
        applicant_id: PlayerId,
        member_meta: MemberMeta,
        now_ms: u64,
    ) -> Result<GuildId, GuildError> {
        if self.member_to_guild.contains_key(&applicant_id) {
            return Err(GuildError::AlreadyInGuild);
        }
        let guild_id = self
            .member_to_guild
            .get(officer_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        let officer = guild.member(officer_id).ok_or(GuildError::NotMember)?;
        if !officer.role.can_recruit() {
            return Err(GuildError::PermissionDenied);
        }
        let cap = self
            .pending_applications
            .get_mut(&guild_id)
            .and_then(|map| map.remove(&applicant_id))
            .ok_or(GuildError::NoPendingCapability)?;
        if now_ms > cap.expires_at_ms {
            return Err(GuildError::CapabilityExpired);
        }
        self.add_member_internal(&guild_id, applicant_id, member_meta)?;
        Ok(guild_id)
    }

    fn add_member_internal(
        &mut self,
        guild_id: &GuildId,
        member_id: PlayerId,
        member_meta: MemberMeta,
    ) -> Result<(), GuildError> {
        let guild = self
            .guilds
            .get_mut(guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        if guild.is_full() {
            return Err(GuildError::GuildFull);
        }
        guild.members.insert(
            member_id.clone(),
            GuildMemberEntry {
                id: member_id.clone(),
                role: GuildRole::Member,
                meta: member_meta,
            },
        );
        guild.member_order.push(member_id.clone());
        self.member_to_guild.insert(member_id, guild_id.clone());
        Ok(())
    }

    /// Voluntarily leave a guild. The guild master must transfer leadership or
    /// disband instead.
    pub fn leave(&mut self, player_id: &PlayerId) -> Result<GuildId, GuildError> {
        let guild_id = self
            .member_to_guild
            .get(player_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get_mut(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        if &guild.master == player_id {
            return Err(GuildError::MasterMustTransferOrDisband);
        }
        guild.members.remove(player_id);
        guild.member_order.retain(|id| id != player_id);
        self.member_to_guild.remove(player_id);
        Ok(guild_id)
    }

    /// Kick `target_id` from `actor_id`'s guild if `actor_id`'s role outranks
    /// `target_id`.
    pub fn kick(
        &mut self,
        actor_id: &PlayerId,
        target_id: &PlayerId,
    ) -> Result<GuildId, GuildError> {
        if actor_id == target_id {
            return Err(GuildError::CannotTargetSelf);
        }
        let guild_id = self
            .member_to_guild
            .get(actor_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get_mut(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        let actor_role = guild.member(actor_id).ok_or(GuildError::NotMember)?.role;
        let target_role = guild.member(target_id).ok_or(GuildError::NotMember)?.role;
        if !actor_role.can_kick(target_role) {
            return Err(GuildError::PermissionDenied);
        }
        guild.members.remove(target_id);
        guild.member_order.retain(|id| id != target_id);
        self.member_to_guild.remove(target_id);
        Ok(guild_id)
    }

    /// Assign a non-master role to `target_id` (master only).
    pub fn set_role(
        &mut self,
        actor_id: &PlayerId,
        target_id: &PlayerId,
        new_role: GuildRole,
    ) -> Result<GuildId, GuildError> {
        if actor_id == target_id || new_role == GuildRole::Master {
            return Err(GuildError::PermissionDenied);
        }
        let guild_id = self
            .member_to_guild
            .get(actor_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get_mut(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        let actor_role = guild.member(actor_id).ok_or(GuildError::NotMember)?.role;
        if !actor_role.can_assign_role() {
            return Err(GuildError::PermissionDenied);
        }
        let target = guild.member_mut(target_id).ok_or(GuildError::NotMember)?;
        target.role = new_role;
        Ok(guild_id)
    }

    /// Transfer guild leadership to `new_master_id`; former master becomes a
    /// regular [`GuildRole::Member`].
    pub fn transfer_master(
        &mut self,
        actor_id: &PlayerId,
        new_master_id: &PlayerId,
    ) -> Result<GuildId, GuildError> {
        if actor_id == new_master_id {
            return Err(GuildError::CannotTargetSelf);
        }
        let guild_id = self
            .member_to_guild
            .get(actor_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get_mut(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        if &guild.master != actor_id {
            return Err(GuildError::PermissionDenied);
        }
        if !guild.members.contains_key(new_master_id) {
            return Err(GuildError::NotMember);
        }
        if let Some(old_master) = guild.members.get_mut(actor_id) {
            old_master.role = GuildRole::Member;
        }
        if let Some(new_master) = guild.members.get_mut(new_master_id) {
            new_master.role = GuildRole::Master;
        }
        guild.master = new_master_id.clone();
        Ok(guild_id)
    }

    /// Post a notice to the guild's notice board (master or deputy only).
    pub fn post_notice(
        &mut self,
        author_id: &PlayerId,
        text: String,
        now_ms: u64,
    ) -> Result<u64, GuildError> {
        let guild_id = self
            .member_to_guild
            .get(author_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let guild = self
            .guilds
            .get_mut(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        let author = guild.member(author_id).ok_or(GuildError::NotMember)?;
        if !author.role.can_manage_notices() {
            return Err(GuildError::PermissionDenied);
        }
        let notice_id = guild.next_notice_id;
        guild.next_notice_id += 1;
        guild.notices.push(GuildNotice {
            id: notice_id,
            author: author_id.clone(),
            text,
            created_at_ms: now_ms,
        });
        while guild.notices.len() > self.config.max_notices {
            guild.notices.remove(0);
        }
        Ok(notice_id)
    }

    /// Disband the guild (master only). Returns the disbanded guild's member
    /// IDs in roster order.
    pub fn disband(&mut self, actor_id: &PlayerId) -> Result<Vec<PlayerId>, GuildError> {
        let guild_id = self
            .member_to_guild
            .get(actor_id)
            .ok_or(GuildError::NotInGuild)?
            .clone();
        let is_master = self
            .guilds
            .get(&guild_id)
            .is_some_and(|g| &g.master == actor_id);
        if !is_master {
            return Err(GuildError::PermissionDenied);
        }
        let guild = self
            .guilds
            .remove(&guild_id)
            .ok_or(GuildError::GuildNotFound)?;
        self.pending_invites.remove(&guild_id);
        self.pending_applications.remove(&guild_id);
        for id in &guild.member_order {
            self.member_to_guild.remove(id);
        }
        Ok(guild.member_order)
    }

    /// Rekey a member (e.g. character rename) across roster, master, and index.
    pub fn rekey_member(&mut self, old_id: &PlayerId, new_id: PlayerId) -> Option<GuildId> {
        if old_id == &new_id || self.member_to_guild.contains_key(&new_id) {
            return None;
        }
        let guild_id = self.member_to_guild.remove(old_id)?;
        let guild = self.guilds.get_mut(&guild_id)?;
        let mut entry = guild.members.remove(old_id)?;
        entry.id = new_id.clone();
        guild.members.insert(new_id.clone(), entry);
        for id in &mut guild.member_order {
            if id == old_id {
                *id = new_id.clone();
            }
        }
        if &guild.master == old_id {
            guild.master = new_id.clone();
        }
        self.member_to_guild.insert(new_id, guild_id.clone());
        Some(guild_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_invite_apply_and_ttl_expiry() {
        let mut reg: GuildRegistry<String, String> = GuildRegistry::new(GuildConfig {
            capability_ttl_ms: 1_000,
            max_notices: 5,
        });
        reg.create("dragons".into(), "alice".into(), (), 3, ())
            .unwrap();

        // Invite and accept within TTL.
        reg.invite(&"alice".into(), "bob".into(), 100).unwrap();
        reg.accept_invite(&"dragons".into(), "bob".into(), (), 500)
            .unwrap();

        // Invite that expires is rejected.
        reg.invite(&"alice".into(), "carol".into(), 1_000).unwrap();
        assert_eq!(
            reg.accept_invite(&"dragons".into(), "carol".into(), (), 2_001),
            Err(GuildError::CapabilityExpired)
        );

        // Application flow.
        reg.apply(&"dragons".into(), "carol".into(), 3_000).unwrap();
        reg.approve_application(&"alice".into(), "carol".into(), (), 3_500)
            .unwrap();

        // Guild is now at capacity (3/3).
        assert_eq!(
            reg.invite(&"alice".into(), "dave".into(), 4_000),
            Err(GuildError::GuildFull)
        );
        assert_eq!(
            reg.get(&"dragons".into()).unwrap().member_order(),
            &["alice", "bob", "carol"]
        );
    }

    #[test]
    fn roles_kick_transfer_notices_and_disband() {
        let mut reg: GuildRegistry<u64, String> = GuildRegistry::new(GuildConfig {
            capability_ttl_ms: 10_000,
            max_notices: 2,
        });
        reg.create(1, "alice".into(), (), 10, ()).unwrap();
        reg.invite(&"alice".into(), "bob".into(), 0).unwrap();
        reg.accept_invite(&1, "bob".into(), (), 1).unwrap();
        reg.invite(&"alice".into(), "carol".into(), 0).unwrap();
        reg.accept_invite(&1, "carol".into(), (), 1).unwrap();

        // Regular member cannot kick or post notice.
        assert_eq!(
            reg.kick(&"bob".into(), &"carol".into()),
            Err(GuildError::PermissionDenied)
        );
        assert_eq!(
            reg.post_notice(&"bob".into(), "hi".into(), 10),
            Err(GuildError::PermissionDenied)
        );

        // Promote bob to Deputy -> can post notices and kick members, not master.
        reg.set_role(&"alice".into(), &"bob".into(), GuildRole::Deputy)
            .unwrap();
        reg.post_notice(&"bob".into(), "n1".into(), 10).unwrap();
        reg.post_notice(&"bob".into(), "n2".into(), 20).unwrap();
        reg.post_notice(&"bob".into(), "n3".into(), 30).unwrap();
        let notices = reg.get(&1).unwrap().notices();
        assert_eq!(notices.len(), 2);
        assert_eq!(notices[0].text, "n2");
        assert_eq!(notices[1].text, "n3");

        assert_eq!(
            reg.kick(&"bob".into(), &"alice".into()),
            Err(GuildError::PermissionDenied)
        );
        reg.kick(&"bob".into(), &"carol".into()).unwrap();

        // Master cannot leave without transferring or disbanding.
        assert_eq!(
            reg.leave(&"alice".into()),
            Err(GuildError::MasterMustTransferOrDisband)
        );
        reg.transfer_master(&"alice".into(), &"bob".into()).unwrap();
        assert_eq!(reg.get(&1).unwrap().master(), "bob");
        reg.leave(&"alice".into()).unwrap();

        // Rekey and disband.
        reg.rekey_member(&"bob".into(), "bob2".into()).unwrap();
        let members = reg.disband(&"bob2".into()).unwrap();
        assert_eq!(members, vec!["bob2"]);
        assert!(reg.is_empty());
    }
}
