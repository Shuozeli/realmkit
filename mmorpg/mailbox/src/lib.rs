//! Generic per-player MMORPG mailbox with attachment rewards.
//!
//! `mmorpg-mailbox` manages mail delivery, expiry, bounded capacity (evicting
//! claimed/read messages before unclaimed rewards), safe deletion (refusing to
//! delete unclaimed attachments), and idempotent atomic claiming via
//! [`Mailbox::try_claim`].

use std::fmt;

/// Default mail retention: 30 days in milliseconds.
pub const DEFAULT_MAIL_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// Configuration for [`Mailbox`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MailboxConfig {
    /// Maximum number of messages kept in the mailbox.
    pub max_mails: usize,
    /// Time-to-live for newly delivered mail in milliseconds.
    pub ttl_ms: i64,
}

impl Default for MailboxConfig {
    fn default() -> Self {
        Self {
            max_mails: 100,
            ttl_ms: DEFAULT_MAIL_TTL_MS,
        }
    }
}

/// Input payload for delivering a new message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewMail<Attachment> {
    pub title: String,
    pub body: String,
    pub sender: String,
    pub source: String,
    pub attachments: Vec<Attachment>,
}

/// One stored mail message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mail<Attachment> {
    pub id: u64,
    pub title: String,
    pub body: String,
    pub sender: String,
    pub source: String,
    pub sent_at_ms: i64,
    pub expires_at_ms: i64,
    pub read: bool,
    pub claimed: bool,
    pub attachments: Vec<Attachment>,
}

impl<Attachment> Mail<Attachment> {
    /// Whether this mail still has unclaimed attachments.
    pub fn has_unclaimed_attachments(&self) -> bool {
        !self.claimed && !self.attachments.is_empty()
    }
}

/// Errors returned by [`Mailbox::try_claim`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimError<E> {
    NotFound,
    NoAttachments,
    AlreadyClaimed,
    GrantFailed(E),
}

impl<E: fmt::Display> fmt::Display for ClaimError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => write!(f, "mail not found"),
            Self::NoAttachments => write!(f, "mail has no attachments"),
            Self::AlreadyClaimed => write!(f, "mail attachments already claimed"),
            Self::GrantFailed(err) => write!(f, "grant failed: {err}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for ClaimError<E> {}

/// Errors returned by [`Mailbox::delete`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteError {
    NotFound,
    HasUnclaimedAttachments,
}

impl fmt::Display for DeleteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => write!(f, "mail not found"),
            Self::HasUnclaimedAttachments => write!(f, "cannot delete mail with unclaimed items"),
        }
    }
}

impl std::error::Error for DeleteError {}

/// Per-player bounded mailbox.
#[derive(Clone, Debug)]
pub struct Mailbox<Attachment> {
    config: MailboxConfig,
    next_id: u64,
    mails: Vec<Mail<Attachment>>,
}

impl<Attachment> Default for Mailbox<Attachment> {
    fn default() -> Self {
        Self::new(MailboxConfig::default())
    }
}

impl<Attachment> Mailbox<Attachment> {
    /// Create an empty mailbox with the given configuration.
    pub fn new(config: MailboxConfig) -> Self {
        Self {
            config,
            next_id: 1,
            mails: Vec::new(),
        }
    }

    /// Deliver a new mail at `now_ms`, returning its assigned ID.
    ///
    /// Expired mail is pruned first; if the mailbox is still at capacity, the
    /// oldest message without unclaimed attachments is evicted before falling
    /// back to the oldest message overall.
    pub fn deliver(&mut self, new_mail: NewMail<Attachment>, now_ms: i64) -> u64 {
        self.prune_expired(now_ms);
        while self.config.max_mails > 0 && self.mails.len() >= self.config.max_mails {
            if let Some(pos) = self
                .mails
                .iter()
                .position(|mail| !mail.has_unclaimed_attachments())
            {
                self.mails.remove(pos);
            } else {
                self.mails.remove(0);
            }
        }
        let id = self.next_id;
        self.next_id += 1;
        let claimed = new_mail.attachments.is_empty();
        self.mails.push(Mail {
            id,
            title: new_mail.title,
            body: new_mail.body,
            sender: new_mail.sender,
            source: new_mail.source,
            sent_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(self.config.ttl_ms),
            read: false,
            claimed,
            attachments: new_mail.attachments,
        });
        id
    }

    /// Remove all messages whose `expires_at_ms <= now_ms`. Returns count removed.
    pub fn prune_expired(&mut self, now_ms: i64) -> usize {
        let before = self.mails.len();
        self.mails.retain(|mail| mail.expires_at_ms > now_ms);
        before - self.mails.len()
    }

    /// All stored messages in delivery order.
    pub fn mails(&self) -> &[Mail<Attachment>] {
        &self.mails
    }

    /// Look up one mail by ID.
    pub fn mail(&self, id: u64) -> Option<&Mail<Attachment>> {
        self.mails.iter().find(|mail| mail.id == id)
    }

    /// Mutably look up one mail by ID.
    pub fn mail_mut(&mut self, id: u64) -> Option<&mut Mail<Attachment>> {
        self.mails.iter_mut().find(|mail| mail.id == id)
    }

    /// Number of unread messages.
    pub fn unread_count(&self) -> usize {
        self.mails.iter().filter(|mail| !mail.read).count()
    }

    /// Number of messages with unclaimed attachments.
    pub fn unclaimed_count(&self) -> usize {
        self.mails
            .iter()
            .filter(|mail| mail.has_unclaimed_attachments())
            .count()
    }

    /// Mark a message as read. Returns `true` if the message existed.
    pub fn mark_read(&mut self, id: u64) -> bool {
        if let Some(mail) = self.mail_mut(id) {
            mail.read = true;
            true
        } else {
            false
        }
    }

    /// Atomically claim a mail's attachments by invoking `grant`.
    ///
    /// If `grant` returns `Err(e)`, the mail remains unclaimed so the player
    /// can retry (e.g. after freeing bag space). On `Ok(r)`, the mail is
    /// marked both `read` and `claimed`.
    pub fn try_claim<R, E>(
        &mut self,
        id: u64,
        grant: impl FnOnce(&Mail<Attachment>) -> Result<R, E>,
    ) -> Result<R, ClaimError<E>> {
        let index = self
            .mails
            .iter()
            .position(|mail| mail.id == id)
            .ok_or(ClaimError::NotFound)?;
        let mail = &self.mails[index];
        if mail.attachments.is_empty() {
            return Err(ClaimError::NoAttachments);
        }
        if mail.claimed {
            return Err(ClaimError::AlreadyClaimed);
        }
        let result = grant(mail).map_err(ClaimError::GrantFailed)?;
        self.mails[index].claimed = true;
        self.mails[index].read = true;
        Ok(result)
    }

    /// Delete one mail. Refuses to delete a mail with unclaimed attachments.
    pub fn delete(&mut self, id: u64) -> Result<Mail<Attachment>, DeleteError> {
        let index = self
            .mails
            .iter()
            .position(|mail| mail.id == id)
            .ok_or(DeleteError::NotFound)?;
        if self.mails[index].has_unclaimed_attachments() {
            return Err(DeleteError::HasUnclaimedAttachments);
        }
        Ok(self.mails.remove(index))
    }

    /// Delete all read messages that have no unclaimed attachments. Returns count removed.
    pub fn delete_claimed_and_read(&mut self) -> usize {
        let before = self.mails.len();
        self.mails
            .retain(|mail| !mail.read || mail.has_unclaimed_attachments());
        before - self.mails.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reward_mail(title: &str, items: Vec<&'static str>) -> NewMail<&'static str> {
        NewMail {
            title: title.into(),
            body: "body".into(),
            sender: "system".into(),
            source: "tower".into(),
            attachments: items,
        }
    }

    #[test]
    fn atomic_claim_preserves_mail_on_grant_failure_and_blocks_double_claim() {
        let mut mb = Mailbox::default();
        let id = mb.deliver(reward_mail("Floor 1", vec!["gem"]), 1_000);
        assert_eq!(mb.unread_count(), 1);
        assert_eq!(mb.unclaimed_count(), 1);

        // Failed grant keeps mail unclaimed and undeletable.
        assert_eq!(
            mb.try_claim(id, |_| Err::<(), _>("bag-full")),
            Err(ClaimError::GrantFailed("bag-full"))
        );
        assert_eq!(mb.delete(id), Err(DeleteError::HasUnclaimedAttachments));

        // Successful grant marks read + claimed; second claim is rejected.
        let count = mb
            .try_claim(id, |m| Ok::<_, ()>(m.attachments.len()))
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(mb.unread_count(), 0);
        assert_eq!(mb.unclaimed_count(), 0);
        assert_eq!(
            mb.try_claim(id, |_| Ok::<_, ()>(())),
            Err(ClaimError::AlreadyClaimed)
        );
        assert_eq!(mb.delete_claimed_and_read(), 1);
        assert!(mb.mails().is_empty());
    }

    #[test]
    fn capacity_evicts_claimed_before_unclaimed_and_expiry_prunes() {
        let mut mb = Mailbox::new(MailboxConfig {
            max_mails: 2,
            ttl_ms: 100,
        });
        let id1 = mb.deliver(reward_mail("Reward", vec!["gold"]), 0);
        let id2 = mb.deliver(reward_mail("Plain notice", vec![]), 10);
        // Delivering a 3rd mail should evict id2 (no unclaimed attachments), keeping id1.
        let id3 = mb.deliver(reward_mail("Reward 2", vec!["sword"]), 20);
        assert!(mb.mail(id1).is_some());
        assert!(mb.mail(id2).is_none());
        assert!(mb.mail(id3).is_some());

        // At t = 100, id1 expires (sent at 0, ttl 100), id3 stays until 120.
        assert_eq!(mb.prune_expired(100), 1);
        assert!(mb.mail(id1).is_none());
        assert!(mb.mail(id3).is_some());
    }
}
