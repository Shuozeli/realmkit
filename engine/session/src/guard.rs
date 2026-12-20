//! Limits password guessing and concurrent per-IP logins at the login screen.
//!
//! Wrong passwords are counted in memory in three ways:
//!
//! - per address and account: the one who keeps guessing one account waits,
//!   longer each time, while the owner logs in from elsewhere as usual;
//! - per address: one address trying many accounts waits. The limit is high,
//!   because players behind one carrier or campus address share it;
//! - per account: guesses spread over many addresses. Only addresses that
//!   never logged in to the account wait, so nobody can lock an owner out of
//!   the address they play from.
//!
//! A refused attempt is answered before the password hash is computed. An
//! attempt counts from the moment it starts, so parallel connections do not
//! get extra guesses.
//!
//! Additionally, [`LoginGuard::acquire_active_session`] caps how many distinct
//! accounts may be logged in simultaneously from one IP address via an RAII
//! [`ActiveSessionLease`]. Reconnecting or taking over an already-active
//! account from the same IP is always allowed.

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Tunable thresholds for [`LoginGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoginGuardConfig {
    /// Wrong passwords of one address on one account before it waits.
    pub pair_failures: u32,
    /// First wait of an address on an account; doubles up to `pair_wait_max`.
    pub pair_wait: Duration,
    /// Maximum wait for one address on one account.
    pub pair_wait_max: Duration,
    /// A pair without attempts for this long starts again.
    pub pair_forget: Duration,
    /// Wrong passwords of one address on any account within `window`.
    pub address_failures: usize,
    /// Wrong passwords on one account from any address within `window`.
    pub account_failures: usize,
    /// Rolling window for per-address and per-account failure counts.
    pub window: Duration,
    /// Entries of each table before the expired and then the oldest ones go.
    pub max_entries: usize,
    /// Addresses remembered as an account's own.
    pub known_addresses: usize,
    /// Maximum distinct accounts simultaneously logged in from one IP address,
    /// or `None` for unlimited.
    pub max_concurrent_accounts_per_ip: Option<usize>,
}

impl Default for LoginGuardConfig {
    fn default() -> Self {
        Self {
            pair_failures: 5,
            pair_wait: Duration::from_secs(60),
            pair_wait_max: Duration::from_secs(15 * 60),
            pair_forget: Duration::from_secs(60 * 60),
            address_failures: 40,
            account_failures: 60,
            window: Duration::from_secs(10 * 60),
            max_entries: 20_000,
            known_addresses: 8,
            max_concurrent_accounts_per_ip: Some(3),
        }
    }
}

/// Who is logging in: the address the reverse proxy saw, an IPv6 address as
/// its /64 (one subscriber). `None` represents a direct connection (e.g. a
/// local desktop server), which is exempt from per-address limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct LoginOrigin(Option<IpAddr>);

impl LoginOrigin {
    /// A direct local connection with no reverse-proxy client address.
    pub const fn direct() -> Self {
        Self(None)
    }

    /// Construct an origin from a client IP, normalizing IPv4-mapped IPv6
    /// addresses to IPv4 and masking IPv6 addresses to their `/64` prefix.
    pub fn from_ip(address: IpAddr) -> Self {
        Self(Some(normalize_ip(address)))
    }

    /// Parse the last `X-Forwarded-For` header entry: the reverse proxy in
    /// front of the server appends the real client IP last; anything before it
    /// may have been forged by the client.
    pub fn from_forwarded_for<'a>(header_values: impl IntoIterator<Item = &'a str>) -> Self {
        let address = header_values
            .into_iter()
            .last()
            .and_then(|value| value.rsplit(',').next())
            .and_then(|value| value.trim().parse::<IpAddr>().ok());
        Self(address.map(normalize_ip))
    }

    /// Canonical client IP (IPv4 or IPv6 `/64`), or `None` for direct links.
    pub const fn ip(self) -> Option<IpAddr> {
        self.0
    }

    /// Canonical string representation of the client IP, or `None` for direct
    /// local connections without a proxy header.
    pub fn ip_string(self) -> Option<String> {
        self.0.map(|addr| addr.to_string())
    }
}

fn normalize_ip(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6((u128::from(v6) & !u128::from(u64::MAX)).into()),
        v4 => v4,
    }
}

#[derive(Clone, Copy)]
struct Pair {
    failures: u32,
    blocked_until: Option<Instant>,
    last: Instant,
}

#[derive(Default)]
struct Tables {
    pairs: HashMap<(LoginOrigin, String), Pair>,
    addresses: HashMap<LoginOrigin, VecDeque<Instant>>,
    accounts: HashMap<String, VecDeque<Instant>>,
    known: HashMap<String, VecDeque<LoginOrigin>>,
    /// Active authenticated sessions per origin: `origin -> (account -> count)`.
    /// Keying by distinct account allows the same account to reconnect or take
    /// over its own session without tripping the per-IP limit.
    active_by_origin: HashMap<LoginOrigin, HashMap<String, usize>>,
}

/// RAII lease holding one active login slot for `(origin, account)`.
/// Dropping it (including on disconnect, logout, or panic) releases the slot.
pub struct ActiveSessionLease {
    guard: Arc<LoginGuard>,
    origin: LoginOrigin,
    account: String,
    active_accounts: usize,
    tracked: bool,
}

impl ActiveSessionLease {
    /// Number of distinct accounts currently active from this origin at the
    /// time the lease was acquired (0 for untracked/direct origins).
    pub fn active_accounts(&self) -> usize {
        self.active_accounts
    }
}

impl Drop for ActiveSessionLease {
    fn drop(&mut self) {
        if !self.tracked {
            return;
        }
        let mut tables = self.guard.lock();
        let remove_origin = if let Some(accounts) = tables.active_by_origin.get_mut(&self.origin) {
            let remove_account = if let Some(count) = accounts.get_mut(&self.account) {
                *count = count.saturating_sub(1);
                *count == 0
            } else {
                false
            };
            if remove_account {
                accounts.remove(&self.account);
            }
            accounts.is_empty()
        } else {
            false
        };
        if remove_origin {
            tables.active_by_origin.remove(&self.origin);
        }
    }
}

/// In-memory password-guessing rate limiter and per-IP concurrent session cap.
pub struct LoginGuard {
    config: LoginGuardConfig,
    tables: Mutex<Tables>,
}

impl Default for LoginGuard {
    fn default() -> Self {
        Self::new(LoginGuardConfig::default())
    }
}

/// One password check that was let through. It counts as a failure until
/// [`LoginGuard::succeeded`] or [`LoginGuard::not_checked`] takes it back.
#[must_use]
pub struct Attempt {
    origin: LoginOrigin,
    account: String,
    at: Instant,
    /// The pair as it was, for [`LoginGuard::not_checked`].
    before: Option<Pair>,
}

impl LoginGuard {
    /// Create a guard with custom limits.
    pub fn new(config: LoginGuardConfig) -> Self {
        Self {
            config,
            tables: Mutex::new(Tables::default()),
        }
    }

    /// Active configuration.
    pub const fn config(&self) -> &LoginGuardConfig {
        &self.config
    }

    /// Start a password check, or return the duration to wait before retrying.
    pub fn begin(
        &self,
        origin: LoginOrigin,
        account: &str,
        now: Instant,
    ) -> Result<Attempt, Duration> {
        let cfg = &self.config;
        let mut tables = self.lock();
        tables.make_room(now, cfg);
        let key = (origin, account.to_owned());
        let before = tables
            .pairs
            .get(&key)
            .copied()
            .filter(|pair| now.saturating_duration_since(pair.last) < cfg.pair_forget);
        if let Some(until) = before.and_then(|pair| pair.blocked_until) {
            if until > now {
                return Err(until - now);
            }
        }
        if origin.0.is_some() {
            if let Some(wait) = window_wait(
                tables.addresses.get_mut(&origin),
                cfg.address_failures,
                cfg.window,
                now,
            ) {
                return Err(wait);
            }
            let known = tables
                .known
                .get(account)
                .is_some_and(|origins| origins.contains(&origin));
            if !known {
                if let Some(wait) = window_wait(
                    tables.accounts.get_mut(account),
                    cfg.account_failures,
                    cfg.window,
                    now,
                ) {
                    return Err(wait);
                }
            }
            tables.addresses.entry(origin).or_default().push_back(now);
            tables
                .accounts
                .entry(account.to_owned())
                .or_default()
                .push_back(now);
        }
        let failures = before.map_or(0, |pair| pair.failures) + 1;
        let blocked_until = (failures >= cfg.pair_failures).then(|| {
            let doublings = (failures - cfg.pair_failures).min(8);
            now + (cfg.pair_wait * 2u32.pow(doublings)).min(cfg.pair_wait_max)
        });
        tables.pairs.insert(
            key,
            Pair {
                failures,
                blocked_until,
                last: now,
            },
        );
        Ok(Attempt {
            origin,
            account: account.to_owned(),
            at: now,
            before,
        })
    }

    /// The password was right: remember this origin as one of the account's own.
    pub fn succeeded(&self, attempt: Attempt) {
        let mut tables = self.lock();
        tables.take_back(&attempt);
        tables
            .pairs
            .remove(&(attempt.origin, attempt.account.clone()));
        if attempt.origin.0.is_some() {
            let known = tables.known.entry(attempt.account).or_default();
            known.retain(|origin| *origin != attempt.origin);
            known.push_back(attempt.origin);
            if known.len() > self.config.known_addresses {
                known.pop_front();
            }
        }
    }

    /// Refused or failed before the password was checked.
    pub fn not_checked(&self, attempt: Attempt) {
        let mut tables = self.lock();
        tables.take_back(&attempt);
        let key = (attempt.origin, attempt.account);
        match attempt.before {
            Some(pair) => tables.pairs.insert(key, pair),
            None => tables.pairs.remove(&key),
        };
    }

    /// Reserve an active login slot for `(origin, account)`.
    ///
    /// Direct connections (`origin.ip().is_none()`) and guards with
    /// `max_concurrent_accounts_per_ip == None` are unrestricted. Reconnecting
    /// or taking over an already-active account from the same IP is allowed;
    /// exceeding the distinct-account cap returns `Err(active_distinct_count)`.
    pub fn acquire_active_session(
        self: &Arc<Self>,
        origin: LoginOrigin,
        account: &str,
    ) -> Result<ActiveSessionLease, usize> {
        let Some(limit) = self.config.max_concurrent_accounts_per_ip else {
            return Ok(ActiveSessionLease {
                guard: Arc::clone(self),
                origin,
                account: account.to_owned(),
                active_accounts: 0,
                tracked: false,
            });
        };
        if origin.0.is_none() {
            return Ok(ActiveSessionLease {
                guard: Arc::clone(self),
                origin,
                account: account.to_owned(),
                active_accounts: 0,
                tracked: false,
            });
        }
        let mut tables = self.lock();
        let accounts = tables.active_by_origin.entry(origin).or_default();
        if !accounts.contains_key(account) && accounts.len() >= limit {
            return Err(accounts.len());
        }
        *accounts.entry(account.to_owned()).or_insert(0) += 1;
        let active_accounts = accounts.len();
        Ok(ActiveSessionLease {
            guard: Arc::clone(self),
            origin,
            account: account.to_owned(),
            active_accounts,
            tracked: true,
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Tables> {
        self.tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Tables {
    /// Remove the attempt from the two windows.
    fn take_back(&mut self, attempt: &Attempt) {
        for window in [
            self.addresses.get_mut(&attempt.origin),
            self.accounts.get_mut(&attempt.account),
        ]
        .into_iter()
        .flatten()
        {
            if let Some(index) = window.iter().position(|at| *at == attempt.at) {
                window.remove(index);
            }
        }
    }

    /// Keep every table bounded whatever names and addresses are tried.
    fn make_room(&mut self, now: Instant, cfg: &LoginGuardConfig) {
        let recent = |at: Option<&Instant>, keep: Duration| {
            at.is_some_and(|at| now.saturating_duration_since(*at) < keep)
        };
        if self.pairs.len() >= cfg.max_entries {
            self.pairs
                .retain(|_, pair| recent(Some(&pair.last), cfg.pair_forget));
            drop_oldest(&mut self.pairs, cfg.max_entries, |pair| Some(pair.last));
        }
        if self.addresses.len() >= cfg.max_entries {
            self.addresses
                .retain(|_, window| recent(window.back(), cfg.window));
            drop_oldest(&mut self.addresses, cfg.max_entries, |window| {
                window.back().copied()
            });
        }
        if self.accounts.len() >= cfg.max_entries {
            self.accounts
                .retain(|_, window| recent(window.back(), cfg.window));
            drop_oldest(&mut self.accounts, cfg.max_entries, |window| {
                window.back().copied()
            });
        }
    }
}

/// Still full after the expired entries went: drop the older half.
fn drop_oldest<K: Clone + Eq + std::hash::Hash, V>(
    table: &mut HashMap<K, V>,
    max_entries: usize,
    last: impl Fn(&V) -> Option<Instant>,
) {
    if table.len() < max_entries {
        return;
    }
    let mut ages: Vec<_> = table
        .iter()
        .map(|(key, value)| (last(value), key.clone()))
        .collect();
    ages.sort_by_key(|(at, _)| *at);
    let old: HashSet<K> = ages
        .into_iter()
        .take(max_entries / 2)
        .map(|(_, key)| key)
        .collect();
    table.retain(|key, _| !old.contains(key));
}

/// The wait while `window` holds `limit` failures of the last `window_len`.
fn window_wait(
    window: Option<&mut VecDeque<Instant>>,
    limit: usize,
    window_len: Duration,
    now: Instant,
) -> Option<Duration> {
    let window = window?;
    while window
        .front()
        .is_some_and(|at| now.saturating_duration_since(*at) >= window_len)
    {
        window.pop_front();
    }
    (window.len() >= limit).then(|| {
        window_len.saturating_sub(now.saturating_duration_since(window[window.len() - limit]))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin(address: &str) -> LoginOrigin {
        LoginOrigin::from_forwarded_for([address])
    }

    fn fail(guard: &LoginGuard, from: LoginOrigin, account: &str, count: usize, now: Instant) {
        for _ in 0..count {
            let _ = guard
                .begin(from, account, now)
                .unwrap_or_else(|wait| panic!("waits {wait:?}"));
        }
    }

    #[test]
    fn five_wrong_passwords_make_that_address_wait_a_minute() {
        let (guard, now) = (LoginGuard::default(), Instant::now());
        let pair_wait = guard.config().pair_wait;
        fail(&guard, origin("192.0.2.1"), "player", 5, now);

        let refused = guard.begin(origin("192.0.2.1"), "player", now).err();
        let later = guard.begin(origin("192.0.2.1"), "player", now + pair_wait);

        assert_eq!(refused, Some(pair_wait));
        assert!(later.is_ok());
    }

    #[test]
    fn the_wait_doubles_up_to_a_quarter_of_an_hour() {
        let (guard, mut now) = (LoginGuard::default(), Instant::now());
        fail(&guard, origin("192.0.2.1"), "player", 4, now);

        let waits: Vec<u64> = (0..6)
            .map(|_| {
                fail(&guard, origin("192.0.2.1"), "player", 1, now);
                let wait = guard
                    .begin(origin("192.0.2.1"), "player", now)
                    .err()
                    .unwrap();
                now += wait;
                wait.as_secs()
            })
            .collect();

        assert_eq!(waits, [60, 120, 240, 480, 900, 900]);
    }

    #[test]
    fn guessing_does_not_lock_the_owner_or_the_neighbour_out() {
        let (guard, now) = (LoginGuard::default(), Instant::now());
        fail(&guard, origin("192.0.2.1"), "player", 5, now);

        assert!(guard.begin(origin("198.51.100.7"), "player", now).is_ok());
        assert!(guard.begin(origin("192.0.2.1"), "other", now).is_ok());
    }

    #[test]
    fn a_right_password_clears_the_count() {
        let (guard, now) = (LoginGuard::default(), Instant::now());
        fail(&guard, origin("192.0.2.1"), "player", 4, now);
        let attempt = guard
            .begin(origin("192.0.2.1"), "player", now)
            .unwrap_or_else(|_| panic!());

        guard.succeeded(attempt);

        fail(&guard, origin("192.0.2.1"), "player", 5, now);
    }

    #[test]
    fn an_attempt_that_never_checked_the_password_does_not_count() {
        let (guard, now) = (LoginGuard::default(), Instant::now());

        for _ in 0..200 {
            let attempt = guard
                .begin(origin("192.0.2.1"), "player", now)
                .unwrap_or_else(|_| panic!());
            guard.not_checked(attempt);
        }

        fail(&guard, origin("192.0.2.1"), "player", 5, now);
    }

    #[test]
    fn one_address_trying_many_accounts_waits() {
        let (guard, now) = (LoginGuard::default(), Instant::now());
        let limit = guard.config().address_failures;
        let window = guard.config().window;
        for index in 0..limit {
            fail(
                &guard,
                origin("192.0.2.1"),
                &format!("player{index}"),
                1,
                now,
            );
        }

        let refused = guard.begin(origin("192.0.2.1"), "fresh", now).err();
        let later = guard.begin(origin("192.0.2.1"), "fresh", now + window);

        assert_eq!(refused, Some(window));
        assert!(later.is_ok());
    }

    #[test]
    fn many_addresses_on_one_account_wait_but_its_own_address_does_not() {
        let (guard, now) = (LoginGuard::default(), Instant::now());
        let limit = guard.config().account_failures;
        let window = guard.config().window;
        let home = origin("198.51.100.7");
        guard.succeeded(
            guard
                .begin(home, "player", now)
                .unwrap_or_else(|_| panic!()),
        );
        for index in 0..limit {
            fail(
                &guard,
                origin(&format!("192.0.2.{index}")),
                "player",
                1,
                now,
            );
        }

        let stranger = guard.begin(origin("203.0.113.9"), "player", now).err();
        let owner = guard.begin(home, "player", now);

        assert_eq!(stranger, Some(window));
        assert!(owner.is_ok());
    }

    #[test]
    fn the_address_is_the_one_the_proxy_wrote() {
        let forged = origin("203.0.113.1, 192.0.2.1");
        let (plain, mapped) = (origin("192.0.2.1"), origin("::ffff:192.0.2.1"));

        assert_eq!(forged, plain);
        assert_eq!(mapped, plain);
        assert_eq!(origin("2001:db8:1:2::1"), origin("2001:db8:1:2:ffff::9"));
        assert_ne!(origin("2001:db8:1:2::1"), origin("2001:db8:1:3::1"));
        assert_eq!(LoginOrigin::from_forwarded_for([]), LoginOrigin::direct());
    }

    #[test]
    fn the_tables_stay_bounded() {
        let config = LoginGuardConfig {
            max_entries: 128,
            ..LoginGuardConfig::default()
        };
        let (guard, now) = (LoginGuard::new(config), Instant::now());

        for index in 0..300u32 {
            let address = std::net::Ipv4Addr::from(0x0a00_0000 + index);
            fail(
                &guard,
                origin(&address.to_string()),
                &format!("p{index}"),
                1,
                now,
            );
        }

        let tables = guard.lock();
        assert!(tables.pairs.len() <= 128);
        assert!(tables.addresses.len() <= 128);
        assert!(tables.accounts.len() <= 128);
    }

    #[test]
    fn per_ip_concurrent_limit_allows_three_distinct_accounts_and_reconnects() {
        let guard = Arc::new(LoginGuard::default());
        let ip_a = origin("203.0.113.10");
        let ip_b = origin("203.0.113.11");

        let lease_1 = guard.acquire_active_session(ip_a, "acct1").expect("1st");
        let lease_2 = guard.acquire_active_session(ip_a, "acct2").expect("2nd");
        let lease_3 = guard.acquire_active_session(ip_a, "acct3").expect("3rd");
        assert_eq!(lease_3.active_accounts(), 3);

        assert_eq!(guard.acquire_active_session(ip_a, "acct4").err(), Some(3));

        let lease_1_re = guard
            .acquire_active_session(ip_a, "acct1")
            .expect("reconnect same account");
        assert_eq!(lease_1_re.active_accounts(), 3);

        let _lease_b = guard
            .acquire_active_session(ip_b, "acct4")
            .expect("other IP");

        drop(lease_2);
        let lease_4 = guard
            .acquire_active_session(ip_a, "acct4")
            .expect("slot freed");
        assert_eq!(lease_4.active_accounts(), 3);

        let direct = LoginOrigin::direct();
        let _d1 = guard.acquire_active_session(direct, "d1").unwrap();
        let _d2 = guard.acquire_active_session(direct, "d2").unwrap();
        let _d3 = guard.acquire_active_session(direct, "d3").unwrap();
        let _d4 = guard.acquire_active_session(direct, "d4").unwrap();

        drop((lease_1, lease_1_re, lease_3, lease_4));
    }
}
