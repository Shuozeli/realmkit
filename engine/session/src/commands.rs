//! The command registry: every command a game accepts, the session phases
//! it is allowed in, where its handler runs, and the handler.
//!
//! The engine keeps the table and the phase gate. A command that arrives in
//! a phase its entry does not allow is refused (the caller ends the session:
//! a client in that state is broken or hostile), and an unregistered command
//! is never silently ignored. The handler is the game's own value (`H`),
//! usually a function pointer, because handlers borrow the game's session
//! context and the engine does not need to know its shape.

use std::collections::HashMap;
use std::fmt;

/// Where a session is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// Connected, not yet authenticated.
    Login,
    /// Authenticated, choosing or creating a character.
    CharacterSelect,
    /// Playing a character.
    InWorld,
}

/// A set of [`Phase`]s.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Phases(u8);

impl Phases {
    pub const LOGIN: Self = Self(1);
    pub const CHARACTER_SELECT: Self = Self(2);
    pub const IN_WORLD: Self = Self(4);

    pub const fn or(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn contains(self, phase: Phase) -> bool {
        let bit = match phase {
            Phase::Login => Self::LOGIN.0,
            Phase::CharacterSelect => Self::CHARACTER_SELECT.0,
            Phase::InWorld => Self::IN_WORLD.0,
        };
        self.0 & bit != 0
    }
}

impl fmt::Debug for Phases {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let phases: Vec<Phase> = [Phase::Login, Phase::CharacterSelect, Phase::InWorld]
            .into_iter()
            .filter(|phase| self.contains(*phase))
            .collect();
        f.debug_set().entries(phases).finish()
    }
}

/// Where a command's handler runs once state has owners (design stage 3):
/// on the connection task, with the owner of the player's map, or with the
/// realm owner (guilds, parties, friends, names, world chat).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Domain {
    Connection,
    Map,
    Realm,
}

/// One registered command.
#[derive(Debug, Clone)]
pub struct Entry<H> {
    pub name: &'static str,
    pub phases: Phases,
    pub domain: Domain,
    pub handler: H,
}

/// Where [`Registry::route`] sends a command.
#[derive(Debug)]
pub enum Route<'r, H> {
    /// Run this entry's handler.
    Run(&'r Entry<H>),
    /// The command is registered, but not for this phase.
    WrongPhase { name: &'static str, allowed: Phases },
    /// No entry has this name.
    Unregistered,
}

/// What happens to a command that arrives outside its phases, or that is not
/// registered at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutOfPhase {
    /// Drop the command and keep the connection (a game whose clients may
    /// still send commands early or late).
    #[default]
    Ignore,
    /// Close the connection: a client that sends it is broken or hostile
    /// (Veloren).
    Disconnect,
}

/// A game's command table, built once at start-up.
#[derive(Debug, Clone)]
pub struct Registry<H> {
    entries: HashMap<&'static str, Entry<H>>,
    out_of_phase: OutOfPhase,
}

impl<H> Default for Registry<H> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            out_of_phase: OutOfPhase::default(),
        }
    }
}

impl<H> Registry<H> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a command. Panics when `name` is already registered: two
    /// handlers for one command is a bug in the table.
    pub fn register(
        &mut self,
        name: &'static str,
        phases: Phases,
        domain: Domain,
        handler: H,
    ) -> &mut Self {
        let previous = self.entries.insert(
            name,
            Entry {
                name,
                phases,
                domain,
                handler,
            },
        );
        assert!(previous.is_none(), "command {name:?} registered twice");
        self
    }

    /// Choose what happens to commands outside their phases.
    pub fn out_of_phase(&mut self, policy: OutOfPhase) -> &mut Self {
        self.out_of_phase = policy;
        self
    }

    /// What happens to commands outside their phases.
    pub fn out_of_phase_policy(&self) -> OutOfPhase {
        self.out_of_phase
    }

    /// Where the command called `name` goes in `phase`.
    pub fn route(&self, name: &str, phase: Phase) -> Route<'_, H> {
        match self.entries.get(name) {
            Some(entry) if entry.phases.contains(phase) => Route::Run(entry),
            Some(entry) => Route::WrongPhase {
                name: entry.name,
                allowed: entry.phases,
            },
            None => Route::Unregistered,
        }
    }

    pub fn get(&self, name: &str) -> Option<&Entry<H>> {
        self.entries.get(name)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The names in `all` that have no entry, in order: a game checks its
    /// table covers every command its protocol can decode.
    pub fn missing<'n>(&self, all: &[&'n str]) -> Vec<&'n str> {
        all.iter()
            .copied()
            .filter(|name| !self.entries.contains_key(name))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> Registry<u8> {
        let mut registry = Registry::new();
        registry
            .register("Login", Phases::LOGIN, Domain::Connection, 1)
            .register("Move", Phases::IN_WORLD, Domain::Map, 2)
            .register(
                "Chat",
                Phases::CHARACTER_SELECT.or(Phases::IN_WORLD),
                Domain::Realm,
                3,
            );
        registry
    }

    #[test]
    fn a_command_in_an_allowed_phase_runs_its_handler() {
        // Arrange
        let registry = table();

        // Act
        let route = registry.route("Move", Phase::InWorld);

        // Assert
        assert!(
            matches!(route, Route::Run(entry) if entry.handler == 2 && entry.domain == Domain::Map)
        );
    }

    #[test]
    fn a_command_outside_its_phases_is_refused() {
        // Arrange
        let registry = table();

        // Act
        let route = registry.route("Move", Phase::Login);

        // Assert
        assert!(matches!(
            route,
            Route::WrongPhase { name: "Move", allowed } if allowed == Phases::IN_WORLD
        ));
    }

    #[test]
    fn an_unknown_command_is_unregistered() {
        // Arrange
        let registry = table();

        // Act
        let route = registry.route("Dance", Phase::InWorld);

        // Assert
        assert!(matches!(route, Route::Unregistered));
    }

    #[test]
    fn a_command_may_be_allowed_in_several_phases() {
        // Arrange
        let registry = table();

        // Act
        let routes = [
            registry.route("Chat", Phase::Login),
            registry.route("Chat", Phase::CharacterSelect),
            registry.route("Chat", Phase::InWorld),
        ];

        // Assert
        let runs = routes.map(|route| matches!(route, Route::Run(_)));
        assert_eq!(runs, [false, true, true]);
    }

    #[test]
    #[should_panic(expected = "registered twice")]
    fn registering_a_command_twice_is_a_bug() {
        // Arrange
        let mut registry = table();

        // Act
        registry.register("Move", Phases::IN_WORLD, Domain::Map, 9);
    }

    #[test]
    fn missing_lists_protocol_commands_without_an_entry() {
        // Arrange
        let registry = table();

        // Act
        let missing = registry.missing(&["Login", "Dance", "Move", "Sit"]);

        // Assert
        assert_eq!(missing, ["Dance", "Sit"]);
    }
}
