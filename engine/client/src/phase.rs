//! The connection's session phase, as the client knows it, and the rule for
//! what may be sent in it.

/// Where a connection is in its session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Connected, not logged in yet.
    Login,
    /// Logged in, choosing a character (a game without a character list
    /// goes straight to [`Phase::InWorld`]).
    CharacterSelect,
    /// Playing.
    InWorld,
}

/// Which phases a command belongs to: the game classifies its commands the
/// way its server's command table does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandPhase {
    /// Every phase (a ping, forgetting a remembered login).
    Any,
    Login,
    CharacterSelect,
    InWorld,
}

impl CommandPhase {
    /// Whether a command of this kind is taken in `phase`.
    pub fn allowed_in(self, phase: Phase) -> bool {
        match self {
            Self::Any => true,
            Self::Login => phase == Phase::Login,
            Self::CharacterSelect => phase == Phase::CharacterSelect,
            Self::InWorld => phase == Phase::InWorld,
        }
    }
}

/// The client's gate on sends: tracks the connection's phase and admits a
/// command only in a phase that takes it. Without a connection nothing is
/// admitted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhaseGate {
    phase: Option<Phase>,
}

impl PhaseGate {
    pub const fn new() -> Self {
        Self { phase: None }
    }

    /// The connection's phase, or `None` without a connection.
    pub fn phase(&self) -> Option<Phase> {
        self.phase
    }

    /// Set the phase directly (a client that derives it from its own state).
    pub fn set(&mut self, phase: Option<Phase>) {
        self.phase = phase;
    }

    /// A new connection opened: it starts logging in.
    pub fn connected(&mut self) {
        self.phase = Some(Phase::Login);
    }

    /// The server accepted the login and shows the character list.
    pub fn authenticated(&mut self) {
        self.phase = Some(Phase::CharacterSelect);
    }

    /// The server put the connection in the world.
    pub fn entered_world(&mut self) {
        self.phase = Some(Phase::InWorld);
    }

    /// The connection is gone.
    pub fn disconnected(&mut self) {
        self.phase = None;
    }

    /// Whether a command of `kind` may be sent now.
    pub fn admits(&self, kind: CommandPhase) -> bool {
        self.phase.is_some_and(|phase| kind.allowed_in(phase))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_a_connection_nothing_goes_out() {
        // Arrange
        let gate = PhaseGate::new();

        // Act / Assert
        assert!(!gate.admits(CommandPhase::Any));
        assert!(!gate.admits(CommandPhase::Login));
    }

    #[test]
    fn each_phase_takes_its_own_commands_and_the_any_ones() {
        // Arrange
        let mut gate = PhaseGate::new();
        let kinds = [
            CommandPhase::Any,
            CommandPhase::Login,
            CommandPhase::CharacterSelect,
            CommandPhase::InWorld,
        ];
        let admitted = |gate: &PhaseGate| kinds.map(|kind| gate.admits(kind));

        // Act
        gate.connected();
        let login = admitted(&gate);
        gate.authenticated();
        let select = admitted(&gate);
        gate.entered_world();
        let world = admitted(&gate);

        // Assert
        assert_eq!(login, [true, true, false, false]);
        assert_eq!(select, [true, false, true, false]);
        assert_eq!(world, [true, false, false, true]);
    }

    #[test]
    fn a_lost_connection_closes_the_gate() {
        // Arrange
        let mut gate = PhaseGate::new();
        gate.connected();
        gate.entered_world();

        // Act
        gate.disconnected();

        // Assert
        assert_eq!(gate.phase(), None);
        assert!(!gate.admits(CommandPhase::InWorld));
    }
}
