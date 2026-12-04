//! A connection's life before it plays a character: the login phase, then
//! the character-select phase.
//!
//! The engine runs both loops: it takes each frame, decodes it with the
//! game's decoder, routes it through the game's command table
//! ([`crate::commands`]) and calls the game's hook only for commands that
//! table allows in the current phase. Anything else is ignored. The game's
//! hooks decide what each command does, write their own replies, and say
//! when the connection moves on ([`LoginStep`], [`SelectStep`]). The world
//! phase that follows is [`crate::drive`].

use std::future::Future;

use anyhow::Result;

use crate::commands::{OutOfPhase, Phase, Registry, Route};

/// What a login-phase command did.
#[derive(Debug)]
pub enum LoginStep<A, S> {
    /// Stay in the login phase.
    Continue,
    /// The connection is authenticated: go on to character select.
    Authenticated(A),
    /// Authenticated and already playing (a game without character
    /// select): skip that phase.
    Entered(A, S),
    /// End the connection.
    Leave,
}

/// What a character-select command did.
#[derive(Debug)]
pub enum SelectStep<S> {
    /// Stay in character select.
    Continue,
    /// Play this character.
    Selected(S),
    /// End the connection.
    Leave,
}

/// A game's login and character-select phases.
pub trait Lobby: Send {
    /// A decoded client command.
    type Command: Send;
    /// The game's handler marker in its command table.
    type Handler: Copy + Send + Sync;
    /// What login establishes (the account and whatever came with it).
    type Account: Send + Sync;
    /// The character chosen to play.
    type Selection: Send;

    /// The next client frame; an error ends the connection (a closed link,
    /// an idle timeout).
    fn next_frame(&mut self) -> impl Future<Output = Result<Vec<u8>>> + Send;

    /// Decode one frame; an error ends the connection.
    fn decode(&mut self, frame: &[u8]) -> Result<Self::Command>;

    /// The command's name in the command table.
    fn name(command: &Self::Command) -> &'static str;

    /// Run a command the table allows in the login phase. `frame` is the
    /// raw frame, for games that read extra fields from it.
    fn login(
        &mut self,
        handler: Self::Handler,
        command: Self::Command,
        frame: &[u8],
    ) -> impl Future<Output = Result<LoginStep<Self::Account, Self::Selection>>> + Send;

    /// Run a command the table allows in character select.
    fn select(
        &mut self,
        account: &Self::Account,
        handler: Self::Handler,
        command: Self::Command,
    ) -> impl Future<Output = Result<SelectStep<Self::Selection>>> + Send;
}

/// The outcome of the lobby.
#[derive(Debug)]
pub enum Admitted<A, S> {
    /// Play `S` as `A`.
    Play(A, S),
    /// A hook ended the connection.
    Left,
}

/// Run the login and character-select phases of one connection.
pub async fn run<L: Lobby>(
    lobby: &mut L,
    commands: &Registry<L::Handler>,
) -> Result<Admitted<L::Account, L::Selection>> {
    let account = loop {
        let frame = lobby.next_frame().await?;
        let command = lobby.decode(&frame)?;
        let handler = match gate(commands, L::name(&command), Phase::Login) {
            Gate::Run(handler) => handler,
            Gate::Ignore => continue,
            Gate::Disconnect => return Ok(Admitted::Left),
        };
        match lobby.login(handler, command, &frame).await? {
            LoginStep::Continue => {}
            LoginStep::Authenticated(account) => break account,
            LoginStep::Entered(account, selection) => {
                return Ok(Admitted::Play(account, selection));
            }
            LoginStep::Leave => return Ok(Admitted::Left),
        }
    };
    loop {
        let frame = lobby.next_frame().await?;
        let command = lobby.decode(&frame)?;
        let handler = match gate(commands, L::name(&command), Phase::CharacterSelect) {
            Gate::Run(handler) => handler,
            Gate::Ignore => continue,
            Gate::Disconnect => return Ok(Admitted::Left),
        };
        match lobby.select(&account, handler, command).await? {
            SelectStep::Continue => {}
            SelectStep::Selected(selection) => return Ok(Admitted::Play(account, selection)),
            SelectStep::Leave => return Ok(Admitted::Left),
        }
    }
}

/// What the phase gate does with one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate<H> {
    /// Run this handler.
    Run(H),
    /// Drop the command; the connection stays.
    Ignore,
    /// Close the connection (the table's [`OutOfPhase::Disconnect`]).
    Disconnect,
}

/// The phase gate: what to do with the command called `name` in `phase`.
/// Every loop that reads commands (login, character select, in world) uses
/// it, so a game's [`Registry::out_of_phase`] applies everywhere.
pub fn gate<H: Copy>(commands: &Registry<H>, name: &str, phase: Phase) -> Gate<H> {
    let route = commands.route(name, phase);
    let (name, allowed) = match route {
        Route::Run(entry) => return Gate::Run(entry.handler),
        Route::WrongPhase { name, allowed } => (name, Some(allowed)),
        Route::Unregistered => (name, None),
    };
    match commands.out_of_phase_policy() {
        OutOfPhase::Ignore => {
            tracing::debug!(
                command = name,
                ?phase,
                ?allowed,
                "command ignored in this phase"
            );
            Gate::Ignore
        }
        OutOfPhase::Disconnect => {
            tracing::warn!(
                command = name,
                ?phase,
                ?allowed,
                "command outside its phases; closing the connection"
            );
            Gate::Disconnect
        }
    }
}

/// The handler of `name` in `phase`, or `None` when the gate does not run
/// it (ignored or disconnecting).
pub fn allowed<H: Copy>(commands: &Registry<H>, name: &str, phase: Phase) -> Option<H> {
    match gate(commands, name, phase) {
        Gate::Run(handler) => Some(handler),
        Gate::Ignore | Gate::Disconnect => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::{Domain, Phases};
    use std::collections::VecDeque;

    /// Commands are single words; `say` is in-world only.
    struct Script {
        frames: VecDeque<&'static str>,
        calls: Vec<String>,
        select_phase: bool,
    }

    fn table() -> Registry<()> {
        let mut registry = Registry::new();
        registry
            .register(
                "ping",
                Phases::LOGIN.or(Phases::CHARACTER_SELECT),
                Domain::Connection,
                (),
            )
            .register("login", Phases::LOGIN, Domain::Connection, ())
            .register("bad", Phases::LOGIN, Domain::Connection, ())
            .register("pick", Phases::CHARACTER_SELECT, Domain::Connection, ())
            .register("say", Phases::IN_WORLD, Domain::Realm, ());
        registry
    }

    impl Lobby for Script {
        type Command = String;
        type Handler = ();
        type Account = String;
        type Selection = String;

        async fn next_frame(&mut self) -> Result<Vec<u8>> {
            self.frames
                .pop_front()
                .map(|frame| frame.as_bytes().to_vec())
                .ok_or_else(|| anyhow::anyhow!("closed"))
        }

        fn decode(&mut self, frame: &[u8]) -> Result<String> {
            Ok(String::from_utf8(frame.to_vec())?)
        }

        fn name(command: &String) -> &'static str {
            match command.as_str() {
                "ping" => "ping",
                "login" => "login",
                "bad" => "bad",
                "pick" => "pick",
                "say" => "say",
                _ => "unknown",
            }
        }

        async fn login(
            &mut self,
            _handler: (),
            command: String,
            _frame: &[u8],
        ) -> Result<LoginStep<String, String>> {
            self.calls.push(format!("login:{command}"));
            Ok(match command.as_str() {
                "login" if self.select_phase => LoginStep::Authenticated("acct".into()),
                "login" => LoginStep::Entered("acct".into(), "hero".into()),
                "bad" => LoginStep::Leave,
                _ => LoginStep::Continue,
            })
        }

        async fn select(
            &mut self,
            account: &String,
            _handler: (),
            command: String,
        ) -> Result<SelectStep<String>> {
            self.calls.push(format!("select:{account}:{command}"));
            Ok(match command.as_str() {
                "pick" => SelectStep::Selected("hero".into()),
                _ => SelectStep::Continue,
            })
        }
    }

    fn script(frames: &[&'static str], select_phase: bool) -> Script {
        Script {
            frames: frames.iter().copied().collect(),
            calls: Vec::new(),
            select_phase,
        }
    }

    #[tokio::test]
    async fn login_then_select_admits_the_chosen_character() {
        // Arrange
        let mut lobby = script(&["ping", "login", "ping", "pick"], true);

        // Act
        let admitted = run(&mut lobby, &table()).await.unwrap();

        // Assert
        assert!(
            matches!(admitted, Admitted::Play(account, hero) if account == "acct" && hero == "hero")
        );
        assert_eq!(
            lobby.calls,
            [
                "login:ping",
                "login:login",
                "select:acct:ping",
                "select:acct:pick"
            ]
        );
    }

    #[tokio::test]
    async fn commands_of_other_phases_never_reach_the_hooks() {
        // Arrange: an in-world command before login, a login command and an
        // unknown one during select.
        let mut lobby = script(&["say", "login", "login", "dance", "pick"], true);

        // Act
        let admitted = run(&mut lobby, &table()).await.unwrap();

        // Assert
        assert!(matches!(admitted, Admitted::Play(..)));
        assert_eq!(lobby.calls, ["login:login", "select:acct:pick"]);
    }

    #[tokio::test]
    async fn a_game_without_character_select_enters_from_login() {
        // Arrange
        let mut lobby = script(&["login"], false);

        // Act
        let admitted = run(&mut lobby, &table()).await.unwrap();

        // Assert
        assert!(
            matches!(admitted, Admitted::Play(account, hero) if account == "acct" && hero == "hero")
        );
    }

    #[tokio::test]
    async fn a_hook_can_end_the_connection() {
        // Arrange
        let mut lobby = script(&["bad", "login"], true);

        // Act
        let admitted = run(&mut lobby, &table()).await.unwrap();

        // Assert
        assert!(matches!(admitted, Admitted::Left));
        assert_eq!(lobby.calls, ["login:bad"]);
    }

    #[tokio::test]
    async fn a_strict_table_closes_the_connection_on_a_command_out_of_phase() {
        // Arrange: an in-world command before login.
        let mut lobby = script(&["say", "login", "pick"], true);
        let mut strict = table();
        strict.out_of_phase(OutOfPhase::Disconnect);

        // Act
        let admitted = run(&mut lobby, &strict).await.unwrap();

        // Assert
        assert!(matches!(admitted, Admitted::Left));
        assert!(lobby.calls.is_empty());
    }

    #[tokio::test]
    async fn a_strict_table_closes_the_connection_on_an_unknown_command() {
        // Arrange: logged in, then a command nobody registered.
        let mut lobby = script(&["login", "dance", "pick"], true);
        let mut strict = table();
        strict.out_of_phase(OutOfPhase::Disconnect);

        // Act
        let admitted = run(&mut lobby, &strict).await.unwrap();

        // Assert
        assert!(matches!(admitted, Admitted::Left));
        assert_eq!(lobby.calls, ["login:login"]);
    }

    #[test]
    fn the_gate_runs_ignores_or_disconnects() {
        // Arrange
        let lenient = table();
        let mut strict = table();
        strict.out_of_phase(OutOfPhase::Disconnect);

        // Act
        let gates = [
            gate(&lenient, "say", Phase::InWorld),
            gate(&lenient, "say", Phase::Login),
            gate(&strict, "say", Phase::Login),
            gate(&strict, "dance", Phase::InWorld),
        ];

        // Assert
        assert_eq!(
            gates,
            [
                Gate::Run(()),
                Gate::Ignore,
                Gate::Disconnect,
                Gate::Disconnect
            ]
        );
    }

    #[tokio::test]
    async fn a_closed_link_ends_the_lobby_with_its_error() {
        // Arrange
        let mut lobby = script(&["login"], true);

        // Act
        let result = run(&mut lobby, &table()).await;

        // Assert
        assert_eq!(result.unwrap_err().to_string(), "closed");
    }
}
