//! demo-grid end to end: a real server on a throwaway SQLite file and real
//! WebSocket clients.

use std::time::Duration;

use demo_game::protocol::{C2s, S2c};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Server {
    address: std::net::SocketAddr,
    directory: std::path::PathBuf,
}

impl Server {
    async fn start() -> Self {
        let directory = std::env::temp_dir().join(format!("demo-grid-{}", uuid::Uuid::new_v4()));
        let storage_url = format!("sqlite://{}", directory.join("demo.sqlite3").display());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { demo_game::serve(listener, &storage_url).await.unwrap() });
        Self { address, directory }
    }

    async fn connect(&self) -> Client {
        tokio_tungstenite::connect_async(format!("ws://{}/ws", self.address))
            .await
            .unwrap()
            .0
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

async fn send(client: &mut Client, message: C2s) {
    client
        .send(Message::Binary(
            engine_net::envelope::wrap_game(message.encode()).into(),
        ))
        .await
        .unwrap();
}

/// The next server message that is not a heartbeat.
async fn next(client: &mut Client) -> S2c {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("a server message in time")
            .expect("open link")
            .unwrap();
        if let Message::Binary(bytes) = frame {
            let Some(engine_net::envelope::Envelope::Game(payload)) =
                engine_net::envelope::open(&bytes)
            else {
                continue;
            };
            match S2c::decode(&payload).unwrap() {
                S2c::Heartbeat { .. } => continue,
                message => return message,
            }
        }
    }
}

async fn log_in(server: &Server, name: &str, password: &str) -> (Client, S2c) {
    let mut client = server.connect().await;
    send(
        &mut client,
        C2s::Login {
            name: name.into(),
            password: password.into(),
        },
    )
    .await;
    let reply = next(&mut client).await;
    (client, reply)
}

#[tokio::test]
async fn players_see_each_others_chat_and_moves() {
    // Arrange
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw-a").await;
    let (mut bob, _) = log_in(&server, "bob", "pw-b").await;

    // Act
    send(
        &mut ann,
        C2s::Say {
            text: "hi bob".into(),
        },
    )
    .await;
    send(&mut ann, C2s::Move { dx: 1, dy: -1 }).await;

    // Assert: bob was introduced to ann on entering, then sees her.
    assert_eq!(
        next(&mut bob).await,
        S2c::Appeared {
            name: "ann".into(),
            x: 16,
            y: 16
        }
    );
    assert_eq!(
        next(&mut bob).await,
        S2c::Said {
            name: "ann".into(),
            text: "hi bob".into()
        }
    );
    assert_eq!(
        next(&mut bob).await,
        S2c::Moved {
            name: "ann".into(),
            x: 17,
            y: 15
        }
    );
}

#[tokio::test]
async fn players_only_see_each_other_within_view() {
    // Arrange: both start in the middle and see each other.
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw-a").await;
    let (mut bob, _) = log_in(&server, "bob", "pw-b").await;
    assert!(matches!(next(&mut ann).await, S2c::Appeared { .. }));
    assert!(matches!(next(&mut bob).await, S2c::Appeared { .. }));

    // Act: bob walks out of view; ann moves while he cannot see her; bob
    // walks back.
    send(&mut bob, C2s::Move { dx: 15, dy: 0 }).await;
    let bob_left = (next(&mut bob).await, next(&mut bob).await);
    let ann_lost = next(&mut ann).await;
    send(&mut ann, C2s::Move { dx: 1, dy: 0 }).await;
    let _ = next(&mut ann).await;
    send(&mut bob, C2s::Say { text: "?".into() }).await;
    let bob_heard = next(&mut bob).await;
    send(&mut bob, C2s::Move { dx: -10, dy: 0 }).await;
    let bob_back = (next(&mut bob).await, next(&mut bob).await);
    let ann_said_to = next(&mut ann).await;
    let ann_sees = next(&mut ann).await;

    // Assert
    let at = |name: &str, x, y| S2c::Moved {
        name: name.into(),
        x,
        y,
    };
    assert_eq!(
        bob_left,
        (at("bob", 31, 16), S2c::Vanished { name: "ann".into() })
    );
    assert_eq!(ann_lost, S2c::Vanished { name: "bob".into() });
    assert_eq!(
        bob_heard,
        S2c::Said {
            name: "bob".into(),
            text: "?".into()
        },
        "ann's move must not reach bob out of view"
    );
    assert_eq!(
        bob_back,
        (
            at("bob", 21, 16),
            S2c::Appeared {
                name: "ann".into(),
                x: 17,
                y: 16
            }
        )
    );
    assert_eq!(
        (ann_said_to, ann_sees),
        (
            S2c::Said {
                name: "bob".into(),
                text: "?".into()
            },
            S2c::Appeared {
                name: "bob".into(),
                x: 21,
                y: 16
            }
        )
    );
}

#[tokio::test]
async fn a_leaving_player_vanishes_for_those_who_saw_them() {
    // Arrange
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw-a").await;
    let (mut bob, _) = log_in(&server, "bob", "pw-b").await;
    let _ = next(&mut ann).await;

    // Act
    send(&mut bob, C2s::Quit).await;
    while bob.next().await.is_some() {}
    let gone = next(&mut ann).await;

    // Assert
    assert_eq!(gone, S2c::Vanished { name: "bob".into() });
}

#[tokio::test]
async fn a_returning_player_continues_from_the_saved_position() {
    // Arrange
    let server = Server::start().await;
    let (mut ann, welcome) = log_in(&server, "ann", "pw").await;
    assert_eq!(welcome, S2c::Welcome { x: 16, y: 16 });
    send(&mut ann, C2s::Move { dx: 3, dy: 2 }).await;
    let _ = next(&mut ann).await;
    send(&mut ann, C2s::Quit).await;
    while ann.next().await.is_some() {}

    // Act
    let (_ann, welcome) = log_in(&server, "ann", "pw").await;

    // Assert
    assert_eq!(welcome, S2c::Welcome { x: 19, y: 18 });
}

#[tokio::test]
async fn a_wrong_password_and_a_second_login_are_refused() {
    // Arrange
    let server = Server::start().await;
    let (_ann, _) = log_in(&server, "ann", "right").await;

    // Act
    let (_, wrong) = log_in(&server, "ann", "wrong").await;
    let (_, twice) = log_in(&server, "ann", "right").await;

    // Assert
    assert_eq!(
        wrong,
        S2c::Refused {
            reason: "wrong password".into()
        }
    );
    assert_eq!(
        twice,
        S2c::Refused {
            reason: "already online".into()
        }
    );
}

#[tokio::test]
async fn the_server_sends_heartbeats_while_the_player_is_idle() {
    // Arrange
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw").await;

    // Act
    let mut heartbeats = 0;
    while heartbeats < 2 {
        let frame = tokio::time::timeout(Duration::from_secs(5), ann.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = frame {
            if let Some(engine_net::envelope::Envelope::Game(payload)) =
                engine_net::envelope::open(&bytes)
            {
                if let S2c::Heartbeat { .. } = S2c::decode(&payload).unwrap() {
                    heartbeats += 1;
                }
            }
        }
    }

    // Assert
    assert_eq!(heartbeats, 2);
}

#[tokio::test]
async fn a_browser_origin_is_refused_before_the_upgrade() {
    // Arrange: the demo admits no browser origins.
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let server = Server::start().await;
    let mut request = format!("ws://{}/ws", server.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Origin", "https://example.com".parse().unwrap());

    // Act
    let refused = tokio_tungstenite::connect_async(request).await;

    // Assert
    match refused {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), 403);
        }
        other => panic!("expected a refusal, got {:?}", other.map(|_| ())),
    }
}

/// The next engine-envelope message from the server that is not a heartbeat.
async fn next_engine(client: &mut Client) -> engine_net::envelope::Envelope {
    use engine_net::envelope::{open, Envelope};
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("a server message in time")
            .expect("open link")
            .unwrap();
        let Message::Binary(bytes) = frame else {
            continue;
        };
        match open(&bytes).expect("an engine frame") {
            Envelope::Game(game)
                if matches!(S2c::decode(&game).unwrap(), S2c::Heartbeat { .. }) =>
            {
                continue
            }
            envelope => return envelope,
        }
    }
}

#[tokio::test]
async fn an_engine_protocol_client_plays_inside_the_envelope() {
    // Arrange: a client that wraps every frame in the engine envelope.
    use engine_net::envelope::{seal, wrap_game, Envelope};
    let server = Server::start().await;
    let mut client = server.connect().await;
    let login = C2s::Login {
        name: "信封玩家".into(),
        password: "pw".into(),
    };

    // Act
    client
        .send(Message::Binary(wrap_game(login.encode()).into()))
        .await
        .unwrap();
    let welcome = next_engine(&mut client).await;
    client
        .send(Message::Binary(seal(&Envelope::Ping(42)).into()))
        .await
        .unwrap();
    let pong = next_engine(&mut client).await;

    // Assert: game messages come back wrapped; the engine answers its ping.
    let Envelope::Game(welcome) = welcome else {
        panic!("{welcome:?}");
    };
    assert!(matches!(
        S2c::decode(&welcome).unwrap(),
        S2c::Welcome { .. }
    ));
    assert_eq!(pong, Envelope::Pong(42));
}

#[tokio::test]
async fn a_client_offering_the_engine_subprotocol_gets_the_envelope() {
    // Arrange: a client that offers the subprotocol at the upgrade.
    use engine_net::envelope::{wrap_game, Envelope};
    use engine_net::protocol::SUBPROTOCOL;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let server = Server::start().await;
    let mut request = format!("ws://{}/ws", server.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", SUBPROTOCOL.parse().unwrap());
    let login = C2s::Login {
        name: "协商玩家".into(),
        password: "pw".into(),
    };

    // Act
    let (mut client, response) = tokio_tungstenite::connect_async(request).await.unwrap();
    client
        .send(Message::Binary(wrap_game(login.encode()).into()))
        .await
        .unwrap();
    let welcome = next_engine(&mut client).await;

    // Assert: the server agreed, and answers inside the envelope.
    assert_eq!(
        response.headers().get("Sec-WebSocket-Protocol").unwrap(),
        SUBPROTOCOL
    );
    let Envelope::Game(welcome) = welcome else {
        panic!("{welcome:?}");
    };
    assert!(matches!(
        S2c::decode(&welcome).unwrap(),
        S2c::Welcome { .. }
    ));
}

/// The next message that is not an introduction or a move.
async fn next_combat(client: &mut Client) -> S2c {
    loop {
        match next(client).await {
            S2c::Appeared { .. } | S2c::Moved { .. } => continue,
            message => return message,
        }
    }
}

#[tokio::test]
async fn a_melee_hit_reaches_the_attacker_and_the_target() {
    // Arrange: both start on the same cell.
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw-a").await;
    let (mut bob, _) = log_in(&server, "bob", "pw-b").await;

    // Act
    send(
        &mut ann,
        C2s::Attack {
            target: "bob".into(),
        },
    )
    .await;

    // Assert
    let hit = S2c::Hit {
        attacker: "ann".into(),
        target: "bob".into(),
        life: demo_game::MAX_LIFE - demo_game::DAMAGE,
    };
    assert_eq!(next_combat(&mut ann).await, hit);
    assert_eq!(next_combat(&mut bob).await, hit);
}

#[tokio::test]
async fn three_hits_defeat_the_target_and_bring_it_back_to_the_start() {
    // Arrange: bob stands on the neighbouring cell.
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw-a").await;
    let (mut bob, _) = log_in(&server, "bob", "pw-b").await;
    send(&mut bob, C2s::Move { dx: 1, dy: 0 }).await;
    assert_eq!(
        next_combat_or_move(&mut bob).await,
        S2c::Moved {
            name: "bob".into(),
            x: 17,
            y: 16
        }
    );

    // Act
    for _ in 0..3 {
        send(
            &mut ann,
            C2s::Attack {
                target: "bob".into(),
            },
        )
        .await;
    }

    // Assert
    let lives: Vec<i32> = [6, 2, 0].to_vec();
    for life in lives {
        assert_eq!(
            next_combat(&mut bob).await,
            S2c::Hit {
                attacker: "ann".into(),
                target: "bob".into(),
                life
            }
        );
    }
    assert_eq!(
        next_combat(&mut bob).await,
        S2c::Defeated { name: "bob".into() }
    );
    assert_eq!(
        next(&mut bob).await,
        S2c::Moved {
            name: "bob".into(),
            x: demo_game::START.0,
            y: demo_game::START.1
        }
    );
}

#[tokio::test]
async fn an_attack_out_of_reach_is_refused() {
    // Arrange: bob walks two cells away.
    let server = Server::start().await;
    let (mut ann, _) = log_in(&server, "ann", "pw-a").await;
    let (mut bob, _) = log_in(&server, "bob", "pw-b").await;
    send(&mut bob, C2s::Move { dx: 2, dy: 0 }).await;
    assert!(matches!(
        next_combat_or_move(&mut bob).await,
        S2c::Moved { x: 18, .. }
    ));

    // Act
    send(
        &mut ann,
        C2s::Attack {
            target: "bob".into(),
        },
    )
    .await;

    // Assert
    assert_eq!(
        next_combat(&mut ann).await,
        S2c::Refused {
            reason: "out of reach".into()
        }
    );
}

/// The next message that is not an introduction.
async fn next_combat_or_move(client: &mut Client) -> S2c {
    loop {
        match next(client).await {
            S2c::Appeared { .. } => continue,
            message => return message,
        }
    }
}

/// Whether the server closes `client` (heartbeats aside) within 5 s.
async fn closed(client: &mut Client) -> bool {
    loop {
        match tokio::time::timeout(Duration::from_secs(5), client.next()).await {
            Err(_) => return false,
            Ok(None) | Ok(Some(Err(_))) | Ok(Some(Ok(Message::Close(_)))) => return true,
            Ok(Some(Ok(_))) => continue,
        }
    }
}

#[tokio::test]
async fn a_command_before_logging_in_closes_the_connection() {
    // Arrange
    let server = Server::start().await;
    let mut client = server.connect().await;

    // Act
    send(
        &mut client,
        C2s::Say {
            text: "too early".into(),
        },
    )
    .await;

    // Assert
    assert!(closed(&mut client).await);
}

#[tokio::test]
async fn logging_in_again_while_playing_closes_the_connection() {
    // Arrange
    let server = Server::start().await;
    let (mut client, _) = log_in(&server, "bea", "pw").await;

    // Act
    send(
        &mut client,
        C2s::Login {
            name: "bea".into(),
            password: "pw".into(),
        },
    )
    .await;

    // Assert
    assert!(closed(&mut client).await);
}
