//! demo-grid's client on the engine's client half, against a real server.

use std::time::Duration;

use demo_game::client::{DemoClient, SendError};
use demo_game::protocol::{C2s, S2c};
use engine_client::reconnect::Backoff;

const FAST: Backoff = Backoff::new(Duration::from_millis(20), Duration::from_millis(200));

struct Server {
    url: String,
    directory: std::path::PathBuf,
}

impl Server {
    async fn start() -> Self {
        let directory = std::env::temp_dir().join(format!("demo-client-{}", uuid::Uuid::new_v4()));
        let storage_url = format!("sqlite://{}", directory.join("demo.sqlite3").display());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        tokio::spawn(async move { demo_game::serve(listener, &storage_url).await.unwrap() });
        Self { url, directory }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The next message that is not another player's movement.
async fn next_own(client: &mut DemoClient) -> S2c {
    loop {
        match tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .expect("a message in time")
            .expect("a message")
        {
            S2c::Appeared { .. } | S2c::Vanished { .. } => continue,
            message => return message,
        }
    }
}

#[tokio::test]
async fn the_client_logs_in_and_talks() {
    // Arrange
    let server = Server::start().await;
    let mut client = DemoClient::new(&server.url, "ann", "pw", FAST);
    client.log_in().await.unwrap();

    // Act
    client
        .send(C2s::Say {
            text: "hello".into(),
        })
        .await
        .unwrap();

    // Assert
    assert_eq!(
        next_own(&mut client).await,
        S2c::Said {
            name: "ann".into(),
            text: "hello".into()
        }
    );
}

#[tokio::test]
async fn an_in_world_command_waits_until_the_client_is_in_the_world() {
    // Arrange
    let server = Server::start().await;
    let mut client = DemoClient::new(&server.url, "bea", "pw", FAST);

    // Act
    let before = client
        .send(C2s::Say {
            text: "too early".into(),
        })
        .await;
    client.log_in().await.unwrap();
    let after = client.send(C2s::Say { text: "now".into() }).await;

    // Assert
    assert_eq!(before, Err(SendError::OutOfPhase));
    assert_eq!(after, Ok(()));
}

#[tokio::test]
async fn a_lost_connection_reconnects_and_continues_where_it_stopped() {
    // Arrange: walk a step, then lose the link.
    let server = Server::start().await;
    let mut client = DemoClient::new(&server.url, "cid", "pw", FAST);
    let (x, y) = client.log_in().await.unwrap();
    client.send(C2s::Move { dx: 1, dy: 0 }).await.unwrap();
    assert_eq!(
        next_own(&mut client).await,
        S2c::Moved {
            name: "cid".into(),
            x: x + 1,
            y
        }
    );
    client.drop_link();

    // Act
    let welcome = next_own(&mut client).await;

    // Assert: logged in again, at the saved position, and in the world.
    assert_eq!(welcome, S2c::Welcome { x: x + 1, y });
    assert!(client
        .gate()
        .admits(engine_client::phase::CommandPhase::InWorld));
}
