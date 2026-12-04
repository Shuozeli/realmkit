//! Retiring older clients (`connection::PlainLinks`): a client without the
//! engine envelope gets the game's notice and a close, while a client that
//! speaks the envelope is served as before.

use std::sync::Arc;
use std::time::Duration;

use engine_net::connection::PlainLinks;
use engine_net::endpoint::{Accepted, Endpoint, LinkSetup, Refusal};
use engine_net::envelope::{self, Envelope};
use engine_net::liveness::{Limits, PLAIN_REFUSED_CLOSE_CODE};
use futures_util::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

/// Echoes every game frame back.
struct Echo {
    plain: PlainLinks,
}

impl Endpoint for Echo {
    type Ticket = ();
    type Context = ();

    async fn admit(&self, _headers: &axum::http::HeaderMap) -> Result<(), Refusal> {
        Ok(())
    }

    async fn open(&self) -> LinkSetup<()> {
        LinkSetup {
            limits: Limits::DEFAULT,
            transform: None,
            plain: self.plain.clone(),
            context: (),
        }
    }

    async fn run(&self, _ticket: (), _context: (), link: Accepted) {
        let Accepted { mut send, recv, .. } = link;
        let mut frames = recv.into_messages();
        while let Some(frame) = frames.recv().await {
            if send.write_all(&frame).await.is_err() {
                break;
            }
        }
    }

    async fn finish(&self, _context: ()) -> bool {
        false
    }
}

async fn serve(plain: PlainLinks) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().route(
        "/ws",
        engine_net::endpoint::route(Arc::new(Echo { plain }), 64 * 1024),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("ws://{address}/ws")
}

type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The next data or close message (pings aside).
async fn next(client: &mut Client) -> Message {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("a message in time")
            .expect("open link")
            .expect("readable message");
        if !matches!(message, Message::Ping(_) | Message::Pong(_)) {
            return message;
        }
    }
}

#[tokio::test]
async fn a_client_without_the_envelope_gets_the_notice_and_a_close() {
    // Arrange
    let url = serve(PlainLinks::Refuse(b"please update".to_vec())).await;
    let (mut client, _) = tokio_tungstenite::connect_async(url).await.unwrap();

    // Act
    client
        .send(Message::Binary(vec![1, 2, 3].into()))
        .await
        .unwrap();

    // Assert
    assert_eq!(
        next(&mut client).await,
        Message::Binary(b"please update".to_vec().into())
    );
    match next(&mut client).await {
        Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), PLAIN_REFUSED_CLOSE_CODE),
        other => panic!("expected a close, got {other:?}"),
    }
}

#[tokio::test]
async fn a_client_speaking_the_envelope_is_still_served() {
    // Arrange
    let url = serve(PlainLinks::Refuse(b"please update".to_vec())).await;
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        engine_net::protocol::SUBPROTOCOL.parse().unwrap(),
    );
    let (mut client, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    // Act
    let frame = envelope::seal(&Envelope::Game(vec![7, 8]));
    client.send(Message::Binary(frame.into())).await.unwrap();

    // Assert
    let Message::Binary(reply) = next(&mut client).await else {
        panic!("expected a binary reply");
    };
    assert_eq!(envelope::open(&reply), Some(Envelope::Game(vec![7, 8])));
}

#[tokio::test]
async fn a_game_that_serves_plain_clients_still_does() {
    // Arrange
    let url = serve(PlainLinks::Serve).await;
    let (mut client, _) = tokio_tungstenite::connect_async(url).await.unwrap();

    // Act
    client
        .send(Message::Binary(vec![1, 2, 3].into()))
        .await
        .unwrap();

    // Assert
    assert_eq!(
        next(&mut client).await,
        Message::Binary(vec![1, 2, 3].into())
    );
}
