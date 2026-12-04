//! demo-grid's wire format: one WebSocket binary message per frame, the
//! first byte is the kind, text fields are UTF-8 separated by a zero byte,
//! numbers are little-endian. No JSON anywhere.

use anyhow::{bail, Context, Result};

/// Client to server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum C2s {
    Login {
        name: String,
        password: String,
    },
    Say {
        text: String,
    },
    Move {
        dx: i8,
        dy: i8,
    },
    /// Hit `target`, who must stand on a neighbouring cell.
    Attack {
        target: String,
    },
    Quit,
}

/// Server to client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S2c {
    Welcome {
        x: i32,
        y: i32,
    },
    Refused {
        reason: String,
    },
    Said {
        name: String,
        text: String,
    },
    Moved {
        name: String,
        x: i32,
        y: i32,
    },
    Heartbeat {
        sequence: u32,
    },
    /// `name` came into this player's view, at `x`, `y`.
    Appeared {
        name: String,
        x: i32,
        y: i32,
    },
    /// `name` left this player's view.
    Vanished {
        name: String,
    },
    /// `attacker` hit `target`, who has `life` left.
    Hit {
        attacker: String,
        target: String,
        life: i32,
    },
    /// `name` lost all life; it comes back at the start cell with full life.
    Defeated {
        name: String,
    },
}

fn text(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec()).context("text field is not UTF-8")
}

fn split_pair(bytes: &[u8]) -> Result<(String, &[u8])> {
    let zero = bytes
        .iter()
        .position(|byte| *byte == 0)
        .context("missing field separator")?;
    Ok((text(&bytes[..zero])?, &bytes[zero + 1..]))
}

fn i32_at(bytes: &[u8], at: usize) -> Result<i32> {
    let slice = bytes.get(at..at + 4).context("short number")?;
    Ok(i32::from_le_bytes(slice.try_into()?))
}

impl C2s {
    /// Every command's name, as [`C2s::name`] gives it.
    pub const NAMES: [&'static str; 5] = ["Login", "Say", "Move", "Attack", "Quit"];

    /// The command's name, for the command table.
    pub fn name(&self) -> &'static str {
        match self {
            C2s::Login { .. } => "Login",
            C2s::Say { .. } => "Say",
            C2s::Move { .. } => "Move",
            C2s::Attack { .. } => "Attack",
            C2s::Quit => "Quit",
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            C2s::Login { name, password } => {
                [&[1u8][..], name.as_bytes(), &[0], password.as_bytes()].concat()
            }
            C2s::Say { text } => [&[2u8][..], text.as_bytes()].concat(),
            C2s::Move { dx, dy } => vec![3, *dx as u8, *dy as u8],
            C2s::Quit => vec![4],
            C2s::Attack { target } => [&[5u8][..], target.as_bytes()].concat(),
        }
    }

    pub fn decode(frame: &[u8]) -> Result<Self> {
        let (&kind, body) = frame.split_first().context("empty frame")?;
        Ok(match kind {
            1 => {
                let (name, rest) = split_pair(body)?;
                C2s::Login {
                    name,
                    password: text(rest)?,
                }
            }
            2 => C2s::Say { text: text(body)? },
            3 => match body {
                [dx, dy] => C2s::Move {
                    dx: *dx as i8,
                    dy: *dy as i8,
                },
                _ => bail!("malformed move"),
            },
            4 => C2s::Quit,
            5 => C2s::Attack {
                target: text(body)?,
            },
            other => bail!("unknown client message kind {other}"),
        })
    }
}

impl S2c {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            S2c::Welcome { x, y } => [&[1u8][..], &x.to_le_bytes(), &y.to_le_bytes()].concat(),
            S2c::Refused { reason } => [&[2u8][..], reason.as_bytes()].concat(),
            S2c::Said { name, text } => {
                [&[3u8][..], name.as_bytes(), &[0], text.as_bytes()].concat()
            }
            S2c::Moved { name, x, y } => [
                &[4u8][..],
                name.as_bytes(),
                &[0],
                &x.to_le_bytes(),
                &y.to_le_bytes(),
            ]
            .concat(),
            S2c::Heartbeat { sequence } => [&[5u8][..], &sequence.to_le_bytes()].concat(),
            S2c::Appeared { name, x, y } => [
                &[6u8][..],
                name.as_bytes(),
                &[0],
                &x.to_le_bytes(),
                &y.to_le_bytes(),
            ]
            .concat(),
            S2c::Vanished { name } => [&[7u8][..], name.as_bytes()].concat(),
            S2c::Hit {
                attacker,
                target,
                life,
            } => [
                &[8u8][..],
                attacker.as_bytes(),
                &[0],
                target.as_bytes(),
                &[0],
                &life.to_le_bytes(),
            ]
            .concat(),
            S2c::Defeated { name } => [&[9u8][..], name.as_bytes()].concat(),
        }
    }

    pub fn decode(frame: &[u8]) -> Result<Self> {
        let (&kind, body) = frame.split_first().context("empty frame")?;
        Ok(match kind {
            1 => S2c::Welcome {
                x: i32_at(body, 0)?,
                y: i32_at(body, 4)?,
            },
            2 => S2c::Refused {
                reason: text(body)?,
            },
            3 => {
                let (name, rest) = split_pair(body)?;
                S2c::Said {
                    name,
                    text: text(rest)?,
                }
            }
            4 => {
                let (name, rest) = split_pair(body)?;
                S2c::Moved {
                    name,
                    x: i32_at(rest, 0)?,
                    y: i32_at(rest, 4)?,
                }
            }
            5 => S2c::Heartbeat {
                sequence: u32::from_le_bytes(body.try_into().context("short heartbeat")?),
            },
            6 => {
                let (name, rest) = split_pair(body)?;
                S2c::Appeared {
                    name,
                    x: i32_at(rest, 0)?,
                    y: i32_at(rest, 4)?,
                }
            }
            7 => S2c::Vanished { name: text(body)? },
            8 => {
                let (attacker, rest) = split_pair(body)?;
                let (target, rest) = split_pair(rest)?;
                S2c::Hit {
                    attacker,
                    target,
                    life: i32_at(rest, 0)?,
                }
            }
            9 => S2c::Defeated { name: text(body)? },
            other => bail!("unknown server message kind {other}"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_message_round_trips() {
        // Arrange
        let client = [
            C2s::Login {
                name: "ann".into(),
                password: "pw".into(),
            },
            C2s::Say {
                text: "hello 世界".into(),
            },
            C2s::Move { dx: -1, dy: 1 },
            C2s::Attack {
                target: "bob".into(),
            },
            C2s::Quit,
        ];
        let server = [
            S2c::Welcome { x: -3, y: 7 },
            S2c::Refused {
                reason: "wrong password".into(),
            },
            S2c::Said {
                name: "ann".into(),
                text: "hi".into(),
            },
            S2c::Moved {
                name: "ann".into(),
                x: 1,
                y: -2,
            },
            S2c::Heartbeat { sequence: 9 },
            S2c::Appeared {
                name: "bob".into(),
                x: 4,
                y: -5,
            },
            S2c::Vanished { name: "bob".into() },
            S2c::Hit {
                attacker: "ann".into(),
                target: "bob".into(),
                life: 6,
            },
            S2c::Defeated { name: "bob".into() },
        ];

        // Act
        let client_back: Vec<C2s> = client
            .iter()
            .map(|message| C2s::decode(&message.encode()).unwrap())
            .collect();
        let server_back: Vec<S2c> = server
            .iter()
            .map(|message| S2c::decode(&message.encode()).unwrap())
            .collect();

        // Assert
        assert_eq!(client_back, client);
        assert_eq!(server_back, server);
    }

    #[test]
    fn malformed_frames_are_refused() {
        // Arrange
        let frames: [&[u8]; 3] = [&[], &[9], &[3, 1]];

        // Act
        let decoded: Vec<bool> = frames
            .iter()
            .map(|frame| C2s::decode(frame).is_ok())
            .collect();

        // Assert
        assert_eq!(decoded, [false, false, false]);
    }
}
