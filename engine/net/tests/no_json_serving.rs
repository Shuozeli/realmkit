//! The engine serves no JSON (docs/design.md, "No JSON on the serving
//! boundary"): no engine source names a JSON content type or sends a text
//! frame, and the connection pump sends binary messages only and refuses
//! inbound text frames.

use std::fs;
use std::path::{Path, PathBuf};

fn rust_files(root: &Path, output: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(root).expect("read source directory") {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            rust_files(&path, output);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            output.push(path);
        }
    }
}

fn engine_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

#[test]
fn no_engine_source_can_emit_json() {
    // Arrange
    let mut files = Vec::new();
    for entry in fs::read_dir(engine_root()).expect("read engine crates") {
        let source = entry.expect("engine crate").path().join("src");
        if source.is_dir() {
            rust_files(&source, &mut files);
        }
    }
    // The guard itself names the forbidden content types.
    let guard = engine_root().join("net/src/serving.rs");
    assert!(guard.is_file(), "the no-JSON serving guard moved");

    // Act
    let offending: Vec<String> = files
        .iter()
        .filter(|path| **path != guard)
        .flat_map(|path| {
            let source = fs::read_to_string(path).expect("read engine source");
            [
                "application/json",
                "text/json",
                "axum::Json",
                "socket.send(Message::Text",
            ]
            .into_iter()
            .filter(move |token| source.contains(token))
            .map(move |token| format!("{}: {token}", path.display()))
        })
        .collect();

    // Assert
    assert!(offending.is_empty(), "JSON serving tokens: {offending:?}");
}

#[test]
fn the_pump_sends_binary_messages_and_refuses_text() {
    // Arrange
    let pump = fs::read_to_string(engine_root().join("net/src/liveness.rs")).expect("read pump");

    // Act
    let binary_sends = pump
        .matches("send_frame(&mut socket, &limits, data)")
        .count();

    // Assert
    assert!(pump.contains("send_bounded(socket, limits, Message::Binary(message))"));
    assert_eq!(binary_sends, 2);
    assert!(pump.contains("Some(Ok(Message::Text(_)))"));
    assert!(pump.matches("Message::Text(").count() <= 1);
}
