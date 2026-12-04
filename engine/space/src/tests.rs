use super::*;

const VIEW: View = View::new(10, 6);

fn space() -> Interest<&'static str> {
    Interest::new(VIEW)
}

fn known(space: &Interest<&'static str>, viewer: &'static str) -> Vec<&'static str> {
    space.known_by(&viewer).copied().collect()
}

#[test]
fn two_viewers_in_view_are_introduced_to_each_other() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);

    // Act
    let changes = space.enter("bob", Point::new(10, -6), true);

    // Assert: the view's edges are inside it.
    assert_eq!(changes.appeared, [("ann", "bob"), ("bob", "ann")]);
    assert_eq!(known(&space, "ann"), ["bob"]);
    assert_eq!(known(&space, "bob"), ["ann"]);
}

#[test]
fn an_entity_outside_the_view_is_not_introduced() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);

    // Act
    let changes = space.enter("bob", Point::new(0, 7), true);

    // Assert
    assert!(changes.is_empty());
    assert!(known(&space, "ann").is_empty());
}

#[test]
fn a_non_viewer_is_seen_but_learns_nothing() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);

    // Act
    let changes = space.enter("wolf", Point::new(3, 3), false);

    // Assert
    assert_eq!(changes.appeared, [("ann", "wolf")]);
    assert!(known(&space, "wolf").is_empty());
    assert_eq!(
        space.viewers_of(&"wolf").copied().collect::<Vec<_>>(),
        ["ann"]
    );
}

#[test]
fn a_move_inside_the_view_goes_to_its_watchers() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);
    space.enter("bob", Point::new(2, 0), true);
    space.enter("wolf", Point::new(-2, 0), false);

    // Act
    let changes = space.move_to(&"wolf", Point::new(-3, 1));

    // Assert
    assert_eq!(changes.moved_for, ["ann", "bob"]);
    assert!(changes.appeared.is_empty() && changes.vanished.is_empty());
}

#[test]
fn walking_out_of_view_makes_both_sides_forget() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);
    space.enter("bob", Point::new(5, 0), true);

    // Act
    let changes = space.move_to(&"bob", Point::new(11, 0));

    // Assert
    assert_eq!(changes.vanished, [("ann", "bob"), ("bob", "ann")]);
    assert!(changes.moved_for.is_empty());
    assert!(known(&space, "ann").is_empty() && known(&space, "bob").is_empty());
}

#[test]
fn walking_into_view_introduces_both_sides() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);
    space.enter("bob", Point::new(30, 0), true);

    // Act
    let changes = space.move_to(&"bob", Point::new(10, 0));

    // Assert
    assert_eq!(changes.appeared, [("ann", "bob"), ("bob", "ann")]);
    assert!(changes.vanished.is_empty() && changes.moved_for.is_empty());
}

#[test]
fn leaving_makes_every_viewer_forget() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);
    space.enter("bob", Point::new(1, 1), true);
    space.enter("cat", Point::new(-1, -1), true);

    // Act
    let changes = space.leave(&"bob");

    // Assert
    assert_eq!(changes.vanished, [("ann", "bob"), ("cat", "bob")]);
    assert_eq!(known(&space, "ann"), ["cat"]);
    assert!(!space.contains(&"bob"));
}

#[test]
fn entering_again_moves_the_entity_through_a_leave() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(0, 0), true);
    space.enter("bob", Point::new(1, 0), true);

    // Act
    let changes = space.enter("bob", Point::new(100, 100), true);

    // Assert
    assert_eq!(changes.vanished, [("ann", "bob")]);
    assert_eq!(space.position(&"bob"), Some(Point::new(100, 100)));
    assert!(known(&space, "ann").is_empty() && known(&space, "bob").is_empty());
}

#[test]
fn negative_coordinates_use_their_own_cells() {
    // Arrange
    let mut space = space();
    space.enter("ann", Point::new(-1, -1), true);

    // Act
    let near = space.enter("bob", Point::new(-11, -7), true);
    let far = space.enter("cat", Point::new(-12, -1), true);

    // Assert
    assert_eq!(near.appeared, [("ann", "bob"), ("bob", "ann")]);
    assert_eq!(far.appeared, [("bob", "cat"), ("cat", "bob")]);
}

#[test]
fn known_sets_always_match_what_each_viewer_sees() {
    // Arrange: a deterministic random walk of viewers and non-viewers.
    let mut space = Interest::new(View::new(8, 5));
    let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = move |bound: i32| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % bound as u64) as i32
    };
    let keys: Vec<u32> = (0..12).collect();
    for &key in &keys {
        let at = Point::new(next(60) - 30, next(40) - 20);
        space.enter(key, at, !key.is_multiple_of(3));
    }

    // Act
    for _ in 0..400 {
        let key = keys[next(keys.len() as i32) as usize];
        match next(10) {
            0 => {
                space.leave(&key);
            }
            1 => {
                space.enter(
                    key,
                    Point::new(next(60) - 30, next(40) - 20),
                    !key.is_multiple_of(3),
                );
            }
            _ => {
                if let Some(at) = space.position(&key) {
                    space.move_to(&key, Point::new(at.x + next(9) - 4, at.y + next(7) - 3));
                }
            }
        }

        // Assert
        for &viewer in &keys {
            let Some(at) = space.position(&viewer) else {
                continue;
            };
            let expected: Vec<u32> = if viewer % 3 != 0 {
                keys.iter()
                    .copied()
                    .filter(|other| *other != viewer)
                    .filter(|other| {
                        space
                            .position(other)
                            .is_some_and(|there| space.view().contains(at, there))
                    })
                    .collect()
            } else {
                Vec::new()
            };
            assert_eq!(
                space.known_by(&viewer).copied().collect::<Vec<_>>(),
                expected
            );
            for other in &expected {
                assert!(space.viewers_of(other).any(|seen_by| *seen_by == viewer));
            }
        }
    }
}
