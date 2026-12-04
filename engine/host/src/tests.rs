use super::*;
use std::time::Duration;

fn owner() -> (Owner<Vec<u32>, &'static str>, JoinHandle<Vec<u32>>) {
    Owner::spawn(Vec::new(), Options::named("test-owner"))
}

#[tokio::test]
async fn run_returns_the_job_s_result_after_earlier_jobs() {
    // Arrange
    let (owner, _task) = owner();
    owner.post(|state, _| state.push(1)).unwrap();

    // Act
    let seen = owner
        .run(|state, _| {
            state.push(2);
            state.clone()
        })
        .await
        .unwrap();

    // Assert
    assert_eq!(seen, [1, 2]);
}

#[tokio::test]
async fn the_state_comes_back_when_every_handle_is_dropped() {
    // Arrange
    let (owner, task) = owner();
    owner.post(|state, _| state.push(7)).unwrap();

    // Act
    drop(owner);
    let state = task.await.unwrap();

    // Assert
    assert_eq!(state, [7]);
}

// The busy job blocks its thread, so the test needs a second one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_queue_refuses_the_job() {
    // Arrange: a one-job queue, and an owner busy until released.
    let options = Options {
        capacity: 1,
        ..Options::named("full")
    };
    let (owner, _task) = Owner::<(), ()>::spawn((), options);
    let (hold, release) = std::sync::mpsc::channel::<()>();
    owner
        .post(move |_, _| {
            let _ = release.recv();
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    owner.post(|_, _| {}).unwrap();

    // Act
    let refused = owner.post(|_, _| {});

    // Assert
    assert_eq!(refused, Err(OwnerError::Full));
    hold.send(()).unwrap();
}

#[tokio::test]
async fn a_gated_key_waits_while_other_jobs_run() {
    // Arrange: "甲" is gated (a commit in flight).
    let (owner, _task) = owner();
    owner.post(|_, ctx| ctx.gate("甲")).unwrap();

    // Act
    owner.post_for("甲", |state, _| state.push(1)).unwrap();
    owner.post_for("乙", |state, _| state.push(2)).unwrap();
    let before = owner.run(|state, _| state.clone()).await.unwrap();
    owner.post(|_, ctx| ctx.release(&"甲")).unwrap();
    let after = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(before, [2]);
    assert_eq!(after, [2, 1]);
}

#[tokio::test]
async fn released_jobs_run_in_arrival_order() {
    // Arrange
    let (owner, _task) = owner();
    owner.post(|_, ctx| ctx.gate("甲")).unwrap();
    for value in [1, 2, 3] {
        owner
            .post_for("甲", move |state, _| state.push(value))
            .unwrap();
    }

    // Act
    let state = owner
        .run_for("乙", |_, ctx| ctx.release(&"甲"))
        .await
        .map(|()| ());
    let seen = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert!(state.is_ok());
    assert_eq!(seen, [1, 2, 3]);
}

#[tokio::test]
async fn a_released_job_may_gate_its_key_again() {
    // Arrange: the first waiting job starts another commit.
    let (owner, _task) = owner();
    owner.post(|_, ctx| ctx.gate("甲")).unwrap();
    owner
        .post_for("甲", |state, ctx| {
            state.push(1);
            ctx.gate("甲");
        })
        .unwrap();
    owner.post_for("甲", |state, _| state.push(2)).unwrap();

    // Act
    owner.post(|_, ctx| ctx.release(&"甲")).unwrap();
    let seen = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert: the second job waits for the new commit.
    assert_eq!(seen, [1]);
}

#[tokio::test]
async fn a_follow_up_on_a_free_key_runs_right_after_its_job() {
    // Arrange: a later job is already queued.
    let (owner, _task) = owner();
    owner
        .post(|state, ctx| {
            state.push(1);
            ctx.after("脚本", |state, _| state.push(2));
        })
        .unwrap();
    owner.post(|state, _| state.push(3)).unwrap();

    // Act
    let seen = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(seen, [1, 2, 3]);
}

#[tokio::test]
async fn a_follow_up_on_a_gated_resource_waits_for_its_release() {
    // Arrange: "脚本" is a shared resource held by one player's commit.
    let (owner, _task) = owner();
    owner.post(|_, ctx| ctx.gate("脚本")).unwrap();

    // Act: another player's job needs it, hands over the rest, and other
    // work keeps running.
    owner
        .post_for("乙", |_, ctx| {
            ctx.after("脚本", |state, _| state.push(1))
        })
        .unwrap();
    owner.post(|state, _| state.push(2)).unwrap();
    let before = owner.run(|state, _| state.clone()).await.unwrap();
    owner.post(|_, ctx| ctx.release(&"脚本")).unwrap();
    let after = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(before, [2]);
    assert_eq!(after, [2, 1]);
}

#[tokio::test]
async fn follow_ups_wait_behind_jobs_already_waiting_for_the_key() {
    // Arrange
    let (owner, _task) = owner();
    owner.post(|_, ctx| ctx.gate("脚本")).unwrap();
    owner.post_for("脚本", |state, _| state.push(1)).unwrap();
    owner
        .post(|_, ctx| ctx.after("脚本", |state, _| state.push(2)))
        .unwrap();

    // Act
    owner.post(|_, ctx| ctx.release(&"脚本")).unwrap();
    let seen = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(seen, [1, 2]);
}

#[tokio::test]
async fn a_follow_up_that_takes_the_resource_holds_the_next_one_back() {
    // Arrange: two follow-ups for a free resource; the first takes it.
    let (owner, _task) = owner();
    owner
        .post(|_, ctx| {
            ctx.after("脚本", |state, ctx| {
                state.push(1);
                ctx.gate("脚本");
            });
            ctx.after("脚本", |state, _| state.push(2));
        })
        .unwrap();

    // Act
    let held = owner.run(|state, _| state.clone()).await.unwrap();
    owner.post(|_, ctx| ctx.release(&"脚本")).unwrap();
    let released = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(held, [1]);
    assert_eq!(released, [1, 2]);
}

#[tokio::test]
async fn the_tick_runs_once_per_frame_of_the_controlled_clock() {
    // Arrange: a 40 ms frame on a paused controlled clock.
    let clock = engine_clock::controlled_clock_start_paused(Some(1_000_000));
    let options = Options {
        tick: Some(Tick {
            clock: clock.clone(),
            pacing: Pacing::new(Duration::from_millis(40), Duration::from_secs(1)),
            replay: false,
            run: Box::new(
                |state: &mut Vec<u32>, ctx: &mut Ctx<Vec<u32>, &'static str>, _: Frame| {
                    state.push(ctx.tick() as u32)
                },
            ),
        }),
        ..Options::named("ticking")
    };
    let (owner, _task) = Owner::spawn(Vec::new(), options);
    let first = owner.run(|state, _| state.len()).await.unwrap();

    // Act: four more frames.
    clock.advance(Duration::from_millis(160)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let ticks = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert: frame 0 ran at start, then one per 40 ms.
    assert!(first <= 1);
    assert_eq!(ticks, [0, 1, 2, 3, 4]);
    assert_eq!(owner.stats().ticks(), 5);
}

/// A tick on a paused controlled clock that records, per frame, when it
/// was due, when the next one is due (both in ms after the start) and how
/// many frames were dropped.
fn frame_log(
    clock: &engine_clock::SharedSimulationClock,
    replay: bool,
) -> Tick<Vec<(u64, u64, u64)>, ()> {
    let start = clock.now();
    Tick {
        clock: clock.clone(),
        pacing: Pacing::new(Duration::from_millis(40), Duration::from_millis(80)),
        replay,
        run: Box::new(
            move |state: &mut Vec<(u64, u64, u64)>, _: &mut Ctx<_, ()>, frame: Frame| {
                let ms = |at: std::time::Instant| at.duration_since(start).as_millis() as u64;
                state.push((ms(frame.due), ms(frame.next), frame.dropped));
            },
        ),
    }
}

#[tokio::test]
async fn a_tick_behind_by_more_than_the_backlog_drops_the_missed_frames() {
    // Arrange: 40 ms frames, 80 ms tolerated.
    let clock = engine_clock::controlled_clock_start_paused(Some(1_000_000));
    let options = Options {
        tick: Some(frame_log(&clock, false)),
        ..Options::named("shedding")
    };
    let (owner, _task) = Owner::spawn(Vec::new(), options);
    owner.run(|state, _| state.len()).await.unwrap();

    // Act: the clock jumps 400 ms.
    clock.advance(Duration::from_millis(400)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let frames = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert: frame 0, then the frame due at 40 ms runs late and the eight
    // after it are dropped; the next one is due a frame after now.
    assert_eq!(frames, [(0, 40, 0), (40, 440, 8)]);
}

#[tokio::test]
async fn a_replaying_tick_runs_every_frame_of_a_jump() {
    // Arrange
    let clock = engine_clock::controlled_clock_start_paused(Some(1_000_000));
    let options = Options {
        tick: Some(frame_log(&clock, true)),
        ..Options::named("replaying")
    };
    let (owner, _task) = Owner::spawn(Vec::new(), options);
    owner.run(|state, _| state.len()).await.unwrap();

    // Act
    clock.advance(Duration::from_millis(400)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let frames = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert: every 40 ms frame up to 400 ms ran, none dropped.
    let expected: Vec<(u64, u64, u64)> = (0..=10)
        .map(|frame| (frame * 40, frame * 40 + 40, 0))
        .collect();
    assert_eq!(frames, expected);
}

#[tokio::test]
async fn a_started_passive_owner_runs_jobs_from_handles_cloned_before() {
    // Arrange: a handle cloned while the owner is passive.
    let owner = Owner::<Vec<u32>, ()>::passive(Vec::new(), "late");
    let before = owner.clone();
    owner.lease().await.push(1);

    // Act
    let _task = owner.start(None).unwrap();
    before.post(|state, _| state.push(2)).unwrap();
    let state = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(state, [1, 2]);
}

#[tokio::test]
async fn a_started_owner_runs_its_tick() {
    // Arrange
    let clock = engine_clock::controlled_clock_start_paused(Some(1_000_000));
    let owner = Owner::<Vec<(u64, u64, u64)>, ()>::passive(Vec::new(), "late-tick");

    // Act
    let _task = owner.start(Some(frame_log(&clock, true))).unwrap();
    clock.advance(Duration::from_millis(80)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let frames = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(frames, [(0, 40, 0), (40, 80, 0), (80, 120, 0)]);
}

#[tokio::test]
async fn an_owner_starts_only_once() {
    // Arrange
    let owner = Owner::<Vec<u32>, ()>::passive(Vec::new(), "once");
    let _task = owner.start(None).unwrap();

    // Act
    let again = owner.start(None);

    // Assert
    assert_eq!(again.err(), Some(OwnerError::Stopped));
}

#[tokio::test]
async fn stats_count_jobs_and_the_slowest_hold() {
    // Arrange
    let (owner, _task) = owner();

    // Act
    owner
        .run(|_, _| std::thread::sleep(Duration::from_millis(5)))
        .await
        .unwrap();

    // Assert
    assert_eq!(owner.stats().jobs(), 1);
    assert!(owner.stats().slowest_job() >= Duration::from_millis(5));
}

#[tokio::test]
async fn a_lease_changes_the_state_between_jobs() {
    // Arrange
    let (owner, _task) = owner();
    owner.post(|state, _| state.push(1)).unwrap();

    // Act
    owner.run(|_, _| ()).await.unwrap();
    owner.lease().await.push(2);
    let seen = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(seen, [1, 2]);
    assert_eq!(owner.stats().leases(), 1);
}

#[tokio::test]
async fn a_lease_for_a_gated_key_waits_for_its_release() {
    // Arrange: "甲" is gated (a commit in flight).
    let (owner, _task) = owner();
    owner.run(|_, ctx| ctx.gate("甲")).await.unwrap();
    let waiting = {
        let owner = owner.clone();
        tokio::spawn(async move {
            owner.lease_for(&"甲").await.push(1);
        })
    };
    tokio::task::yield_now().await;

    // Act
    let before = owner.lease().await.clone();
    owner.run(|_, ctx| ctx.release(&"甲")).await.unwrap();
    waiting.await.unwrap();
    let after = owner.lease().await.clone();

    // Assert
    assert!(before.is_empty(), "the gated lease waited");
    assert_eq!(after, [1]);
}

#[tokio::test]
async fn releasing_a_key_in_a_lease_runs_the_jobs_waiting_for_it() {
    // Arrange
    let (owner, _task) = owner();
    owner.run(|_, ctx| ctx.gate("甲")).await.unwrap();
    owner.post_for("甲", |state, _| state.push(1)).unwrap();
    owner.run(|_, _| ()).await.unwrap();

    // Act
    owner.lease().await.ctx().release(&"甲");
    let seen = owner.run(|state, _| state.clone()).await.unwrap();

    // Assert
    assert_eq!(seen, [1]);
}

#[test]
fn a_passive_owner_grants_leases_without_a_runtime_and_refuses_jobs() {
    // Arrange
    let owner = Owner::<Vec<u32>, &'static str>::passive(Vec::new(), "passive");

    // Act
    owner.blocking_lease().push(3);
    let refused = owner.post(|state, _| state.push(4));

    // Assert
    assert_eq!(*owner.blocking_lease(), [3]);
    assert_eq!(refused, Err(OwnerError::Stopped));
}

#[test]
fn try_lease_fails_while_the_state_is_leased() {
    // Arrange
    let owner = Owner::<Vec<u32>, ()>::passive(Vec::new(), "busy");
    let held = owner.blocking_lease();

    // Act
    let second = owner.try_lease();

    // Assert
    assert!(second.is_none());
    drop(held);
    assert!(owner.try_lease().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peaks_record_the_longest_hold_and_wait_of_a_period() {
    // Arrange: one lease holds the state for 30 ms while another waits.
    let owner = Owner::<Vec<u32>, ()>::passive(Vec::new(), "peaks");
    let first = owner.lease().await;
    let waiting = tokio::spawn({
        let owner = owner.clone();
        async move {
            drop(owner.lease().await);
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(first);
    waiting.await.unwrap();

    // Act
    let peaks = owner.stats().take_peaks();
    let next = owner.stats().take_peaks();

    // Assert: the period's peaks, then a fresh period.
    assert!(peaks.hold >= Duration::from_millis(25), "{peaks:?}");
    assert!(peaks.wait >= Duration::from_millis(25), "{peaks:?}");
    assert_eq!(next.hold, Duration::ZERO);
    assert_eq!(next.wait, Duration::ZERO);
}

#[tokio::test]
async fn after_each_runs_after_every_lease_and_job() {
    // Arrange: the hook counts into the state itself.
    fn count(state: &mut Vec<u32>) {
        state.push(0);
    }
    let owner = Owner::<Vec<u32>, ()>::passive_with(Vec::new(), "after-each", Some(count));

    // Act: one lease, then (once started) one job.
    drop(owner.lease().await);
    let _task = owner.start(None).unwrap();
    owner.run(|_, _| ()).await.unwrap();
    let seen = owner.run(|state, _| state.len()).await.unwrap();

    // Assert: after the lease and the first job; the reading job runs
    // before its own hook.
    assert_eq!(seen, 2);
}
