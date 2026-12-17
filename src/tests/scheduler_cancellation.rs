use super::*;

const EARLIER: u64 = 1;
const LATER: u64 = 2;

fn tree(positions: [f64; 2]) -> TileTree {
    let node = |x, radius, depth| traversal::TileNode {
        parent: (depth > 0).then_some(0),
        children: Vec::new(),
        depth,
        geometric_error: 0.0,
        refine: schema::Refine::Replace,
        content_uri: (depth > 0).then(|| "content/root.glb".to_owned()),
        volume: traversal::WorldVolume::Sphere {
            center: DVec3::new(x, 0.0, 0.0),
            radius,
        },
        world_from_content: DMat4::IDENTITY,
        world_from_tile: DMat4::IDENTITY,
    };
    let mut tree = TileTree::default();
    tree.nodes.push(node(0.0, 100.0, 0));
    tree.nodes.extend(positions.map(|x| node(x, 3.0, 1)));
    tree.nodes[0].children = vec![1, 2];
    tree
}

fn set_frustum(app: &mut App, camera: Entity, sign: f32) {
    let mut frustum = Frustum::default();
    if sign != 0.0 {
        frustum.half_spaces[0] = bevy::shape::HalfSpace::new(Vec4::new(sign, 0.0, 0.0, 0.0));
    }
    *app.world_mut().get_mut::<Frustum>(camera).unwrap() = frustum;
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    slots: Vec<(u64, usize, u64)>,
    reported_in_flight: u32,
    waiting: u32,
}

fn snapshot(app: &App) -> Snapshot {
    let sets = app.world().resource::<Tiles3dSets>();
    let slots = sets
        .sets
        .iter()
        .flat_map(|set| {
            set.slots
                .iter()
                .enumerate()
                .filter_map(move |(tile, slot)| {
                    if let TileSlot::InFlight { generation } = *slot {
                        Some((set.id, tile, generation))
                    } else {
                        None
                    }
                })
        })
        .collect();
    let stats = sets.load_stats();
    Snapshot {
        slots,
        reported_in_flight: stats.in_flight,
        waiting: stats.waiting.iter().sum(),
    }
}

fn observe(start_at: u64, cancel: bool, new_cap: usize) -> (Snapshot, Snapshot) {
    let stale = start_at;
    let keeper = start_at + 1;
    let next = start_at + 2;
    let stale_abort = fetch::register_abort(stale);
    let keeper_abort = fetch::register_abort(keeper);
    let mut app = despawn_test_app(Tiles3dConfig {
        max_concurrent_loads: 2,
        ..test_config()
    });
    // The earlier tileset only has newly visible work. The later tileset owns
    // both initial slots, so recycling capacity must not depend on set order.
    let (_, camera, _) = install_set(
        &mut app,
        tree([20.0, 40.0]),
        SetFrame::Anchored,
        Vec3::new(0.0, 0.0, 100.0),
    );
    let (_, extra_camera, _) = install_set(
        &mut app,
        tree([-20.0, 0.0]),
        SetFrame::Anchored,
        Vec3::new(0.0, 0.0, 100.0),
    );
    app.world_mut().despawn(extra_camera);
    // Real issue may start the local worker, but this source is entirely in
    // memory and the Receive system precedes Drive in each frame.
    let archive = Arc::new(
        block_on(Archive3tz::open(ByteSource::Mem(Arc::new(
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/assets/fixtures/tiles3d-demo.3tz"
            ))
            .to_vec(),
        ))))
        .unwrap(),
    );
    {
        let mut sets = app.world_mut().resource_mut::<Tiles3dSets>();
        sets.next_generation = next;
        for set in &mut sets.sets {
            set.source = TilesetSource::Archive(archive.clone());
            set.slots.fill(TileSlot::NotLoaded);
            for cache in &mut set.caches {
                cache.clear();
            }
        }
        sets.sets[1].id = LATER;
        sets.sets[1].slots[1] = TileSlot::InFlight { generation: stale };
        sets.sets[1].slots[2] = TileSlot::InFlight { generation: keeper };
    }
    set_frustum(&mut app, camera, -1.0);
    app.update();
    let before = snapshot(&app);
    assert_eq!(before.slots, [(LATER, 1, stale), (LATER, 2, keeper)]);
    assert_eq!(before.reported_in_flight, 2);
    assert_eq!(before.waiting, 0);

    app.world_mut()
        .resource_mut::<Tiles3dConfig>()
        .max_concurrent_loads = new_cap;
    set_frustum(&mut app, camera, if cancel { 1.0 } else { 0.0 });
    app.update();
    let first = snapshot(&app);

    // Keep the new slot in flight across the observation window regardless
    // of the local worker's speed. Inject just the stale delivery into the
    // normal Receive system on the next frame.
    app.world_mut().insert_resource(Tiles3dChannel::default());
    if cancel {
        app.world()
            .resource::<Tiles3dChannel>()
            .tx
            .send(Tiles3dMsg::TileContent {
                set_id: LATER,
                generation: stale,
                result: Ok(TileOutput::Content(Box::new(decoded(Vec::new())))),
            })
            .unwrap();
    }
    app.update();
    let followup = snapshot(&app);
    fetch::unregister_abort(stale);
    fetch::unregister_abort(keeper);
    assert_eq!(stale_abort.is_triggered(), cancel);
    assert!(!keeper_abort.is_triggered());
    assert_eq!(
        app.world().resource::<Tiles3dDecodeStats>().tiles,
        0,
        "a cancelled generation must not be delivered"
    );
    let sets = app.world().resource::<Tiles3dSets>();
    if cancel {
        assert!(matches!(sets.sets[1].slots[1], TileSlot::NotLoaded));
    }
    assert!(first.slots.len() <= new_cap && followup.slots.len() <= new_cap);
    (first, followup)
}

#[test]
fn cancellation_recycles_global_capacity_before_issuing_in_the_same_update() {
    let start = 79_400_000;
    let (first, next) = observe(start, true, 2);
    let expected = [(EARLIER, 1, start + 2), (LATER, 2, start + 1)];
    assert_eq!(
        first.slots, expected,
        "the earlier set needs the slot this update"
    );
    assert_eq!(first.reported_in_flight as usize, first.slots.len());
    assert_eq!(first.waiting, 1, "one further tile must wait at cap");
    assert_eq!(
        next, first,
        "stale delivery must neither replace nor free a slot"
    );
}

#[test]
fn full_pool_without_cancellation_does_not_issue_additional_work() {
    let start = 79_400_100;
    let (first, next) = observe(start, false, 2);
    for frame in [first, next] {
        assert_eq!(frame.slots, [(LATER, 1, start), (LATER, 2, start + 1)]);
        assert_eq!(frame.reported_in_flight, 2);
        assert_eq!(frame.waiting, 2);
    }
}

#[test]
fn cancellation_leaves_a_lowered_global_cap_full() {
    let start = 79_400_200;
    let (first, next) = observe(start, true, 1);
    for frame in [first, next] {
        assert_eq!(frame.slots, [(LATER, 2, start + 1)]);
        assert_eq!(frame.reported_in_flight, 1);
        assert_eq!(frame.waiting, 2);
    }
}
