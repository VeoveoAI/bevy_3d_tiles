# VeoveoAI Fork

This fork carries Veoveo changes on `main` over upstream `bevy_3d_tiles`
(`upstream` = `https://github.com/Arvikasoft/bevy_3d_tiles`, branch `main`, release
tags `vX.Y.Z`). Veoveo components depend on it by Git revision; nothing here is
published to crates.io, and nothing goes upstream unless the owner decides to
contribute a patch.

- Current upstream base: `a6a9407` (`main`, release `0.6.0` for Bevy 0.20).
- Update this file whenever a fork change is added, changed or retired.

## Updating To Latest Upstream

1. Fetch `upstream` and replay the changes under "Carried" onto the upstream revision
   being adopted, in a new branch.
2. For each change, first check whether upstream now provides the same behavior. If it
   does, drop ours and record that here.
3. Run the checks the fork's CI runs: `cargo fmt --check`,
   `cargo clippy --all-features --all-targets -- -D warnings`, `cargo test --lib`,
   `cargo check --target wasm32-unknown-unknown --features points,splats` and
   `cargo check --manifest-path viewer/Cargo.toml --target wasm32-unknown-unknown`.
4. Update the upstream base above, then re-pin the consumers.

## Carried

### A keyless live session under a forwarder's mount

Upstream's live session (Google Photorealistic 3D Tiles) appends the API key to every
request, so the key is in the browser, and resolves the tileset's absolute-path URIs
(`/v1/3dtiles/…`) against the root URL's host. Veoveo's Earth server forwards the
browser's requests to Google and adds the key itself, under a path of its own origin.

- `P3dtParams::api_key` is an `Option<String>`: `None` sends no `key` parameter.
- `P3dtParams::base_url` names where absolute-path URIs resolve; `None` keeps
  upstream's root-host behavior.
- `LiveSession::new` takes both.
- Check: `fetch::tests::keyless_session_resolves_under_the_forwarder_mount`, and the
  existing live-session tests with the key held by the client.

### A Draco decoder base the page sets

Upstream's Draco shim loads Google's glTF Draco decoder from `www.gstatic.com`. A page
that serves the decoder from its own origin sets `window.__tt_draco_base` before
`shims.js` runs (`wasm/shims.js`, `wasm/README.md`). Without it the shim loads from
gstatic as upstream does.

- Check: Earth's viewer decodes Google's Draco tiles with the decoder from its own
  origin.

### No Google logo in the page

Upstream adds a `#tt-google-logo` element to the page on wasm, loading Google's wordmark
from `www.gstatic.com`, while Photorealistic 3D Tiles are on screen. Veoveo's host
presents attribution its own way, so the fork draws nothing: `update_google_logo` and
its DOM code are removed. `TilesetCredits` still carries the copyright lines and
`google_visible` for the host.

- Check: Earth's page has no `#tt-google-logo` element while tiles render.

### Renewing an expired live session

Upstream adopts the session from the root tileset once, keeps the session a URI embeds,
and marks a live tile `Failed` on any error. Google ends a session after some hours and
answers every request under it with `400 INVALID_ARGUMENT`; a page left open then loses
every tile it has not loaded yet, leaving holes. Measured on Earth, 2026-11-28: a session
issued at 00:48 UTC answered 400 at 11:23 UTC, and the same file answered 200 under a
new session.

- A sessioned request that gets a 400 renews the session once, with one root request
  (billed, charged to the daily budget) shared by every request that failed under the
  same session, and retries under the new one (`LiveSession::read`, `renew`).
- The current session replaces a session the URI embeds, so the root's child URIs
  follow a renewal.
- A failed renewal returns the request's own error, and a request cancelled while it
  waits reports the cancellation; a 404, or a request with no session, never renews.
- Check: `fetch::tests::an_expired_session_renews_and_the_request_retries`,
  `concurrent_failures_share_one_renewal`, `renewal_is_bounded` and
  `a_request_cancelled_while_waiting_reports_the_cancellation`, against a local
  stand-in for Google that ends a session on demand.

### Streaming progress for the host

Upstream keeps the selection's rendered tiles and the scheduler's queue inside the drive
system. `Tiles3dSets::load_stats` returns a `Tiles3dLoadStats` as of the last Drive that
ran a selection: tiles rendered by tree depth, loads in flight, wanted loads not yet
started by priority, and whether the view has a hole. Earth reports it to the console to
measure time to detail.

- Check: `tests::load_stats_report_rendered_depths_and_waiting_loads`.

### Reusing cancelled load slots in the same update

The scheduler counts the in-flight loads that remain after every tileset's
cancellation pass. The global pool makes the freed slots available to the
whole current selection in that update, including earlier tilesets. The host's
in-flight count reflects the retained and newly issued loads. Late deliveries
from cancelled generations are discarded.

- Check: `tests::scheduler_cancellation` drives the Bevy scheduler through a
  cut change with a full pool, and checks the same-update handoff, stale
  delivery, and controls for a full or lowered cap.

### Gaps on screen load first

Upstream keeps finer tiles on screen while their pending siblings stream (kicking rule
1), leaving the siblings' footprint empty, and queues those siblings at the priority of
any tile in the cut: below the refinement frontier (`Descend`), and behind tiles nearer
the centre of the screen. After a pan the new area beside detailed tiles stayed empty
while detail elsewhere streamed.

- A load whose tile fills such a gap is `Urgent`, nearest first with no screen-edge
  malus. Under a contentless (grafted) parent the pending tiles themselves fill it;
  where a coarser tile can fill a footprint that nothing paints, that tile alone is
  raised (`traversal::visit`).
- `Selection::gaps` and `Tiles3dLoadStats::gaps` count those loads; `covered` still
  reports only holes no ancestor resolves.
- Check: `traversal::tests::gaps_on_screen_load_before_detail`,
  `coarse_painted_area_has_no_gap`, and the gap assertions in
  `partial_refinement_keeps_onscreen_children_no_coarse_collapse` and
  `contentless_parent_with_rendered_siblings_brakes_the_cascade`.

### Telling a failed tileset from one still opening

Upstream's `Tiles3dSets::has_anchor` is true while an anchor's tileset opens, once it is
open, and after its root failed for good, so a host cannot tell a failed tileset from one
still opening. `Tiles3dSets::has_failed(anchor)` is true only after the root could not be
fetched or was not a usable tileset, until a detach forgives it. Earth's viewer reports
its globe `failed` with it.

- Check: `tests::an_anchor_whose_root_fails_to_open_has_failed`, through the real
  `receive_tiles3d` with a root that answers 503.

### An eviction window in time, not frames

Upstream keeps a tile that leaves the cut for `grace_frames` (600) frames, then evicts it,
dropping its decoded assets. A frame count is a shorter window on a faster display: 10 s at
60 Hz, 5 s at 120 Hz. Measured on Earth at 120 Hz, 2026-12-08: after a pan away of 15 s and
back, the page requested 68 tiles it had loaded before. The browser cache answered all 68,
since Google sends `Cache-Control: private, max-age=14400`, but each one was decoded and
uploaded again, and the view rebuilt coarse-to-fine.

- `Tiles3dConfig::grace` is a `Duration` on the app's virtual clock (`Time` in `Update`,
  default 10 s). The virtual clock advances at most its `max_delta` per frame, so a page
  that stops drawing, such as a hidden tab, does not age its tiles. `max_resident_tiles`
  still bounds a set, evicting the least recently wanted tiles first.
- `Tiles3dLoadStats::resident` counts the tiles resident after the frame's eviction, for a
  host to see what its window keeps.
- Check: `tests::grace_is_time_not_frames` and `a_pause_does_not_age_resident_tiles`,
  through the real `drive_tiles3d` on a clock that advances 16 ms per update.

### Versioned geometric error and geographic region bounds

- A 3D Tiles 1.1 tile's error is scaled by the largest stretch of its composed tile
  transforms, including the transform chain above an external tileset. The version of
  the document declaring the tile governs its error. 1.0 errors are already in metres.
  Selection runs in the tree frame, with the camera mapped through any runtime anchor
  or ECEF origin separately.
- Geographic regions use WGS84 projection extrema to bound their full longitude,
  latitude and height intervals, including antimeridian crossings. The bound stays
  local when an oriented box fits, with a globe sphere for regions the box would bound
  less tightly.
- Check: `traversal::tests::tile_version_and_transform_change_the_render_cut_and_loads`,
  `grafted_error_uses_the_external_version_and_composed_transforms` and the region
  containment tests in `geo::tests`.
