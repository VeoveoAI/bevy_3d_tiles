//! Georeferenced-tileset geometry.
//!
//! External tilesets (Google P3DT, national open data) arrive in EPSG:4978
//! (ECEF metres) — `region` bounding volumes in EPSG:4979 geodetic radians,
//! box/sphere volumes under ECEF tile transforms. Trees for those tilesets
//! are built **in the ECEF frame** ([`super::traversal::TreeFrame::Ecef`]):
//! volumes stay planetary-magnitude f64, and the per-frame placement into the
//! host's world frame happens in `drive_tiles3d` against the host-supplied
//! [`crate::EcefOrigin`] transform — composed in f64, cast to f32 only after
//! the magnitudes cancel (the altitude-anchored-origin jitter lesson).

use std::f64::consts::{FRAC_PI_2, PI, TAU};

use bevy::math::DVec3;

use super::geodesy::{WGS84_ECC_SQ, WGS84_EQUATORIAL_RADIUS_M, ecef_meridian_rad};
use super::schema::{self, VolumeKind};
use super::traversal::WorldVolume;

/// ENU basis unit vectors (east, north, up) in ECEF at geodetic
/// `(lat, lon)` **radians**.
fn enu_basis_rad(lat: f64, lon: f64) -> (DVec3, DVec3, DVec3) {
    let (sin_lat, cos_lat) = lat.sin_cos();
    let (sin_lon, cos_lon) = lon.sin_cos();
    let east = DVec3::new(-sin_lon, cos_lon, 0.0);
    let north = DVec3::new(-sin_lat * cos_lon, -sin_lat * sin_lon, cos_lat);
    let up = DVec3::new(cos_lat * cos_lon, cos_lat * sin_lon, sin_lat);
    (east, north, up)
}

/// Bound a 3D Tiles EPSG:4979 `region` in ECEF. Tile transforms do not apply.
/// Use an ENU box at the midpoint, capped by the globe sphere for the same
/// height interval if the box would have a larger culling sphere.
pub fn region_to_ecef_volume(region: &[f64; 6]) -> WorldVolume {
    let [west, south, east, north, min_h, max_h] = *region;
    // Preserve the full [-π, π] interval and unwrap west > east across π.
    let east = if east < west { east + TAU } else { east };
    // Pad for f64 projection and reconstruction at ECEF magnitude.
    let pad = 32.0 * f64::EPSILON * (WGS84_EQUATORIAL_RADIUS_M + min_h.abs().max(max_h.abs()));
    let globe_radius = globe_radius(min_h, max_h) + pad;
    let globe = WorldVolume::Sphere {
        center: DVec3::ZERO,
        radius: globe_radius,
    };
    if !region.iter().all(|value| value.is_finite()) || north < south || max_h < min_h {
        return globe;
    }

    let (e, n, u) = enu_basis_rad((south + north) * 0.5, (west + east) * 0.5);
    let mut lo = DVec3::ZERO;
    let mut hi = DVec3::ZERO;
    for (i, axis) in [e, n, u].into_iter().enumerate() {
        (lo[i], hi[i]) = projection_bounds(axis, west, south, east, north, min_h, max_h);
    }
    let half = (hi - lo) * 0.5 + DVec3::splat(pad);
    let mid = (hi + lo) * 0.5;
    if half.length() >= globe_radius {
        return globe;
    }
    WorldVolume::Obb {
        center: e * mid.x + n * mid.y + u * mid.z,
        half_axes: [e * half.x, n * half.y, u * half.z],
    }
}

/// Positive latitude where height cancels WGS84's meridional curvature
/// radius. Only possible for heights close to Earth's negative radius.
fn meridian_turn(height: f64) -> Option<f64> {
    let numerator = WGS84_EQUATORIAL_RADIUS_M * (1.0 - WGS84_ECC_SQ);
    if height > -numerator {
        return None;
    }
    let sin_sq = (1.0 - (numerator / -height).powf(2.0 / 3.0)) / WGS84_ECC_SQ;
    (0.0..=1.0).contains(&sin_sq).then(|| sin_sq.sqrt().asin())
}

fn globe_radius(min_h: f64, max_h: f64) -> f64 {
    // Distance to the origin is convex in height. For either height endpoint,
    // the squared radius can turn at the equator, poles, or where the offset
    // meridian stops moving (see projection_bounds).
    let mut radius: f64 = 0.0;
    for h in [min_h, max_h] {
        let (equator, _) = ecef_meridian_rad(0.0, h);
        let (_, pole) = ecef_meridian_rad(FRAC_PI_2, h);
        radius = radius.max(equator.abs()).max(pole.abs());
        if let Some(lat) = meridian_turn(h) {
            let (radial, z) = ecef_meridian_rad(lat, h);
            radius = radius.max(radial.hypot(z));
        }
    }
    radius
}

fn projection_bounds(
    axis: DVec3,
    west: f64,
    south: f64,
    east: f64,
    north: f64,
    min_h: f64,
    max_h: f64,
) -> (f64, f64) {
    // Projection is linear in height and in c = x cos(lon) + y sin(lon).
    // First bound c using the longitude endpoints and any included peaks.
    let c = |lon: f64| axis.x * lon.cos() + axis.y * lon.sin();
    let (mut low, mut high) = (c(west).min(c(east)), c(west).max(c(east)));
    let heading = axis.y.atan2(axis.x);
    let horiz = axis.x.hypot(axis.y);
    if (heading - west).rem_euclid(TAU) <= east - west {
        high = horiz;
    }
    if (heading + PI - west).rem_euclid(TAU) <= east - west {
        low = -horiz;
    }

    // For fixed h and c, the latitude derivative of the projection is
    // (meridional curvature radius + h) * (z cos(lat) - c sin(lat)).
    let mut lo = f64::INFINITY;
    let mut hi = f64::NEG_INFINITY;
    for h in [min_h, max_h] {
        let turn = meridian_turn(h);
        for c in [low, high] {
            let tangent = (axis.z.atan2(c) + FRAC_PI_2).rem_euclid(PI) - FRAC_PI_2;
            for lat in [
                Some(south),
                Some(north),
                Some(tangent),
                turn,
                turn.map(|t| -t),
            ]
            .into_iter()
            .flatten()
            .filter(|&lat| south <= lat && lat <= north)
            {
                let (radial, z) = ecef_meridian_rad(lat, h);
                let point = c * radial + axis.z * z;
                lo = lo.min(point);
                hi = hi.max(point);
            }
        }
    }
    (lo, hi)
}

/// Whether a parsed tileset is georeferenced (ECEF frame) rather than one of
/// our local-metres products: a `region` root volume is definitionally
/// EPSG:4979, and a box/sphere root whose (root-transformed) centre sits at
/// planetary magnitude can only be ECEF — local-metres sites are km-scale.
pub fn tileset_is_georeferenced(ts: &schema::Tileset) -> bool {
    const PLANETARY_M: f64 = 2_000_000.0;
    let root_transform = ts
        .root
        .transform
        .map(|t| bevy::math::DMat4::from_cols_array(&t))
        .unwrap_or(bevy::math::DMat4::IDENTITY);
    match ts.root.bounding_volume.kind() {
        Some(VolumeKind::Region(_)) => true,
        Some(VolumeKind::Sphere([cx, cy, cz, _])) => {
            root_transform
                .transform_point3(DVec3::new(cx, cy, cz))
                .length()
                > PLANETARY_M
        }
        Some(VolumeKind::Box(b)) => {
            root_transform
                .transform_point3(DVec3::new(b[0], b[1], b[2]))
                .length()
                > PLANETARY_M
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geodesy::geodetic_to_ecef;

    /// Eugene, OR-ish region (the autzen neighbourhood): ~0.01 rad across.
    const SMALL_REGION: [f64; 6] = [-2.1496, 0.7686, -2.1478, 0.7696, 0.0, 120.0];

    #[test]
    fn small_region_obb_contains_its_corners_and_centre() {
        let vol = region_to_ecef_volume(&SMALL_REGION);
        let WorldVolume::Obb { .. } = vol else {
            panic!("expected OBB")
        };
        let [west, south, east, north, min_h, max_h] = SMALL_REGION;
        for (lat, lon) in [
            (south, west),
            (south, east),
            (north, west),
            (north, east),
            ((south + north) / 2.0, (west + east) / 2.0),
        ] {
            for h in [min_h, max_h, (min_h + max_h) / 2.0] {
                let (x, y, z) = geodetic_to_ecef(lat.to_degrees(), lon.to_degrees(), h);
                let d = vol.distance_to(DVec3::new(x, y, z));
                assert!(d < 1.0, "({lat}, {lon}, {h}) outside by {d} m");
            }
        }
    }

    #[test]
    fn small_region_obb_is_tight() {
        // A km-scale patch: the enclosing sphere radius must be the same
        // order, not planetary.
        let vol = region_to_ecef_volume(&SMALL_REGION);
        let (_, r) = vol.bounding_sphere();
        assert!(r < 10_000.0, "radius {r} m not tight");
        // Distance from far away is sane: a point 1000 km above the centre.
        let (clat, clon) = (
            (SMALL_REGION[1] + SMALL_REGION[3]) / 2.0,
            (SMALL_REGION[0] + SMALL_REGION[2]) / 2.0,
        );
        let (x, y, z) = geodetic_to_ecef(clat.to_degrees(), clon.to_degrees(), 1_000_000.0);
        let d = vol.distance_to(DVec3::new(x, y, z));
        assert!((d - 1_000_000.0).abs() < 10_000.0, "d = {d}");
    }

    fn assert_region_contains_samples(region: [f64; 6], volume: WorldVolume) {
        let [west, south, east, north, min_h, max_h] = region;
        let lon_span = if east < west {
            east + TAU - west
        } else {
            east - west
        };
        for i in 0..=40 {
            let lat = south + (north - south) * (f64::from(i) / 40.0);
            for j in 0..=40 {
                let lon = west + lon_span * (f64::from(j) / 40.0);
                for h in [min_h, (min_h + max_h) * 0.5, max_h] {
                    let (x, y, z) = geodetic_to_ecef(lat.to_degrees(), lon.to_degrees(), h);
                    let d = volume.distance_to(DVec3::new(x, y, z));
                    assert!(d < 1e-7, "({lat}, {lon}, {h}) outside by {d} m");
                }
            }
        }
    }

    #[test]
    fn small_wrapped_region_matches_an_ordinary_region_after_rotation() {
        let ordinary = [-0.012, 0.8, 0.008, 0.83, -1460.0, 75_000.0];
        let wrapped = [PI - 0.012, 0.8, -PI + 0.008, 0.83, -1460.0, 75_000.0];
        let a = region_to_ecef_volume(&ordinary);
        let b = region_to_ecef_volume(&wrapped);
        assert!(matches!(a, WorldVolume::Obb { .. }));
        assert!(matches!(b, WorldVolume::Obb { .. }));
        assert_region_contains_samples(ordinary, a);
        assert_region_contains_samples(wrapped, b);

        let (center_a, radius_a) = a.bounding_sphere();
        let (center_b, radius_b) = b.bounding_sphere();
        assert!((center_a * DVec3::new(-1.0, -1.0, 1.0) - center_b).length() < 1e-7);
        assert!((radius_a - radius_b).abs() < 1e-7);
        assert!(radius_b < 120_000.0);
        assert!(b.distance_to(center_a) > 8_000_000.0);
    }

    #[test]
    fn polar_and_broad_regions_bound_interior_and_stay_regional() {
        for (degrees, height, maximum_radius) in [
            (
                [40.0_f64, 87.0, -40.0, 90.0],
                [-500.0, 800_000.0],
                750_000.0,
            ),
            (
                [-30.0, -18.0, 34.0, 36.0],
                [-1420.0, 500_000.0],
                5_500_000.0,
            ),
            ([80.0, -80.0, -50.0, -58.0], [-1000.0, -50.0], 5_400_000.0),
        ] {
            let [west, south, east, north] = degrees.map(f64::to_radians);
            let region = [west, south, east, north, height[0], height[1]];
            let volume = region_to_ecef_volume(&region);
            assert!(matches!(volume, WorldVolume::Obb { .. }));
            assert_region_contains_samples(region, volume);
            let (_, radius) = volume.bounding_sphere();
            assert!(radius < maximum_radius, "{region:?}: radius = {radius}");
        }
    }

    #[test]
    fn huge_region_degrades_to_globe_sphere() {
        let region = [-PI, -FRAC_PI_2, PI, FRAC_PI_2, -2000.0, 9000.0];
        let vol = region_to_ecef_volume(&region);
        let WorldVolume::Sphere { center, radius } = vol else {
            panic!("expected sphere")
        };
        assert_eq!(center, DVec3::ZERO);
        assert!((radius - (WGS84_EQUATORIAL_RADIUS_M + 9000.0)).abs() < 1e-7);
        assert_region_contains_samples(region, vol);
        // A camera on the surface is INSIDE → distance 0 → always refines.
        let (x, y, z) = geodetic_to_ecef(45.0, 10.0, 500.0);
        assert_eq!(vol.distance_to(DVec3::new(x, y, z)), 0.0);
    }

    #[test]
    fn global_deep_negative_heights_contain_folded_meridians() {
        let region = [-PI, -FRAC_PI_2, PI, FRAC_PI_2, -6_390_000.0, -6_370_000.0];
        let volume = region_to_ecef_volume(&region);
        assert_region_contains_samples(region, volume);
        assert!(volume.bounding_sphere().1 < 50_000.0);
    }

    #[test]
    fn georeference_detection() {
        let geo = r#"{
            "asset": { "version": "1.1" },
            "geometricError": 1e7,
            "root": {
                "boundingVolume": { "region": [-3.14, -1.57, 3.14, 1.57, 0, 9000] },
                "geometricError": 1e6
            }
        }"#;
        assert!(tileset_is_georeferenced(
            &schema::parse_tileset(geo.as_bytes()).unwrap()
        ));

        // ECEF box without a region (PDOK-style: root transform carries the
        // planetary translation).
        let ecef_box = r#"{
            "asset": { "version": "1.1" },
            "geometricError": 1000,
            "root": {
                "boundingVolume": { "box": [0,0,0, 500,0,0, 0,500,0, 0,0,50] },
                "transform": [1,0,0,0, 0,1,0,0, 0,0,1,0, 3890000.0, 333000.0, 5030000.0, 1],
                "geometricError": 500
            }
        }"#;
        assert!(tileset_is_georeferenced(
            &schema::parse_tileset(ecef_box.as_bytes()).unwrap()
        ));

        // Our local-metres tilers: small box at the origin.
        let local = r#"{
            "asset": { "version": "1.1" },
            "geometricError": 64,
            "root": {
                "boundingVolume": { "box": [0,0,0, 50,0,0, 0,50,0, 0,0,10] },
                "geometricError": 16
            }
        }"#;
        assert!(!tileset_is_georeferenced(
            &schema::parse_tileset(local.as_bytes()).unwrap()
        ));
    }
}
