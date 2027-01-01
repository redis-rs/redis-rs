#![cfg(feature = "geospatial")]

use assert_approx_eq::assert_approx_eq;

use redis::geo::{
    Coord, GeoSearchBy, GeoSearchFrom, GeoSearchOptions, RadiusOptions, RadiusOrder,
    RadiusSearchResult, Unit,
};
use redis::{RedisResult, TypedCommands};
use redis_test::{TestContext, run_test_if_version_supported};

mod support;

use support::REDIS_CE_6_2;
#[cfg(feature = "aio")]
use support::{RuntimeType, block_on_all};

const PALERMO: (&str, &str, &str) = ("13.361389", "38.115556", "Palermo");
const CATANIA: (&str, &str, &str) = ("15.087269", "37.502669", "Catania");
const AGRIGENTO: (&str, &str, &str) = ("13.5833332", "37.316667", "Agrigento");

#[test]
fn test_geoadd_single_tuple() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", PALERMO), Ok(1));
}

#[test]
fn test_geoadd_multiple_tuples() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));
}

#[test]
fn test_geodist_existing_members() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));

    let dist = con
        .geo_dist("my_gis", PALERMO.2, CATANIA.2, Unit::Kilometers)
        .unwrap()
        .unwrap();
    assert_approx_eq!(dist, 166.2742, 0.001);
}

#[test]
fn test_geodist_support_option() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));

    // We should be able to extract the value as an Option<_>, so we can detect
    // if a member is missing

    let result = con.geo_dist("my_gis", PALERMO.2, "none", Unit::Meters);
    assert_eq!(result, Ok(None));

    let result = con.geo_dist("my_gis", PALERMO.2, CATANIA.2, Unit::Meters);
    assert_ne!(result, Ok(None));

    let dist = result.unwrap().unwrap();
    assert_approx_eq!(dist, 166_274.151_6, 0.01);
}

#[test]
fn test_geohash() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));
    let result: RedisResult<Vec<Option<String>>> = con.geo_hash("my_gis", PALERMO.2);
    assert_eq!(result, Ok(vec![Some(String::from("sqc8b49rny0"))]));

    let result: RedisResult<Vec<Option<String>>> = con.geo_hash("my_gis", &[PALERMO.2, CATANIA.2]);
    assert_eq!(
        result,
        Ok(vec![
            Some(String::from("sqc8b49rny0")),
            Some(String::from("sqdtr74hyu0")),
        ])
    );

    let result: RedisResult<Vec<Option<String>>> = con.geo_hash("my_gis", "NonExisting");
    assert_eq!(result, Ok(vec![None]));
}

#[test]
fn test_geopos() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));

    let result = con.geo_pos("my_gis", &[PALERMO.2]).unwrap();
    assert_eq!(result.len(), 1);

    assert_approx_eq!(result[0].as_ref().unwrap().longitude, 13.36138, 0.0001);
    assert_approx_eq!(result[0].as_ref().unwrap().latitude, 38.11555, 0.0001);

    // Using the Coord struct
    let result = con.geo_pos("my_gis", &[PALERMO.2, CATANIA.2]).unwrap();
    assert_eq!(result.len(), 2);

    assert_approx_eq!(result[0].as_ref().unwrap().longitude, 13.36138, 0.0001);
    assert_approx_eq!(result[0].as_ref().unwrap().latitude, 38.11555, 0.0001);

    assert_approx_eq!(result[1].as_ref().unwrap().longitude, 15.08726, 0.0001);
    assert_approx_eq!(result[1].as_ref().unwrap().latitude, 37.50266, 0.0001);
}

#[test]
fn test_use_coord_struct() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(
        con.geo_add(
            "my_gis",
            (Coord::lon_lat(13.361_389, 38.115_556), "Palermo")
        ),
        Ok(1)
    );

    let result = con.geo_pos("my_gis", "Palermo").unwrap();
    assert_eq!(result.len(), 1);

    assert_approx_eq!(result[0].as_ref().unwrap().longitude, 13.36138, 0.0001);
    assert_approx_eq!(result[0].as_ref().unwrap().latitude, 38.11555, 0.0001);
}

#[test]
fn test_georadius() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));

    let mut geo_radius = |opts: RadiusOptions| -> Vec<RadiusSearchResult> {
        con.geo_radius("my_gis", 15.0, 37.0, 200.0, Unit::Kilometers, opts)
            .unwrap()
    };

    // Simple request, without extra data
    let mut result = geo_radius(RadiusOptions::default());
    result.sort_by(|a, b| Ord::cmp(&a.name, &b.name));

    assert_eq!(result.len(), 2);

    assert_eq!(result[0].name.as_str(), "Catania");
    assert_eq!(result[0].coord, None);
    assert_eq!(result[0].dist, None);
    assert_eq!(result[0].hash, None);

    assert_eq!(result[1].name.as_str(), "Palermo");
    assert_eq!(result[1].coord, None);
    assert_eq!(result[1].dist, None);
    assert_eq!(result[1].hash, None);

    // Get data with multiple fields

    // With distance
    let result = geo_radius(RadiusOptions::default().with_dist().order(RadiusOrder::Asc));

    assert_eq!(result.len(), 2);

    assert_eq!(result[0].name.as_str(), "Catania");
    assert_eq!(result[0].coord, None);
    assert_approx_eq!(result[0].dist.unwrap(), 56.4413, 0.001);
    assert_eq!(result[0].hash, None);

    assert_eq!(result[1].name.as_str(), "Palermo");
    assert_eq!(result[1].coord, None);
    assert_approx_eq!(result[1].dist.unwrap(), 190.4424, 0.001);
    assert_eq!(result[1].hash, None);

    // With coordinates
    let result = geo_radius(
        RadiusOptions::default()
            .with_coord()
            .order(RadiusOrder::Desc)
            .limit(1),
    );

    assert_eq!(result.len(), 1);

    assert_eq!(result[0].name.as_str(), "Palermo");
    assert_approx_eq!(result[0].coord.as_ref().unwrap().longitude, 13.361_389);
    assert_approx_eq!(result[0].coord.as_ref().unwrap().latitude, 38.115_556);
    assert_eq!(result[0].dist, None);
    assert_eq!(result[0].hash, None);

    // With hashes
    let result = geo_radius(RadiusOptions::default().with_hash().order(RadiusOrder::Asc));

    assert_eq!(result.len(), 2);

    assert_eq!(result[0].name.as_str(), "Catania");
    assert_eq!(result[0].coord, None);
    assert_eq!(result[0].dist, None);
    assert_eq!(result[0].hash, Some(3479447370796909));

    assert_eq!(result[1].name.as_str(), "Palermo");
    assert_eq!(result[1].coord, None);
    assert_eq!(result[1].dist, None);
    assert_eq!(result[1].hash, Some(3479099956230698));
}

#[test]
fn test_georadius_by_member() {
    let ctx = TestContext::default();
    let mut con = ctx.connection();

    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA, AGRIGENTO]), Ok(3));

    // Simple request, without extra data
    let opts = RadiusOptions::default().order(RadiusOrder::Asc);
    let result = con
        .geo_radius_by_member("my_gis", AGRIGENTO.2, 100.0, Unit::Kilometers, opts)
        .unwrap();
    let names: Vec<_> = result.iter().map(|c| c.name.as_str()).collect();

    assert_eq!(names, vec!["Agrigento", "Palermo"]);

    // Simple request, with all available data
    let opts = RadiusOptions::default()
        .with_dist()
        .with_coord()
        .with_hash()
        .order(RadiusOrder::Asc);
    let result = con
        .geo_radius_by_member("my_gis", AGRIGENTO.2, 100.0, Unit::Kilometers, opts)
        .unwrap();

    assert_eq!(result[0].name.as_str(), "Agrigento");
    assert_approx_eq!(
        result[0].coord.as_ref().unwrap().longitude,
        13.58333,
        0.0001
    );
    assert_approx_eq!(result[0].coord.as_ref().unwrap().latitude, 37.31667, 0.0001);
    assert_approx_eq!(result[0].dist.unwrap(), 0.0, 0.001);
    assert_eq!(result[0].hash, Some(3479030013248308));

    assert_eq!(result[1].name.as_str(), "Palermo");
    assert_approx_eq!(
        result[1].coord.as_ref().unwrap().longitude,
        13.36139,
        0.0001
    );
    assert_approx_eq!(result[1].coord.as_ref().unwrap().latitude, 38.11556, 0.0001);
    assert_approx_eq!(result[1].dist.unwrap(), 90.9778, 0.001);
    assert_eq!(result[1].hash, Some(3479099956230698));
}

#[test]
fn test_geo_search_shapes() {
    let ctx = run_test_if_version_supported!(REDIS_CE_6_2);
    let mut con = ctx.connection();
    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));

    let mut search = |by| {
        con.geo_search(
            "my_gis",
            GeoSearchFrom::lon_lat(15.0, 37.0),
            by,
            GeoSearchOptions::default(),
        )
        .unwrap()
    };

    let circle = search(GeoSearchBy::radius(200.0, Unit::Kilometers));
    assert_eq!(circle.len(), 2);
    assert!(circle.iter().any(|result| result.name == PALERMO.2));

    // Palermo is about 124 km north of the center, outside the box's 100 km half-height.
    let rectangle = search(GeoSearchBy::rectangle(200.0, 200.0, Unit::Kilometers));
    assert_eq!(rectangle.len(), 1);
    assert_eq!(rectangle[0].name, CATANIA.2);
}

#[test]
fn test_geo_search_options() {
    let ctx = run_test_if_version_supported!(REDIS_CE_6_2);
    let mut con = ctx.connection();
    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]), Ok(2));

    let search = |con: &mut redis::Connection, options| {
        con.geo_search(
            "my_gis",
            GeoSearchFrom::lon_lat(15.0, 37.0),
            GeoSearchBy::radius(200.0, Unit::Kilometers),
            options,
        )
        .unwrap()
    };

    let results = search(
        &mut con,
        GeoSearchOptions::default()
            .order(RadiusOrder::Asc)
            .with_coord()
            .with_dist()
            .with_hash(),
    );
    assert_eq!(results.len(), 2);
    for (result, (member, distance, hash)) in results.iter().zip([
        (CATANIA, 56.4413, 3_479_447_370_796_909),
        (PALERMO, 190.4424, 3_479_099_956_230_698),
    ]) {
        assert_eq!(result.name, member.2);
        let coord = result.coord.as_ref().unwrap();
        assert_approx_eq!(coord.longitude, member.0.parse::<f64>().unwrap(), 0.0001);
        assert_approx_eq!(coord.latitude, member.1.parse::<f64>().unwrap(), 0.0001);
        assert_approx_eq!(result.dist.unwrap(), distance, 0.001);
        assert_eq!(result.hash, Some(hash));
    }

    let farthest = search(
        &mut con,
        GeoSearchOptions::default()
            .order(RadiusOrder::Desc)
            .limit(1),
    );
    assert_eq!(farthest.len(), 1);
    assert_eq!(farthest[0].name, PALERMO.2);

    let any = search(&mut con, GeoSearchOptions::default().limit_any(1));
    assert_eq!(any.len(), 1);
    assert!([CATANIA.2, PALERMO.2].contains(&any[0].name.as_str()));

    assert_eq!(con.geo_add("my_gis", AGRIGENTO), Ok(1));
    let closest = search(&mut con, GeoSearchOptions::default().limit(2));
    let names: Vec<_> = closest.iter().map(|result| result.name.as_str()).collect();
    assert_eq!(names, [CATANIA.2, AGRIGENTO.2]);
}

#[test]
fn test_geo_search_from_member() {
    let ctx = run_test_if_version_supported!(REDIS_CE_6_2);
    let mut con = ctx.connection();
    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA, AGRIGENTO]), Ok(3));

    let mut search = |member| {
        con.geo_search(
            "my_gis",
            GeoSearchFrom::member(member),
            GeoSearchBy::radius(100.0, Unit::Kilometers),
            GeoSearchOptions::default().order(RadiusOrder::Asc),
        )
    };

    let results = search(AGRIGENTO.2).unwrap();
    let names: Vec<_> = results.iter().map(|result| result.name.as_str()).collect();
    assert_eq!(names, [AGRIGENTO.2, PALERMO.2]);
    search("missing").unwrap_err();
}

#[cfg(feature = "aio")]
#[test_macros::async_test]
async fn test_geo_search_async() {
    use redis::AsyncTypedCommands;

    let ctx = run_test_if_version_supported!(REDIS_CE_6_2);
    let mut con = ctx.async_connection().await.unwrap();
    assert_eq!(con.geo_add("my_gis", &[PALERMO, CATANIA]).await, Ok(2));

    let results = con
        .geo_search(
            "my_gis",
            GeoSearchFrom::lon_lat(15.0, 37.0),
            GeoSearchBy::radius(100.0, Unit::Kilometers),
            GeoSearchOptions::default().with_dist(),
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].name, CATANIA.2);
    assert_approx_eq!(results[0].dist.unwrap(), 56.4413, 0.001);
}
