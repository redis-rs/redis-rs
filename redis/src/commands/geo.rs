//! Defines types to use with the geospatial commands.

use crate::errors::{ParsingError, invalid_type_error};
use crate::types::{
    FromRedisValue, RedisWrite, ToRedisArgs, ToSingleRedisArg, Value, get_owned_inner_value,
};

/// Units used by [`geo_dist`][1], [`geo_radius`][2], and [`geo_search`][3].
///
/// [1]: ../trait.Commands.html#method.geo_dist
/// [2]: ../trait.Commands.html#method.geo_radius
/// [3]: ../trait.Commands.html#method.geo_search
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Unit {
    /// Represents meters.
    Meters,
    /// Represents kilometers.
    Kilometers,
    /// Represents miles.
    Miles,
    /// Represents feet.
    Feet,
}

impl ToRedisArgs for Unit {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        let unit = match *self {
            Self::Meters => "m",
            Self::Kilometers => "km",
            Self::Miles => "mi",
            Self::Feet => "ft",
        };
        out.write_arg(unit.as_bytes());
    }
}

impl ToSingleRedisArg for Unit {}

/// A coordinate (longitude, latitude).
///
/// Can be used with [`geo_pos`][1] to parse response from Redis.
///
/// [1]: ../trait.Commands.html#method.geo_pos
///
/// `T` is the type of the every value.
///
/// * You may want to use either `f64` or `f32` if you want to perform mathematical operations.
/// * To keep the raw value from Redis, use `String`.
#[allow(clippy::derive_partial_eq_without_eq)] // allow f32/f64 here, which don't implement Eq
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct Coord<T> {
    /// Longitude
    pub longitude: T,
    /// Latitude
    pub latitude: T,
}

impl<T> Coord<T> {
    /// Create a new Coord with the (longitude, latitude)
    pub fn lon_lat(longitude: T, latitude: T) -> Self {
        Self {
            longitude,
            latitude,
        }
    }
}

impl<T: FromRedisValue> FromRedisValue for Coord<T> {
    fn from_redis_value_ref(v: &Value) -> Result<Self, ParsingError> {
        let values: Vec<T> = FromRedisValue::from_redis_value_ref(v)?;
        let mut values = values.into_iter();
        let (longitude, latitude) = match (values.next(), values.next(), values.next()) {
            (Some(longitude), Some(latitude), None) => (longitude, latitude),
            _ => invalid_type_error!(v, "Expect a pair of numbers"),
        };
        Ok(Self {
            longitude,
            latitude,
        })
    }

    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        Self::from_redis_value_ref(&v)
    }
}

impl<T: ToRedisArgs> ToRedisArgs for Coord<T> {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        ToRedisArgs::write_redis_args(&self.longitude, out);
        ToRedisArgs::write_redis_args(&self.latitude, out);
    }

    fn num_of_args(&self) -> usize {
        self.longitude.num_of_args() + self.latitude.num_of_args()
    }
}

/// Sort order for [GEORADIUS][1], [GEORADIUSBYMEMBER][2], and [`geo_search`][3] results.
///
/// [1]: https://redis.io/commands/georadius
/// [2]: https://redis.io/commands/georadiusbymember
/// [3]: ../trait.Commands.html#method.geo_search
#[derive(Clone, Default, Debug)]
#[non_exhaustive]
pub enum RadiusOrder {
    /// Don't sort the results
    #[default]
    Unsorted,

    /// Sort returned items from the nearest to the farthest, relative to the center.
    Asc,

    /// Sort returned items from the farthest to the nearest, relative to the center.
    Desc,
}

/// Options for the [GEORADIUS][1] and [GEORADIUSBYMEMBER][2] commands
///
/// [1]: https://redis.io/commands/georadius
/// [2]: https://redis.io/commands/georadiusbymember
///
/// # Example
///
/// ```rust,no_run
/// use redis::{Commands, RedisResult};
/// use redis::geo::{RadiusSearchResult, RadiusOptions, RadiusOrder, Unit};
/// fn nearest_in_radius(
///     con: &mut redis::Connection,
///     key: &str,
///     longitude: f64,
///     latitude: f64,
///     meters: f64,
///     limit: usize,
/// ) -> RedisResult<Vec<RadiusSearchResult>> {
///     let opts = RadiusOptions::default()
///         .order(RadiusOrder::Asc)
///         .limit(limit);
///     con.geo_radius(key, longitude, latitude, meters, Unit::Meters, opts)
/// }
/// ```
#[derive(Default, Debug)]
pub struct RadiusOptions {
    with_coord: bool,
    with_dist: bool,
    with_hash: bool,
    count: Option<usize>,
    order: RadiusOrder,
    store: Option<Vec<Vec<u8>>>,
    store_dist: Option<Vec<Vec<u8>>>,
}

impl RadiusOptions {
    /// Limit the results to the first N matching items.
    pub fn limit(mut self, n: usize) -> Self {
        self.count = Some(n);
        self
    }

    /// Return the distance of the returned items from the specified center.
    /// The distance is returned in the same unit as the unit specified as the
    /// radius argument of the command.
    pub fn with_dist(mut self) -> Self {
        self.with_dist = true;
        self
    }

    /// Return the `longitude, latitude` coordinates of the matching items.
    pub fn with_coord(mut self) -> Self {
        self.with_coord = true;
        self
    }

    /// Return the server's raw geohash score of each matching item.
    pub fn with_hash(mut self) -> Self {
        self.with_hash = true;
        self
    }

    /// Sort the returned items
    pub fn order(mut self, o: RadiusOrder) -> Self {
        self.order = o;
        self
    }

    /// Store the results in a sorted set at `key`, instead of returning them.
    ///
    /// This feature can't be used with any `with_*` method.
    pub fn store<K: ToRedisArgs>(mut self, key: K) -> Self {
        self.store = Some(ToRedisArgs::to_redis_args(&key));
        self
    }

    /// Store the results in a sorted set at `key`, with the distance from the
    /// center as its score. This feature can't be used with any `with_*` method.
    pub fn store_dist<K: ToRedisArgs>(mut self, key: K) -> Self {
        self.store_dist = Some(ToRedisArgs::to_redis_args(&key));
        self
    }
}

impl ToRedisArgs for RadiusOptions {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        if self.with_coord {
            out.write_arg(b"WITHCOORD");
        }

        if self.with_dist {
            out.write_arg(b"WITHDIST");
        }

        if self.with_hash {
            out.write_arg(b"WITHHASH");
        }

        if let Some(n) = self.count {
            out.write_arg(b"COUNT");
            out.write_arg_fmt(n);
        }

        match self.order {
            RadiusOrder::Asc => out.write_arg(b"ASC"),
            RadiusOrder::Desc => out.write_arg(b"DESC"),
            RadiusOrder::Unsorted => (),
        }

        if let Some(ref store) = self.store {
            out.write_arg(b"STORE");
            for i in store {
                out.write_arg(i);
            }
        }

        if let Some(ref store_dist) = self.store_dist {
            out.write_arg(b"STOREDIST");
            for i in store_dist {
                out.write_arg(i);
            }
        }
    }

    fn num_of_args(&self) -> usize {
        let mut n: usize = 0;
        if self.with_coord {
            n += 1;
        }
        if self.with_dist {
            n += 1;
        }
        if self.with_hash {
            n += 1;
        }
        if self.count.is_some() {
            n += 2;
        }
        match self.order {
            RadiusOrder::Asc | RadiusOrder::Desc => n += 1,
            RadiusOrder::Unsorted => {}
        }
        n += self.store.as_ref().map_or(0, |v| 1 + v.len());
        n += self.store_dist.as_ref().map_or(0, |v| 1 + v.len());
        n
    }
}

/// The center of a [`geo_search`](../trait.Commands.html#method.geo_search).
#[derive(Clone, Debug)]
pub struct GeoSearchFrom(GeoSearchCenter);

#[derive(Clone, Debug)]
enum GeoSearchCenter {
    Member(Vec<Vec<u8>>),
    Coordinates(Coord<f64>),
}

impl GeoSearchFrom {
    /// Center the search on an existing member of the geospatial index.
    pub fn member(member: impl ToSingleRedisArg) -> Self {
        Self(GeoSearchCenter::Member(member.to_redis_args()))
    }

    /// Center the search on the specified longitude and latitude.
    pub fn lon_lat(longitude: f64, latitude: f64) -> Self {
        Self(GeoSearchCenter::Coordinates(Coord::lon_lat(
            longitude, latitude,
        )))
    }
}

impl ToRedisArgs for GeoSearchFrom {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        match &self.0 {
            GeoSearchCenter::Member(member) => {
                out.write_arg(b"FROMMEMBER");
                for arg in member {
                    out.write_arg(arg);
                }
            }
            GeoSearchCenter::Coordinates(coord) => {
                out.write_arg(b"FROMLONLAT");
                coord.write_redis_args(out);
            }
        }
    }

    fn num_of_args(&self) -> usize {
        match &self.0 {
            GeoSearchCenter::Member(member) => 1 + member.len(),
            GeoSearchCenter::Coordinates(_) => 3,
        }
    }
}

/// The area of a [`geo_search`](../trait.Commands.html#method.geo_search).
#[derive(Clone, Debug)]
pub struct GeoSearchBy(GeoSearchShape);

#[derive(Clone, Debug)]
enum GeoSearchShape {
    Radius(f64, Unit),
    Rectangle(f64, f64, Unit),
}

impl GeoSearchBy {
    /// Search within the specified radius of the center.
    pub fn radius(radius: f64, unit: Unit) -> Self {
        Self(GeoSearchShape::Radius(radius, unit))
    }

    /// Search within a rectangle of the specified width and height around the center.
    pub fn rectangle(width: f64, height: f64, unit: Unit) -> Self {
        Self(GeoSearchShape::Rectangle(width, height, unit))
    }
}

impl ToRedisArgs for GeoSearchBy {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        match &self.0 {
            GeoSearchShape::Radius(radius, unit) => {
                out.write_arg(b"BYRADIUS");
                radius.write_redis_args(out);
                unit.write_redis_args(out);
            }
            GeoSearchShape::Rectangle(width, height, unit) => {
                out.write_arg(b"BYBOX");
                width.write_redis_args(out);
                height.write_redis_args(out);
                unit.write_redis_args(out);
            }
        }
    }

    fn num_of_args(&self) -> usize {
        match &self.0 {
            GeoSearchShape::Radius(..) => 3,
            GeoSearchShape::Rectangle(..) => 4,
        }
    }
}

/// Options for [`geo_search`](../trait.Commands.html#method.geo_search).
#[derive(Clone, Default, Debug)]
pub struct GeoSearchOptions {
    count: Option<(usize, bool)>,
    order: RadiusOrder,
    with_coord: bool,
    with_dist: bool,
    with_hash: bool,
}

impl GeoSearchOptions {
    /// Limit the results to the first `n` matching items in the requested order.
    /// With no explicit ascending or descending order, Redis returns the `n` closest
    /// matches, nearest first.
    /// The server rejects a limit of 0.
    /// This replaces any previous limit, including one set by [`Self::limit_any`].
    pub fn limit(mut self, n: usize) -> Self {
        self.count = Some((n, false));
        self
    }

    /// Stop searching once `n` matching items have been found.
    /// The returned items may omit closer matches, even when sorted.
    /// With no explicit ascending or descending order, the results are unsorted.
    /// The server rejects a limit of 0.
    /// This replaces any previous limit.
    pub fn limit_any(mut self, n: usize) -> Self {
        self.count = Some((n, true));
        self
    }

    /// Sort the returned items by distance from the center.
    pub fn order(mut self, order: RadiusOrder) -> Self {
        self.order = order;
        self
    }

    /// Return the longitude and latitude of each matching item.
    pub fn with_coord(mut self) -> Self {
        self.with_coord = true;
        self
    }

    /// Return each matching item's distance from the center in the search unit.
    pub fn with_dist(mut self) -> Self {
        self.with_dist = true;
        self
    }

    /// Return the server's raw geohash score of each matching item.
    pub fn with_hash(mut self) -> Self {
        self.with_hash = true;
        self
    }
}

impl ToRedisArgs for GeoSearchOptions {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        match self.order {
            RadiusOrder::Asc => out.write_arg(b"ASC"),
            RadiusOrder::Desc => out.write_arg(b"DESC"),
            RadiusOrder::Unsorted => (),
        }

        if let Some((n, any)) = self.count {
            out.write_arg(b"COUNT");
            out.write_arg_fmt(n);
            if any {
                out.write_arg(b"ANY");
            }
        }

        if self.with_coord {
            out.write_arg(b"WITHCOORD");
        }
        if self.with_dist {
            out.write_arg(b"WITHDIST");
        }
        if self.with_hash {
            out.write_arg(b"WITHHASH");
        }
    }

    fn num_of_args(&self) -> usize {
        self.count.map_or(0, |(_, any)| 2 + usize::from(any))
            + usize::from(!matches!(self.order, RadiusOrder::Unsorted))
            + usize::from(self.with_coord)
            + usize::from(self.with_dist)
            + usize::from(self.with_hash)
    }
}

/// An item returned by [`geo_radius`][1], [`geo_radius_by_member`][2], or [`geo_search`][3].
///
/// [1]: ../trait.Commands.html#method.geo_radius
/// [2]: ../trait.Commands.html#method.geo_radius_by_member
/// [3]: ../trait.Commands.html#method.geo_search
#[non_exhaustive]
#[derive(Debug)]
pub struct RadiusSearchResult {
    /// The name that was found.
    pub name: String,
    /// The coordinate if available.
    pub coord: Option<Coord<f64>>,
    /// The distance if available.
    pub dist: Option<f64>,
    /// The geohash if available.
    pub hash: Option<i64>,
}

impl FromRedisValue for RadiusSearchResult {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let v = get_owned_inner_value(v);
        match v {
            Value::BulkString(b) => {
                let s = String::from_utf8(b)?;
                Ok(Self {
                    name: s,
                    coord: None,
                    dist: None,
                    hash: None,
                })
            }
            Value::Array(items) => Self::parse_multi_values(items),
            _ => invalid_type_error!(v, "Response type not RadiusSearchResult compatible."),
        }
    }
}

impl RadiusSearchResult {
    fn parse_multi_values(items: Vec<Value>) -> Result<Self, ParsingError> {
        let mut iter = items.into_iter().map(get_owned_inner_value);

        // First item is always the member name
        let name: String = match iter.next().map(FromRedisValue::from_redis_value) {
            Some(Ok(n)) => n,
            _ => return Err(arcstr::literal!("Missing member name").into()),
        };

        // The remaining fields are optional. As their order is fixed and their types are different,
        // we can parse piece by piece to avoid combinatorial explosion of having to cover all
        // cases.

        // The fields we need to fill
        let mut coord = None;
        let mut hash = None;
        let mut dist = None;

        // The next value to parse to one of the fields.
        let mut opt_value = iter.next();

        // If present, the distance is first
        if let Some(dist_value) = &opt_value
            && matches!(dist_value, Value::BulkString(_))
        {
            dist = Some(f64::from_redis_value_ref(dist_value)?);
            opt_value = iter.next();
        }

        // If present, the hash is second
        if let Some(Value::Int(hash_ref)) = &opt_value {
            hash = Some(*hash_ref);
            opt_value = iter.next();
        }

        // If present, the coordinates are third
        if let Some(coords_value) = &opt_value
            && matches!(coords_value, Value::Array(_))
        {
            coord = Some(Coord::from_redis_value_ref(coords_value)?);
            opt_value = iter.next();
        }

        // We should have parsed all that's there. So we flag an error, if there is more.
        if opt_value.is_some() {
            invalid_type_error!("Response type not RadiusSearchResult compatible.");
        }

        Ok(Self {
            name,
            coord,
            dist,
            hash,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Coord, GeoSearchBy, GeoSearchFrom, GeoSearchOptions, RadiusOptions, RadiusOrder, Unit,
    };
    use crate::types::ToRedisArgs;
    use std::str;

    macro_rules! assert_args {
        ($value:expr $(, $args:expr)*) => {
            let value = $value;
            let args = value.to_redis_args();
            assert_eq!(value.num_of_args(), args.len());
            let strings: Vec<_> = args.iter()
                                      .map(|a| str::from_utf8(a.as_ref()).unwrap())
                                      .collect();
            let expected: &[&str] = &[$($args),*];
            assert_eq!(strings, expected);
        }
    }

    #[test]
    fn test_coord_to_args() {
        let member = ("Palermo", Coord::lon_lat("13.361389", "38.115556"));
        assert_args!(&member, "Palermo", "13.361389", "38.115556");
    }

    #[test]
    fn test_radius_options() {
        // Without options, should not generate any argument
        let empty = RadiusOptions::default();
        assert_eq!(ToRedisArgs::to_redis_args(&empty).len(), 0);

        // Some combinations with WITH* options
        let opts = RadiusOptions::default;

        assert_args!(
            opts().with_coord().with_dist().with_hash(),
            "WITHCOORD",
            "WITHDIST",
            "WITHHASH"
        );

        assert_args!(opts().limit(50), "COUNT", "50");

        assert_args!(opts().limit(50).store("x"), "COUNT", "50", "STORE", "x");

        assert_args!(
            opts().limit(100).store_dist("y"),
            "COUNT",
            "100",
            "STOREDIST",
            "y"
        );

        assert_args!(
            opts().order(RadiusOrder::Asc).limit(10).with_dist(),
            "WITHDIST",
            "COUNT",
            "10",
            "ASC"
        );
    }

    #[test]
    fn test_geo_search_from() {
        assert_args!(GeoSearchFrom::member("Catania"), "FROMMEMBER", "Catania");
        assert_args!(
            GeoSearchFrom::lon_lat(15.25, 37.5),
            "FROMLONLAT",
            "15.25",
            "37.5"
        );

        let binary = GeoSearchFrom::member(b"\xff\0");
        let args = binary.to_redis_args();
        assert_eq!(args, [b"FROMMEMBER".as_slice(), b"\xff\0"]);
        assert_eq!(binary.num_of_args(), args.len());
    }

    #[test]
    fn test_geo_search_by() {
        assert_args!(
            GeoSearchBy::radius(10.5, Unit::Miles),
            "BYRADIUS",
            "10.5",
            "mi"
        );
        assert_args!(
            GeoSearchBy::rectangle(10.5, 20.25, Unit::Kilometers),
            "BYBOX",
            "10.5",
            "20.25",
            "km"
        );
    }

    #[test]
    fn test_geo_search_options() {
        let opts = GeoSearchOptions::default;
        assert_args!(opts());
        assert_args!(opts().with_coord(), "WITHCOORD");
        assert_args!(opts().with_dist(), "WITHDIST");
        assert_args!(opts().with_hash(), "WITHHASH");
        assert_args!(opts().order(RadiusOrder::Asc), "ASC");
        assert_args!(opts().order(RadiusOrder::Desc), "DESC");
        assert_args!(opts().order(RadiusOrder::Asc).order(RadiusOrder::Unsorted));
        assert_args!(opts().limit(10), "COUNT", "10");
        assert_args!(opts().limit_any(10), "COUNT", "10", "ANY");
        assert_args!(opts().limit(10).limit_any(20), "COUNT", "20", "ANY");
        assert_args!(opts().limit_any(10).limit(20), "COUNT", "20");
    }

    #[test]
    fn test_geo_search_clone() {
        let args = (
            GeoSearchFrom::member(b"\xff\0"),
            GeoSearchBy::rectangle(10.5, 20.25, Unit::Kilometers),
            GeoSearchOptions::default()
                .order(RadiusOrder::Desc)
                .limit_any(2)
                .with_dist(),
        );
        assert_eq!(args.clone().to_redis_args(), args.to_redis_args());
    }

    #[test]
    fn test_geo_search_packed_command() {
        let mut pipeline = crate::pipe();
        pipeline.geo_search(
            "my_gis",
            GeoSearchFrom::member("Catania"),
            GeoSearchBy::rectangle(10.5, 20.25, Unit::Kilometers),
            GeoSearchOptions::default()
                .with_hash()
                .with_dist()
                .with_coord()
                .limit_any(2)
                .order(RadiusOrder::Desc),
        );
        let expected = crate::cmd("GEOSEARCH")
            .arg(&[
                "my_gis",
                "FROMMEMBER",
                "Catania",
                "BYBOX",
                "10.5",
                "20.25",
                "km",
                "DESC",
                "COUNT",
                "2",
                "ANY",
                "WITHCOORD",
                "WITHDIST",
                "WITHHASH",
            ])
            .get_packed_command();
        assert_eq!(pipeline.get_packed_pipeline(), expected);
    }

    #[test]
    fn test_num_of_args_matches_written_args() {
        let options = [
            RadiusOptions::default(),
            RadiusOptions::default().order(RadiusOrder::Desc),
            RadiusOptions::default()
                .with_coord()
                .with_dist()
                .with_hash()
                .limit(10)
                .order(RadiusOrder::Asc)
                .store("dst")
                .store_dist("dst_dist"),
        ];
        for opts in options {
            assert_eq!(opts.num_of_args(), opts.to_redis_args().len(), "{opts:?}");
        }

        let coord = Coord::lon_lat(Some(1.0), None::<f64>);
        assert_eq!(coord.num_of_args(), coord.to_redis_args().len());
        let coord = Coord::lon_lat(1.0, 2.0);
        assert_eq!(coord.num_of_args(), coord.to_redis_args().len());
    }
}
