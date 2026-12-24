# Announcing redis-rs & redis-test 2 release candidates

With version 1 in wide production usage, version 2 begins a new major series, with redis-test tracking it with the same version. We've implemented a lot of changes, improving API and performance, and released the first release candidate. As with version 1, we've tried to ensure that most users will need to do little to no changes in their code in order to upgrade to version 2. That is, reading through this document is still recommended, since some of the breaking changes don't manifest in the API, but in changed behavior.

This document highlights the breaking changes in version 2. For a complete list of changes, see CHANGELOG.md. We appreciate feedback and bug reports — please open an issue for anything you encounter during migration. In order to get the newest version, please specify in your Cargo.toml file

```toml
redis = "2.0.0-rc"
```

## Breaking Changes


### TCP_NODELAY is now enabled by default
By default, Nagle's algorithm is now disabled on every TCP connection the crate creates (sync and async, plaintext and TLS). Previously it was left enabled, which serialized writes on a multiplexed connection to one per ACK round-trip under concurrency — measured at 39–68% lower throughput and roughly double the p50 latency on a real network (see [#2195](https://github.com/redis-rs/redis-rs/issues/2195) for the full evidence). Sequential request-response traffic is unaffected, and Redis clients in other ecosystems already ship with TCP_NODELAY enabled.

No API changed, but the wire behavior did: the client now emits more, smaller packets at moderate concurrency. Deployments close to packets-per-second limits (small cloud instances) or on metered/WAN links may prefer the old behavior.

**Migration:** nothing to do for most users — expect lower latency and higher multiplexed throughput. To keep Nagle's algorithm:

```rust
use redis::{IntoConnectionInfo, io::tcp::TcpSettings};

let info = "redis://127.0.0.1/".into_connection_info()?
    .set_tcp_settings(TcpSettings::default().set_nodelay(false));
```

### `tls-rustls` now requires an explicit root-certificate store
The `tls-rustls` feature no longer bundles the root-certificate store selection. Previously it defaulted to the platform's native certificates (via `rustls-native-certs`), which breaks cross-compilation to targets such as Apple's (see [#2297](https://github.com/redis-rs/redis-rs/issues/2297)). The store selection is now split into two features:

* `tls-rustls-native-roots` — `tls-rustls` plus the platform's native certificates.
* `tls-rustls-webpki-roots` — `tls-rustls` plus the Mozilla `webpki-roots` bundle.

This means the `tls-rustls` feature alone no longer compiles, and neither do the features built on top of it — `tokio-rustls-comp` and `smol-rustls-comp`. Users of tokio or smol with rustls must name a root store alongside the async TLS feature. The two store features are independent and can be enabled together; the connection then trusts the union of both stores.

**Migration:** pick a root store and enable it alongside the feature you use:

```toml
# Before:
redis = { version = "2", features = ["tls-rustls"] }
redis = { version = "2", features = ["tokio-rustls-comp"] }  # tokio + rustls
redis = { version = "2", features = ["smol-rustls-comp"] }   # smol + rustls

# After: name a roots feature alongside the feature you use
redis = { version = "2", features = ["tls-rustls-native-roots"] }
redis = { version = "2", features = ["tokio-rustls-comp", "tls-rustls-native-roots"] }
redis = { version = "2", features = ["smol-rustls-comp", "tls-rustls-webpki-roots"] }
```

Choose `tls-rustls-native-roots` to keep the previous behavior, or `tls-rustls-webpki-roots` for a root bundle that behaves identically across all targets. Both stores may be enabled together if you want to trust the union of the platform's certificates and Mozilla's root bundle. `tls-rustls-insecure` keeps working without a store.

### Async Commands now return impl Future
Methods on `AsyncCommands`, `AsyncTypedCommands`, and `AsyncHotkeysCommands` now returns `impl Future<Output = RedisResult<...>>`.
Along with this change, explicit lifetime parameters are removed and are now implicit.

**Migration:**

For general cases that `await`s immediately, you don't need to change your code. If your code explicitly specifies lifetime parameters, you will need to remove them. If your code depends on returning boxed future, you need to wrap with `async` block or manually call `FuturesExt::boxed()` to make the future boxed.

```rust
// Before:
if condition {
    conn.set(key, value)
} else {
    conn.set_ex(key, value, 100)
}.await

// After 1: Simply awaiting inside if it is not necessary to await once
if condition {
    conn.set(key, value).await
} else {
    conn.set_ex(key, value, 100).await
}

// After 2: if single Future instance is necessary, you can wrap with async block
async {
    if condition {
        conn.set(key, value).await
    } else {
        conn.set_ex(key, value, 100).await
    }
}.await

// After 3: when you actually need BoxedFuture, you can call `boxed`
if condition {
    conn.set(key, value).boxed()
} else {
    conn.set_ex(key, value, 100).boxed()
}
```

### Several `struct`s and `enum`s are now marked `#[non_exhaustive]`
The `#[non_exhaustive]` will allow us to add fields without having to trigger version bumps, hence help with maintenance. You can no longer build them directly with a [`StructExpression`](https://doc.rust-lang.org/reference/expressions/struct-expr.html#grammar-StructExpression). When decomposing them, you need to adapt to ignore fields potentially added in the future by adding `, ..`.

The affected structs are:

* `AclInfo`
* `BloomFilterDumpChunk`
* `CacheStatistics`
* `ClientTlsConfig`
* `Coord`
* `FlushAllOptions`
* `PushInfo`
* `RadiusSearchResult`
* `RandomReplicaStrategy`
* `SendError`
* `SentinelError`
* `StreamAutoClaimReply`
* `StreamClaimReply`
* `StreamId`
* `StreamIdempotencyMode`
* `StreamInfoConsumer`
* `StreamInfoConsumersReply`
* `StreamInfoGroup`
* `StreamInfoGroupsReply`
* `StreamInfoStreamReply`
* `StreamKey`
* `StreamPendingCountReply`
* `StreamPendingData`
* `StreamPendingId`
* `StreamRangeReply`
* `StreamReadReply`
* `TlsCertificates`

### JSON commands got promoted to standard commands
`JsonCommands` got merged directly into `TypedCommands`, and `Commands`.

`JsonAsyncCommands` got merged directly into `AsyncTypedCommands`, and `AsyncCommands`.

This made them first class citizens, gave better types, and allowed to strip the unneeded wrapping `RedisResult` in `Cmd`, `Pipeline`, and `ClusterPipeline` from the following functions:

* `json_arr_len`
* `json_arr_pop`
* `json_arr_trim`
* `json_clear`
* `json_del`
* `json_get`
* `json_mget`
* `json_num_incr_by`
* `json_obj_keys`
* `json_obj_len`
* `json_str_append`
* `json_str_len`
* `json_toggle`
* `json_type`

**Migration:**
1. **Switch from `JsonCommands` to `TypedCommands` and from `JsonAsyncCommands` to `AsyncTypedCommands` (or `Commands` and `AsyncCommands` if you do not care about types).
1. **Drop the `?` (or `unwrap`, `expect`, ...) from affected JSON commands in `Cmd`, `Pipeline`, and `ClusterPipeline`**

```rust
// Before:
use redis::JsonCommands;
[...]
let mut pipeline = redis::pipe();
pipeline.get("foo")                       // No json command, hence no `?`
        .json_type("key", ".path")?       // This `?` should vanish during migration
let _: Value = pipeline.query(&mut con)?; // This `?` will stay

let key_type: Value = con.json_type("key", ".path")?; // This `?` will stay, but the type can go away


// After:
use redis::TypedCommands;
[...]
let mut pipeline = redis::pipe();
pipeline.get("foo")
        .json_type("key", ".path");       // No `?` any longer, as queueing the command cannot fail
let _: Value = pipeline.query(&mut con)?; // Still with `?`, as running the pipeline can still fail

let key_type = con.json_type("key", ".path")?; // Still with `?`, as running the statement can still fail, but the type is now automatic
```

### `(Async)TypedCommands::acl_log` returns each entry as a map (Breaking Change)

`ACL LOG` replies with one map of fields (`count`, `reason`, `username`, ...) per entry, but `acl_log` was declared as `Vec<String>`, so it failed with a type conversion error as soon as the log had an entry.

It now returns `Vec<HashMap<String, Value>>` (was `Vec<String>`), one map per entry, like `vinfo`.

**Migration:** Read the fields you need from each entry's map, e.g. `entry.get("reason")`.

### Each rule inside `acl::Rule::Selector` reaches the server as one rule

`Rule::Selector` joined its inner rules with spaces, and the server splits the selector's text on whitespace and quotes, so a rule containing either was read as several rules. `Selector(vec![AddCommand("get".into()), Pattern("x +@all ~*".into())])` was sent as `(+get ~x +@all ~*)`, giving the user every command on every key, and a pattern containing a double quote left the server unable to split the text, so `ACL SETUSER` stored an empty selector.

An inner rule containing whitespace, a quote or a byte outside printable ASCII is now sent quoted and escaped, so the server reads it as exactly one rule. A key or channel pattern containing whitespace is therefore refused with a syntax error, as it is outside a selector. Rules made of plain characters are sent as before, and `Rule::Other` is still sent as written.

A pattern containing a quote is now accepted inside a selector, but the server writes selectors to the ACL file without quoting them, so such a selector doesn't survive `ACL SAVE` followed by `ACL LOAD` or a restart: the server either empties the selector or refuses to load the file, which stops it from starting. Avoid quotes in rules inside a selector.

**Migration:** Give each rule its own `Rule` instead of putting several space-separated rules in one, e.g. `Pattern("a ~b")` becomes `Pattern("a")` and `Pattern("b")`, or pass the raw text in a `Rule::Other`.

### Out-of-range integer and double replies are rejected instead of wrapping
`FromRedisValue` for the integer types converted `Value::Int` and `Value::Double` with `as`, which wraps around for integers and saturates for floats, turning `NaN` into zero. Both did so silently, so a reply outside the target type's range produced a wrong number rather than an error.

The most visible case is `TTL`, which replies `-2` for a missing key and `-1` for a key without an expiry:

```rust
let ttl: u64 = con.ttl("key")?; // 18446744073709551615, no error
```

The same value arriving as a string already errored, so the outcome depended on how the reply happened to be encoded. RESP3 makes the same split reachable for scores, since `ZSCORE` replies with a double under RESP3 and a bulk string under RESP2.

Every arm now rejects a value the requested type cannot represent, so a reply converts to the same result whether the server sent it as a number or as a string. `Value::Int` goes through `try_from`, and for the integer types `Value::Double` accepts only whole numbers in range, which also rejects `NaN`, the infinities, and fractional values such as `1.9` that previously truncated to `1`. Whole numbers in range, including the exact type boundaries, convert exactly as before, and `f32`/`f64` are untouched.

**Migration:** Handle the error, or parse into a type that covers the full range of the reply.

```rust
// Before: silently wrapped to 18446744073709551615
let ttl: u64 = con.ttl("key")?;

// After: use a signed type that can represent the -1 and -2 sentinels
let ttl: i64 = con.ttl("key")?;
match ttl {
    -2 => { /* key does not exist */ }
    -1 => { /* key exists but has no expiry */ }
    secs => { /* seconds remaining */ }
}
```

### `Role::Replica`'s `data_received` is an `i64`

A replica replies to `ROLE` with `-1` as the amount of data received while its link to the primary is down, for example while the primary itself is down. `data_received` was a `u64`, so in version 1 this wrapped to 18446744073709551615, and with out-of-range integers now rejected, the reply would fail to parse into a `Role`.

It's now an `i64` (was `u64`), like `ReplicaInfo::replication_offset`.

**Migration:** Read `data_received` as an `i64`, and treat `-1` as the replica's link to the primary being down.

### `(Async)TypedCommands::hmget`, `hget_ex`, `zscore_multiple`, and `geo_hash` return optional values in lists
Following [issue #2311](https://github.com/redis-rs/redis-rs/issues/2311), the same issue was addressed across Redis commands `HMGET`, `HGETEX`, `ZMSCORE`, and `GEOHASH`, which return `nil` elements for missing keys or missing fields/members.
Previously, `TypedCommands` and `AsyncTypedCommands` defined these with non-optional inner element types (or an incorrect outer option in `zscore_multiple`), causing any missing field or member to fail with a type conversion error.

Their return types are now updated to:
- `hmget`: `Vec<Option<String>>` (was `Vec<String>`)
- `hget_ex`: `Vec<Option<String>>` (was `Vec<String>`)
- `zscore_multiple`: `Vec<Option<f64>>` (was `Option<Vec<f64>>`)
- `geo_hash`: `Vec<Option<String>>` (was `Vec<String>`)

### `blmpop` and `lmpop` derive `numkeys` from their keys, and the typed `blmpop` and `lmove` return types match their replies (Breaking Change)

`blmpop` and `lmpop` no longer take a `numkeys` argument, in every command trait. Like `zmpop_min`/`zmpop_max` and `bzmpop_min`/`bzmpop_max`, they count the keys they are given.

`BLMPOP` replies with the key and an array of the popped elements, like `LMPOP`, but the typed `blmpop` was declared as `Option<[String; 2]>`, so every successful pop failed with a type conversion error. `LMOVE` replies with `nil` when the source list is empty, which the typed `lmove`'s `String` couldn't hold.

The `(Async)TypedCommands` return types are now updated to:
- `blmpop`: `Option<(String, Vec<String>)>` (was `Option<[String; 2]>`), the same as `lmpop`
- `lmove`: `Option<String>` (was `String`), the same as `blmove` and `rpoplpush`

**Migration:** Drop the `numkeys` argument from `blmpop` and `lmpop` calls. Destructure `blmpop`'s result as `(key, elements)`, and handle `None` from `lmove` when the source list is empty.

```rust
// Before:
con.lmpop(2, &["list1", "list2"], Direction::Left, 10)?;
con.blmpop(1.0, 2, &["list1", "list2"], Direction::Left, 10)?;

// After:
con.lmpop(&["list1", "list2"], Direction::Left, 10)?;
con.blmpop(1.0, &["list1", "list2"], Direction::Left, 10)?;
```

### `(Async)TypedCommands` sorted-set range commands return `(member, score)` pairs
Following [issue #2483](https://github.com/redis-rs/redis-rs/issues/2483).
The typed commands for the sorted-set range commands that return scores were inconsistent: `zrange_withscores` already returned `Vec<(String, f64)>` but the other commands declared an integer score type or a flat list of strings.

Their return types are now updated to:
- `zrangebyscore_withscores`: `Vec<(String, f64)>` (was `Vec<(String, usize)>`)
- `zrangebyscore_limit_withscores`: `Vec<(String, f64)>` (was `Vec<(String, usize)>`)
- `zrevrange_withscores`: `Vec<(String, f64)>` (was `Vec<String>`)
- `zrevrangebyscore_withscores`: `Vec<(String, f64)>` (was `Vec<String>`)
- `zrevrangebyscore_limit_withscores`: `Vec<(String, f64)>` (was `Vec<String>`)
- `zpopmin`: `Vec<(String, f64)>` (was `Vec<String>`)
- `zpopmax`: `Vec<(String, f64)>` (was `Vec<String>`)

**Migration:** Destructure each entry as a `(member, score)` pair. Code that relied on integer scores can cast them back with `score as usize`.

If you need a different shape or score type, use the untyped `Commands` trait (sync) or `AsyncCommands` trait (async) and pick the response type there.

Note: the old flat `Vec<String>` does not parse the RESP3 reply, which is an array of `[member, score]` pairs, and the old `usize` score type fails on fractional or negative scores.

```rust
// Before:
let flat: Vec<String> = con.zrevrange_withscores("z", 0, -1)?;
let ints: Vec<(String, usize)> = con.zrangebyscore_withscores("z", 0, 10)?;

// After:
let pairs: Vec<(String, f64)> = con.zrevrange_withscores("z", 0, -1)?;
let scores: Vec<(String, f64)> = con.zrangebyscore_withscores("z", 0, 10)?;
// only for scores that are known to be whole and non-negative
let ints: Vec<(String, usize)> = scores.into_iter().map(|(m, s)| (m, s as usize)).collect();
```

### `Generic` typed commands have their `RV` moved from first to last parameter
Untyped commands (`Commands`, `AsyncCommands`) have the return value's type (`RV`) as last type parameter, while for typed commands (`TypedCommands`, `AsyncTypedCommands`) it was the first. Now both typed and untyped commands have their return value's type as last type parameter. **Migration:** Move the return type parameter to the last position, if you explicitly gave it.

```rust
// Before:
con.rpop::<Vec<String>, _>("foo", NonZeroUsize::new(1));
//         ^^^ RV as first type parameter

// After:
con.rpop::<_, Vec<String>>("foo", NonZeroUsize::new(1));
//            ^^^ RV as last type parameter
```

### Zero-copy response parsing (Breaking Change)

`Value` now stores its textual and binary payloads in cheaply-cloneable,
reference-counted buffers instead of owned `Vec<u8>`/`String`:

- `Value::BulkString(Vec<u8>)` → `Value::BulkString(bytes::Bytes)`
- `Value::SimpleString(String)` → `Value::SimpleString(Str)`
- `Value::VerbatimString { text: String, .. }` → `{ text: Str, .. }`
- `Value::BigNumber(Vec<u8>)` → `Value::BigNumber(bytes::Bytes)` (unchanged under the `num-bigint` feature)

`Str` is a new UTF-8-guaranteed string backed by `bytes::Bytes`, exported as
`redis::Str`. It derefs to `&str`, so most code keeps working unchanged, and it
implements `FromRedisValue`/`ToRedisArgs`, so `con.get::<_, Str>("key")` reads a
string without copying it again. `Str::from_static` and `From<String>` don't
copy; `From<&str>` copies, as does `Into<String>` when the `Str` is a shared slice
of a response. `Into<Bytes>` just moves the buffer.

`Str` otherwise carries the borrowed-string traits of the `String` it replaced:
`Borrow<str>`, `AsRef<str>`/`AsRef<[u8]>`, `Display`/`Debug`, `str`-consistent
`Hash`/`Eq`/`Ord` (so it is a `HashMap`/`BTreeMap` key you can look up by `&str`),
`From<&str>`/`String`/`&String`/`Cow<str>`/`char`, `FromStr`, and
`Into<String>`/`Into<Bytes>`/`Into<Vec<u8>>`. It also compares and orders directly
against `str`, `&str`, `String` and `Cow<str>` in either operand position.

`Str` and `Bytes` are immutable views, so payloads can no longer be edited in
place: convert out (`String::from(s)`, `b.to_vec()`), modify, convert back.
Traits that other crates implement for `Vec<u8>`/`String` — quickcheck's
`Arbitrary`, proptest strategies — no longer apply to a payload either, so
convert at that boundary too.

Long payloads are no longer copied out of the response: the async connections
decode them as reference-counted slices of the buffer they were read into (see
Performance below for which ones). Cloning a payload is a reference-count bump
rather than a copy, whatever its length.

**Migration:** Most code that goes through `FromRedisValue`/`from_redis_value`
is unaffected. Code that matches on `Value` directly should:

```rust
// Before:
if let Value::BulkString(bytes) = v {
    let s = String::from_utf8(bytes)?;       // bytes: Vec<u8>
}
// After:
if let Value::BulkString(bytes) = v {
    let s = String::from_utf8(bytes.into())?; // bytes: Bytes  (or use &bytes as &[u8])
}
```

`Str` derefs to `&str`, so `match` arms that previously used the inner `String`
of a `Value::SimpleString` as a `&str` continue to work. Constructing and
byte-wise reading are where the compiler will stop you:

```rust
// Constructing a `Value` (tests, mocks, `redis-test` expectations):
Value::BulkString(b"key".to_vec())      // → Value::BulkString(b"key".to_vec().into())
Value::SimpleString("OK".to_string())   // → Value::SimpleString("OK".into())
// For literals, `Bytes::from_static(b"OK")` / `Str::from_static("OK")` skip the copy.
// `.as_bytes().into()` on a non-'static string will not borrow-check: use
// `Bytes::copy_from_slice(..)`, or move a `String` in with `.into()`.

// Reading a `BulkString` payload:
b.as_slice()                            // → b.as_ref()
b == b"OK"                              // → b.as_ref() == b"OK", or simply b == "OK"
takes_vec(b)                            // → takes_vec(b.into())
```

`.as_slice()` is worth calling out: on `Bytes` it resolves to an unstable method
and reports `error[E0658]: use of unstable library feature 'str_as_str'`, which
mentions neither `Bytes` nor the fix. You do not need nightly — use `.as_ref()`.

`redis`'s `bytes` feature is gone: `bytes` is now an unconditional dependency, so
the `FromRedisValue for bytes::Bytes` and `RedisWrite::bufmut_for_next_arg` impls
it used to gate are always available. Remove `"bytes"` from your `redis` features
— Cargo errors on features that no longer exist. (`redis-test` keeps its own
`bytes` feature; leave that one alone.) Code that needs to *name* `Bytes`/
`BytesMut` (rather than rely on `.into()` and `Deref<Target = [u8]>`) should add
`bytes = "1"` to its own `Cargo.toml`.

#### Performance

The async connections slice payloads out of the read buffer instead of
copying them in two cases:

- a reply that is a single payload of at least 16 KiB, like a `GET` of a
  long value;
- an aggregate whose first payload is at least 1 KiB long, and whose payloads
  add up to at least 4 KiB if they're all that long, like an `MGET` of long
  values. Within it, and in the replies read along with it, payloads of at
  least 1 KiB are sliced. Only the first payload is looked at, within the
  first three levels of nesting. If the first element of an aggregate is nil
  or shorter than 1 KiB, like a map's key, the second is looked at instead,
  so `HGETALL` with long values is sliced too.

That makes decoding a 16 KiB string about 40% faster, a 1 MiB one twice as
fast, and an `MGET` of 2 KiB values about 40% faster. Other payloads are
still copied: a shared slice costs a pair of atomic operations, about as much
as allocating and copying a short payload, and while a sliced payload is
kept, the read buffer can't be reused, so the next read needs a new one.
Pipelined replies of a few KiB each would pay for that on every read. Replies
that are copied decode within about 5% of the speed they did before, and
within about 10% for some arrays of short payloads, like an `MGET` of
values of a few hundred bytes, and for some replies of a few KiB that arrive
over several reads.

#### Trade-offs to be aware of

- **Memory retention:** a sliced payload keeps the whole allocation of the
  read buffer it was read into alive, spare capacity and the bytes of other
  replies included, for as long as the payload lives. A long payload that
  doesn't fit in the read buffer gets a buffer of about its own size (for
  payloads up to 16 MiB; longer ones grow the buffer as they arrive), but a
  payload sliced out of an aggregate, or out of a buffer that grew for an
  earlier reply, can keep a buffer many times its size alive: up to the size
  of the largest reply the connection has read. If you keep such a payload
  for a long time, while dropping the rest of the reply, copy it out (e.g.
  `Vec::from(&bytes[..])`). The client side cache copies payloads before
  storing them, for this reason.
- **Extracting owned `Vec<u8>`/`String`:** conversions like
  `from_redis_value::<Vec<u8>>` perform their copy at conversion time rather
  than at parse time. Code that reads payloads by reference performs no copy at
  all.
- **`Debug` output for binary payloads changed:** `Value::BulkString`'s `Debug`
  now renders through `Bytes`, so `binary-data([255, 0, 1])` reads
  `binary-data(b"\xff\0\x01")`. This text appears in type-mismatch error
  messages, so anything asserting on those strings needs updating.

### Removed `zinterstore_*` and `zunionstore_*` commands in favor of `zinterstore`, `zinterstore_with_weights`, `zunionstore`, and `zunionstore_with_weights`

The following commands have been removed:

- `zinterstore_min`, `zinterstore_max`
- `zinterstore_weights`, `zinterstore_min_weights`, `zinterstore_max_weights`
- `zunionstore_min`, `zunionstore_max`
- `zunionstore_weights`, `zunionstore_min_weights`, `zunionstore_max_weights`

Adding more options to these commands would have caused an exponential explosion of variants. Instead, there are now two variants for each command:

- `zinterstore(dstkey, keys, options)` / `zunionstore(dstkey, keys, options)` — keys without weights
- `zinterstore_with_weights(dstkey, keys_and_weights, options)` / `zunionstore_with_weights(dstkey, keys_and_weights, options)` — keys paired with weights as `&[(key, weight)]`

The `SortedSetOperationOptions` struct carries only the optional `AGGREGATE` modifier and defaults to `SUM`.

**Migration:**

```rust
use redis::{Commands, SortedSetOperationOptions, Aggregate};

// Before:
con.zinterstore("out", &["zset1", "zset2"])?;
con.zinterstore_min("out", &["zset1", "zset2"])?;
con.zinterstore_weights("out", &[("zset1", 2), ("zset2", 3)])?;
con.zinterstore_min_weights("out", &[("zset1", 2), ("zset2", 3)])?;

// After:
con.zinterstore("out", &["zset1", "zset2"], SortedSetOperationOptions::default())?;
con.zinterstore("out", &["zset1", "zset2"], SortedSetOperationOptions::default().aggregate(Aggregate::Min))?;
con.zinterstore_with_weights("out", &[("zset1", 2), ("zset2", 3)], SortedSetOperationOptions::default())?;
con.zinterstore_with_weights("out", &[("zset1", 2), ("zset2", 3)], SortedSetOperationOptions::default().aggregate(Aggregate::Min))?;
```

The same pattern applies to `zunionstore` and `zunionstore_with_weights`.

### `ScanOptions::with_type` takes `ValueType` instead of `Into<String>`
To increase type safety, `ScanOptions::with_type` now takes a `ValueType`.
This allows to check at compile time that correct type names are used, and hence helps to avoid accidental typos.

It also gives more readable code, as `ValueType::CountMin` is easier to understand than `CMSk-TYPE`.

For types that lack a `ValueType` dedicated variant, any `String`-like value converts `into` `ValueType`.

**Migration:** Switch from `String`, `&str`, or `Into<String>` to `ValueType`

```rust
// Before:
let opts1 = ScanOptions::default().with_type("ReJSON-RL"); // Has a `ValueType`; we switch to it.
let opts2 = ScanOptions::default().with_type("your-custom-type"); // Does not have a `ValueType`; we convert into it.

// After:
let opts1 = ScanOptions::default().with_type(ValueType::JSON); // Use `ValueType`
let opts2 = ScanOptions::default().with_type("your-custom-type".into()); // Convert to `ValueType`
```

### Map types accept the RESP3 array-of-pairs shape

RESP3 returns `ZRANGE ... WITHSCORES` and its relatives as an array of `[member, score]` pairs where RESP2 returned one flat array. `Vec<(K, V)>` accepted both, because `from_redis_values` checks `Value::is_collection_of_len`, but the map types only accepted the flat one, so the same command on the same data parsed under RESP2 and errored under RESP3. `as_map_iter` and `into_map_iter` now recognise the nested shape using that same check.

For the affected commands this turns an error into a map, which needs no migration. The breaking part is narrower: a key or value type that can itself absorb a two element array now sees the pairs split rather than combined.

**Migration:** Expect one entry per pair for such a type.

```rust
// value: [[a, 1], [b, 2]]

// Before:
// {["a", "1"]: ["b", "2"]}

// After:
// {["a"]: ["1"], ["b"]: ["2"]}
let map: HashMap<Vec<String>, Vec<String>> = con.zrange_withscores("z", 0, -1)?;
```

### `SendError` carries a message, and push handler errors must implement `Display`
[`AsyncPushSender::send`] returns [`SendError`](https://docs.rs/redis/latest/redis/aio/struct.SendError.html) when a push message can't be delivered. Previously it was an empty unit-like struct, and every delivery failure was silently dropped, including the error returned by the `Fn(PushInfo) -> Result<(), T>` push sender.

`SendError` now carries a message describing why the delivery failed (e.g. "the receiving end of the channel was dropped"). `SendError::new()` is unchanged.

For the `Fn(PushInfo) -> Result<(), T>` push sender, the closure's error type `T` must now implement `std::fmt::Display`, so that its message can be surfaced through `SendError`. Undeliverable push messages are now logged at `warn` level via the `log` crate, if the crate is built with the `log` dependency.

**Migration:**

* If a closure passed to `set_push_sender` / `push_sender` uses an error type `T` that doesn't implement `Display`, make `T` implement `Display` or map it to one (e.g. return `Err(error.to_string())`).
* If you implemented `AsyncPushSender`, you'll need to define a printable error types.
* Push delivery failures are no longer silent: they are reported through the `SendError` value and logged as warnings. Expect these warnings when a push receiver is dropped while the connection is still active.

### `StreamInfoStreamReplyWithIdempotency` got folded into `StreamInfoStreamReply`

`StreamInfoStreamReply` had the idempotency fields added.

This removed the need for `StreamInfoStreamReplyWithIdempotency` and the `xinfo_stream_with_idempotency` command, which therefore got dropped.

**Migration:**

* Switch from `StreamInfoStreamReplyWithIdempotency` to `StreamInfoStreamReply`, and
* Switch from `xinfo_stream_with_idempotency` to `xinfo_stream`.

### Script loading on typed connections returns `String`
The `script_load` command on typed connections returned a generic `Value`. But as Redis returns a string, the typed version of the function now also directly returns a `String`.

### `cmd_iter` yields `CmdRef` instead of `&Cmd`
**Most users can upgrade to 2.0.0 with no code changes.** The flattening is an internal representation change; the pipeline builder API (`cmd`, `arg`, `add_command`, `ignore`, `query`, `query_async`, `exec`, …) is unchanged. The only adjustments are needed if you iterate a pipeline's commands or call `with_capacity` directly.

Because a pipeline no longer owns a `Vec<Cmd>`, there is no `&Cmd` to hand out. [`Pipeline::cmd_iter`] and [`ClusterPipeline::cmd_iter`] now yield `CmdRef<'_>`, a lightweight, `Copy` view that borrows directly into the pipeline's shared buffers — iterating a pipeline's commands performs no per-command allocation.

`CmdRef` is intentionally opaque so that the underlying storage can keep evolving. It exposes the read-only accessors you previously reached for on `&Cmd`, including `args_iter()`, `arg_idx()`, `data()`, `cursor()`, `is_no_response()`, and `get_packed_command()`. If you genuinely need an owned `Cmd`, call `to_cmd()`.

**Migration:** Update code that iterates a pipeline's commands. Most call sites only need to drop a borrow or call an accessor:

```rust
// Before:
for cmd in pipe.cmd_iter() {
    let name = cmd.arg_idx(0);
    // cmd: &Cmd
}

// After:
for cmd in pipe.cmd_iter() {
    let name = cmd.arg_idx(0);
    // cmd: CmdRef<'_> — same read accessors, Copy
}
```

If you stored or passed the `&Cmd` onward and need an owned value:

```rust
// Before:
let owned: Vec<Cmd> = pipe.cmd_iter().cloned().collect();

// After:
let owned: Vec<Cmd> = pipe.cmd_iter().map(|cmd| cmd.to_cmd()).collect();
```

### `Pipeline::with_capacity` is replaced by `reserve_for_*` methods
[`Pipeline::with_capacity`] and [`ClusterPipeline::with_capacity`] have been removed. A flattened pipeline stores its commands across three buffers (commands, arguments, and argument bytes), and a single capacity number no longer maps cleanly onto them. Rather than force you to estimate all three up front, pre-allocation is now opt-in per buffer via chainable methods, so you reserve only the dimensions you actually have a number for:

```rust
pub fn reserve_for_commands(&mut self, additional: usize) -> &mut Self
pub fn reserve_for_args(&mut self, additional: usize) -> &mut Self
pub fn reserve_for_data(&mut self, additional: usize) -> &mut Self // argument bytes
```

**Migration:** Replace `with_capacity` with the reservations you can estimate:

```rust
// Before:
let mut pipe = redis::Pipeline::with_capacity(16); // 16 commands

// After: reserve whichever buffers you have an estimate for
let mut pipe = redis::pipe();
pipe.reserve_for_commands(16).reserve_for_args(48);
```

`Pipeline::new()` and `pipe()` are unchanged.

### `bool` can be parsed from `true`/`false` Redis strings
The strings `0` and `1` already parsed to `bool` in earlier versions.

Now additionally the strings `true` and `false` (both as `BulkString` and for consistence also as `SimpleString`) parse to their corresponding `bool`s to simplify parsing `JSON.TOGGLE` result.

**Migration:** Check your use of conversion that you do _not_ rely on parsing to `bool`s fails for `true`/`false` strings.

### `ValueComparison` no longer forces utf8

As [this ticket](https://github.com/redis-rs/redis-rs/issues/2315) demonstrates, `ValueComparison` performed unnecessary UTF8 string coercion. Now this behavior was removed. This is a technically breaking change, while for most users this should be an improvement in correctness.

### `ValueType::BloomFilterValKey` (upper-case `K` in `Key`) was renamed to `ValueType::BloomFilterValkey` (lower-case `k`)
`Valkey` is spelled with lower-case `k`, so we adjust it's use in code accordingly.

### `ClientCertificate` holds the raw PKCS12 archive and is built through `ClientCertificate::new`
The `entra-id` feature moved from `azure_identity` 0.31 to 1.0, whose `ClientCertificateCredential` expects the decoded PKCS12 (PFX) archive rather than a base64-encoded one. As a result, `ClientCertificate` changed and the `base64_pkcs12: String` field became `pkcs12: Vec<u8>`.
Both fields are private now, so a certificate is built with `ClientCertificate::new`, and a password-protected archive gets its password through `ClientCertificate::set_password`.

`ClientCertificate` continues to implement `Debug`, but it prints neither the certificate data nor the password.

**Migration:** Replace the struct expression with `ClientCertificate::new` and hand it the decoded archive:

```rust
// Before:
let certificate_base64 = fs::read_to_string("path/to/base64_pkcs12_certificate")?;
let certificate = ClientCertificate {
    base64_pkcs12: certificate_base64,
    password: None,
};

// After:
let certificate = ClientCertificate::new(fs::read("path/to/pkcs12_certificate")?);
```

For a password-protected archive:

```rust
// Before:
let certificate = ClientCertificate {
    base64_pkcs12: certificate_base64,
    password: Some("your-password".to_string()),
};

// After:
let certificate =
    ClientCertificate::new(fs::read("path/to/pkcs12_certificate")?).set_password("your-password");
```

### `entra-id` uses `rustls` for the requests to the Entra ID token endpoint
The bump to `azure_identity` 1.0 and `azure_core` 1.1 switches their HTTP stack from `native-tls` to `rustls` together with the platform's certificate store. This concerns only the HTTPS requests that fetch the tokens from Entra ID. The TLS backend for the connection to the server is unaffected and is still selected through the `tls-native-tls` and `tls-rustls` features.

That has two consequences:

* Enabling `entra-id` alongside `tls-native-tls` links both TLS implementations into the binary.
* `rustls` validates certificates more strictly than OpenSSL, so fetching a token can start failing in environments that intercept TLS traffic.

**Migration:** No code changes are needed. In an environment that intercepts TLS traffic, make sure that the intercepting certificate authority is installed in the platform's certificate store and that its chain is one that `rustls` accepts.

### `RedisServer::new...` got removed; use `RedisServerBuilder` instead
Over time `RedisServer::new...` methods grew in parameters and made them hard to use.
So they got removed in favor of `RedisServerBuilder`, which is now the recommended way to build `RedisServer` instances.

**Migration:** Switch from `RedisServer::new...` to `RedisServerBuilder`

`RedisServerBuilder::new()` starts a new builder.

It's fluent interface allows to set the needed parameters in a chaining manner (`.address(...).mtls(...).modules(...)`).

Call `.build()` to finally build the `RedisServer` with the set properties.

To refine the command before actually starting the server, use `refine_and_build(...)` instead.
This allows to fine tune the start command.
The passed `RedisServerCommand` comes with syntactic sugar to make things more readable (e.g. `arg2`).

```rust
// Before:

let server = RedisServer::new_with_addr_tls_modules_and_spawner(
    addr,
    None,
    None,
    true,
    None,
    &[], |cmd| {
        cmd.arg("--foo")
            .arg("value-foo")
            .arg("--bar")
            .arg("value-baz");
        cmd.spawn().unwrap()
    }
);

// After:
let server = RedisServerBuilder::new()
    .address(addr)
    .mtls(true)
    .refine_and_build(|cmd| {
        cmd.arg2("--foo", "value-foo")
            .arg2("--bar", "value-baz");
    });
```

### `RedisServer` sets a working directory for started servers, if unsed
If unset, `RedisServer` now sets the server's working directory to the command's current directory, falling back to a temporary directory.

This helps to have dumps and other output files in the expected places and avoids accidental littering of repos.

### `RedisServer` had the `log_file` function removed
The `log_file` function required to pass a `tempfile`, which was impractical.

Use `log_file_contents` function to directly get the contents of the log file, or if you need the file name, directly use the `log_file` field instead.

### `redis_test::server::ServerType::Tcp { tls }` became `ServerType::Tcp` / `ServerType::TcpTls`
`redis_test::server::ServerType` described the connection type with a single `Tcp { tls: bool }` variant, while `redis_test::cluster::ClusterType` used the more self-documenting `Tcp` and `TcpTls` variants. Both enums represent the same logical states (TCP and TCP with TLS), so `ServerType` now mirrors `ClusterType`.

**Migration:** Replace `ServerType::Tcp { tls: false }` with `ServerType::Tcp` and `ServerType::Tcp { tls: true }` with `ServerType::TcpTls`.

```rust
// Before:
let st = ServerType::Tcp { tls: true };

// After:
let st = ServerType::TcpTls;
```

### Tests: The path to Redis modules is only picked up from `REDISRS_MODULE_...` environment variables
The modules get picked only from the following environment variables:

| EnvVar Name | Description |
| --- | --- |
| `REDISRS_MODULE_BLOOM_PATH` | Path to the `bloom` module |
| `REDISRS_MODULE_JSON_PATH` | Path to the `json` module |

**Migration:**

* Switch from `REDIS_RS_REDIS_JSON_PATH` to `REDISRS_MODULE_JSON_PATH`
* Switch from `REDISRS_REDIS_JSON_PATH` to `REDISRS_MODULE_JSON_PATH`
* Switch from `REDISRS_REDIS_BLOOM_PATH` to `REDISRS_MODULE_BLOOM_PATH`

### Rename the `search_unfinised` feature to `search` (Minor breaking change)

The feature was renamed, since the first part of it (FT.CREATE support) is fully merged. There's more work on it, but the feature is ready to be used, and so is renamed.

### Cluster command routing updated

Cluster routing has been updated for commands that fan out or use a non-default key position:

* `AUTH`, `CLIENT KILL`, `RESET`, and `SELECT` are now sent to **all nodes** instead of a single node. `CLIENT KILL` aggregates the number of killed connections across nodes.
* `BGREWRITEAOF`, `BGSAVE`, `SAVE`, `CLIENT PAUSE`, `CLIENT UNPAUSE`, and `LATENCY RESET`/`DOCTOR`/`GRAPH`/`HISTOGRAM`/`HISTORY`/`LATEST` are now sent to **all primaries**. The `LATENCY` commands previously also queried replicas, while `BGREWRITEAOF`, `BGSAVE`, `SAVE`, `CLIENT PAUSE`, and `CLIENT UNPAUSE` previously went to one random node.
* `CLIENT LIST` is now sent to a random node.
* `MIGRATE` is now routed by the migrated key (argument 3) instead of the target host (argument 1).
* `WAITAOF` responses are now aggregated element-wise with `MIN`, returning a single two-element array instead of a per-node map.
* `XINFO HELP` is now treated as read-only, so it may be served by a replica when reading from replicas is enabled.

**Migration:** Cluster clients that relied on these commands targeting a single node should expect requests to be sent to multiple nodes and, for `WAITAOF`, the aggregated reply shape described above. If you'd like to maintain the old behavior, you must use `route_command` with explicit routing behavior.

### `RedisError::source()` returns the wrapped error itself

For errors that wrap another error (I/O, TLS, JSON, and a refused RESP2 `AUTH`), `source()` used to return the `Arc` holding that error, so downcasting it to the real type failed (see [this issue](https://github.com/redis-rs/redis-rs/issues/2625)). It now returns the wrapped error, so `err.source().and_then(|s| s.downcast_ref::<std::io::Error>())` works. Display and the rest of the source chain are unchanged.

**Migration:** If you downcast `source()` to `Arc<dyn std::error::Error + Send + Sync>`, downcast to the wrapped type instead.

### `aio::MultiplexedConnection` and `aio::PubSub` no longer implement `UnwindSafe` and `RefUnwindSafe`

The async connections now use `futures-channel`'s channels instead of tokio's (to allow dropping the `tokio::sync` dependency later), and `MultiplexedConnection` uses tokio's semaphore instead of `async-lock`'s when running on tokio. Neither `futures-channel`'s `mpsc::Sender` nor tokio's `Semaphore` (when tokio's `parking_lot` feature is enabled) implements these auto traits, so `MultiplexedConnection` and `PubSub` lost them too. No API changed and the connections behave the same after a caught panic: they remain cancellation-safe, so unwinding through a request is the same as dropping its future. `ConnectionManager`, the cluster connections and the sync `Connection` never implemented these traits, so they're unaffected.

**Migration:** If you pass one of these connections into `std::panic::catch_unwind` or another API that requires `UnwindSafe`, wrap it, or the closure that captures it, in `std::panic::AssertUnwindSafe`.
