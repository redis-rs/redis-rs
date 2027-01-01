mod support;

mod types {
    use std::{
        collections::{HashMap, HashSet},
        error::Error,
        rc::Rc,
        sync::Arc,
    };

    use redis::{ErrorKind, FromRedisValue, RedisError, ToRedisArgs, Value};
    use redis_test::redis_value;
    use std::assert_matches;

    #[test]
    fn test_is_io_error() {
        let err = RedisError::from((
            ErrorKind::Io,
            "Multiplexed connection driver unexpectedly terminated",
        ));
        assert!(err.is_io_error());
    }

    #[test]
    fn test_redis_error_source_presence_for_io_wrapped_errors() {
        let io_error = RedisError::from(std::io::Error::other("I/O failure"));
        let source = io_error.source();
        assert_eq!(io_error.kind(), redis::ErrorKind::Io);

        assert!(source.is_some());
        assert_eq!(source.unwrap().to_string(), "I/O failure");
        let io_source = source.unwrap().downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(io_source.kind(), std::io::ErrorKind::Other);
    }

    #[cfg(feature = "json")]
    #[test]
    fn test_redis_error_source_downcasts_for_json_wrapped_errors() {
        let json_error = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        let error = RedisError::from(json_error);

        let source = error.source().unwrap();
        assert!(source.downcast_ref::<serde_json::Error>().unwrap().is_eof());
    }

    #[cfg(feature = "tls-rustls")]
    #[test]
    fn test_redis_error_source_downcasts_for_rustls_wrapped_errors() {
        let error = RedisError::from(rustls::Error::General("handshake".to_string()));

        let source = error.source().unwrap();
        assert_eq!(
            source.downcast_ref::<rustls::Error>(),
            Some(&rustls::Error::General("handshake".to_string()))
        );
    }

    #[test]
    fn test_redis_error_source_absence_for_non_io_wrapped_errors() {
        // Even though the ErrorKind is IoError, no actual I/O error is wrapped, so the source should be None.
        let simulated_io_error = RedisError::from((ErrorKind::Io, "Simulated I/O error"));
        // Similarly this error is not an Extension error, even though it's ErrorKind is Extension
        let simulated_extension_error =
            RedisError::from((ErrorKind::Extension, "Simulated extension error"));
        let simulated_type_error_with_details = RedisError::from((
            ErrorKind::UnexpectedReturnType,
            "Simulated type error",
            "Type error details".to_string(),
        ));

        for error in [
            simulated_io_error,
            simulated_extension_error,
            simulated_type_error_with_details,
        ] {
            assert!(error.source().is_none());
        }
    }

    #[test]
    fn test_is_single_arg() {
        let sslice: &[_] = &["foo"][..];
        let nestslice: &[_] = &[sslice][..];
        let nestvec = vec![nestslice];
        let bytes = b"Hello World!";
        let twobytesslice: &[_] = &[bytes, bytes][..];
        let twobytesvec = vec![bytes, bytes];

        assert_eq!("foo".num_of_args(), 1);
        assert_eq!(b"foo".num_of_args(), 1);
        let arg: &[u8] = &[1, 2, 3];
        assert_eq!(arg.num_of_args(), 1);
        let arg: &[u16] = &[1, 2, 3];
        assert_eq!(arg.num_of_args(), 3);
        let arg: &[i8] = &[1, 2, 3];
        assert_eq!(arg.num_of_args(), 3);
        assert_eq!(sslice.num_of_args(), 1);
        assert_eq!(nestslice.num_of_args(), 1);
        assert_eq!(nestvec.num_of_args(), 1);
        assert_eq!(bytes.num_of_args(), 1);
        assert_eq!(Arc::new(sslice).num_of_args(), 1);
        assert_eq!(Rc::new(nestslice).num_of_args(), 1);

        assert_eq!(twobytesslice.num_of_args(), 2);
        assert_eq!(twobytesvec.num_of_args(), 2);
        assert_eq!(Arc::new(twobytesslice).num_of_args(), 2);
        assert_eq!(Rc::new(twobytesslice).num_of_args(), 2);
    }

    #[test]
    fn test_collection_args_size() {
        let bytes: &[u8] = &[0, 42, 255];
        assert_eq!(bytes.args_size(), bytes.len());

        let byte_vec: Vec<u8> = vec![0, 42, 255];
        assert_eq!(byte_vec.args_size(), byte_vec.len());
        assert_eq!(vec![bytes, bytes].args_size(), byte_vec.len() * 2);

        let numbers = [1_u16, 255_u16];
        assert_eq!(numbers.as_slice().num_of_args(), numbers.len());
        assert_eq!(numbers.as_slice().args_size(), 4);

        let bytes_array_ref = &[0_u8, 42, 255];
        assert_eq!(bytes_array_ref.num_of_args_and_size(), (1, 3));

        let items: [(&str, &[u8]); 2] = [("foo1", bytes), ("foo2", bytes)];
        let items_slice = items.as_slice();
        assert_eq!(
            <&[(&str, &[u8])] as ToRedisArgs>::num_of_args(&items_slice),
            4
        );
        assert_eq!(
            <&[(&str, &[u8])] as ToRedisArgs>::args_size(&items_slice),
            8 + bytes.len() * 2
        );
    }

    fn assert_arg_metadata<T: ToRedisArgs>(value: &T) {
        assert_eq!(
            value.num_of_args_and_size(),
            (value.num_of_args(), value.args_size())
        );
    }

    #[test]
    fn test_collection_num_of_args_and_size_matches_separate_getters() {
        let numbers = [1_u16, 255_u16];
        let number_slice: &[u16] = &numbers;
        assert_arg_metadata(&number_slice);

        let mut mutable_numbers = [1_u16, 255_u16];
        let mutable_number_slice: &mut [u16] = &mut mutable_numbers;
        assert_arg_metadata(&mutable_number_slice);

        let boxed_numbers: Box<[u16]> = vec![1_u16, 255_u16].into_boxed_slice();
        assert_arg_metadata(&boxed_numbers);

        let arc_numbers: Arc<[u16]> = Arc::from(vec![1_u16, 255_u16].into_boxed_slice());
        assert_arg_metadata(&arc_numbers);

        let rc_numbers: Rc<[u16]> = Rc::from(vec![1_u16, 255_u16].into_boxed_slice());
        assert_arg_metadata(&rc_numbers);

        let number_vec = vec![1_u16, 255_u16];
        assert_arg_metadata(&number_vec);

        let bytes = [0_u8, 42, 255];
        let byte_slice: &[u8] = &bytes;
        assert_arg_metadata(&byte_slice);

        let mut mutable_bytes = [0_u8, 42, 255];
        let mutable_byte_slice: &mut [u8] = &mut mutable_bytes;
        assert_arg_metadata(&mutable_byte_slice);

        let boxed_bytes: Box<[u8]> = vec![0_u8, 42, 255].into_boxed_slice();
        assert_arg_metadata(&boxed_bytes);

        let arc_bytes: Arc<[u8]> = Arc::from(vec![0_u8, 42, 255].into_boxed_slice());
        assert_arg_metadata(&arc_bytes);

        let rc_bytes: Rc<[u8]> = Rc::from(vec![0_u8, 42, 255].into_boxed_slice());
        assert_arg_metadata(&rc_bytes);

        let byte_vec = vec![0_u8, 42, 255];
        assert_arg_metadata(&byte_vec);

        let tuple_items: [(&str, &[u8]); 2] = [("foo1", byte_slice), ("foo2", byte_slice)];
        let tuple_slice = tuple_items.as_slice();
        assert_arg_metadata(&tuple_slice);

        let number_array_ref = &numbers;
        assert_arg_metadata(&number_array_ref);

        let byte_array_ref = &bytes;
        assert_arg_metadata(&byte_array_ref);

        let tuple_array_ref = &tuple_items;
        assert_arg_metadata(&tuple_array_ref);
        assert_eq!(
            tuple_array_ref.num_of_args_and_size(),
            (4, 8 + byte_slice.len() * 2)
        );

        let number_hash_set = [1_u16, 255_u16].into_iter().collect::<HashSet<_>>();
        assert_arg_metadata(&number_hash_set);

        let number_btree_set = [1_u16, 255_u16]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>();
        assert_arg_metadata(&number_btree_set);

        let number_hash_map = [("foo1", 1_u16), ("foo2", 255_u16)]
            .into_iter()
            .collect::<HashMap<_, _>>();
        assert_arg_metadata(&number_hash_map);

        let number_btree_map = [("foo1", 1_u16), ("foo2", 255_u16)]
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_arg_metadata(&number_btree_map);
    }

    #[test]
    fn test_deref_num_of_args_and_size_matches_separate_getters() {
        let number = 255_u16;
        let number_ref = &number;
        assert_arg_metadata(&number_ref);

        let mut mutable_number = 255_u16;
        let number_mut_ref = &mut mutable_number;
        assert_arg_metadata(&number_mut_ref);

        let boxed_number = Box::new(255_u16);
        assert_arg_metadata(&boxed_number);

        let arc_number = Arc::new(255_u16);
        assert_arg_metadata(&arc_number);

        let rc_number = Rc::new(255_u16);
        assert_arg_metadata(&rc_number);

        let values = vec![1_u16, 255_u16];
        let values_ref = &values;
        assert_arg_metadata(&values_ref);
    }

    /// The `FromRedisValue` trait provides two methods for parsing:
    /// - `fn from_redis_value_ref(&Value) -> Result<T, RedisError>`
    /// - `fn from_redis_value(Value) -> Result<T, RedisError>`
    ///
    /// The `RedisParseMode` below allows choosing between the two
    /// so that test logic does not need to be duplicated for each.
    enum RedisParseMode {
        Owned,
        Ref,
    }

    impl RedisParseMode {
        /// Calls either `FromRedisValue::from_redis_value` or
        /// `FromRedisValue::from_redis_value_ref`.
        fn parse_redis_value<T: redis::FromRedisValue>(
            &self,
            value: redis::Value,
        ) -> Result<T, redis::ParsingError> {
            match self {
                Self::Owned => redis::FromRedisValue::from_redis_value(value),
                Self::Ref => redis::FromRedisValue::from_redis_value_ref(&value),
            }
        }
    }

    #[test]
    fn test_info_dict() {
        use redis::InfoDict;

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let d: InfoDict = parse_mode
                .parse_redis_value(redis_value!(simple:"# this is a comment\nkey1:foo\nkey2:42\n"))
                .unwrap();

            assert_eq!(d.get("key1"), Some("foo".to_string()));
            assert_eq!(d.get("key2"), Some(42i64));
            assert_eq!(d.get::<String>("key3"), None);
        }
    }

    #[test]
    fn test_role_ret() {
        use redis::ReplicaInfo;
        use redis::Role;

        let parse_models = [RedisParseMode::Owned, RedisParseMode::Ref];
        let test_cases = vec![
            (
                redis_value!([
                    "master",
                    3129659,
                    [
                        ["127.0.0.1", "9001", "3129242"],
                        ["127.0.0.1", "9002", "3129543"]
                    ]
                ]),
                Role::Primary {
                    replication_offset: 3129659,
                    replicas: vec![
                        ReplicaInfo::new("127.0.0.1", 9001, 3129242),
                        ReplicaInfo::new("127.0.0.1", 9002, 3129543),
                    ],
                },
            ),
            (
                redis_value!(["slave", "127.0.0.1", 9000, "connected", 3167038]),
                Role::Replica {
                    primary_ip: "127.0.0.1".to_string(),
                    primary_port: 9000,
                    replication_state: "connected".to_string(),
                    data_received: 3167038,
                },
            ),
            (
                redis_value!(["slave", "127.0.0.1", 9000, "connect", (-1)]),
                Role::Replica {
                    primary_ip: "127.0.0.1".to_string(),
                    primary_port: 9000,
                    replication_state: "connect".to_string(),
                    data_received: -1,
                },
            ),
            (
                redis_value!([
                    "sentinel",
                    [
                        "resque-master",
                        "html-fragments-master",
                        "stats-master",
                        "metadata-master"
                    ]
                ]),
                Role::Sentinel {
                    primary_names: vec![
                        "resque-master".to_string(),
                        "html-fragments-master".to_string(),
                        "stats-master".to_string(),
                        "metadata-master".to_string(),
                    ],
                },
            ),
        ];

        for parse_mode in &parse_models {
            for (value, expected) in test_cases.clone() {
                let parsed: Role = parse_mode.parse_redis_value(value).unwrap();
                assert_eq!(parsed, expected);
            }
        }
    }

    #[test]
    fn test_i32() {
        // from the book hitchhiker's guide to the galaxy
        let everything_num = 42i32;
        let everything_str_x = "42x";

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let i = parse_mode.parse_redis_value(redis_value!(simple:everything_num));
            assert_eq!(i, Ok(everything_num));

            let i = parse_mode.parse_redis_value(redis_value!(everything_num));
            assert_eq!(i, Ok(everything_num));

            let i = parse_mode.parse_redis_value(redis_value!(everything_num.to_string()));
            assert_eq!(i, Ok(everything_num));

            let bad_i: Result<i32, _> =
                parse_mode.parse_redis_value(redis_value!(simple:everything_str_x));
            assert_matches!(bad_i, Err(_));

            let bad_i_deref: Result<Box<i32>, _> =
                parse_mode.parse_redis_value(redis_value!(simple:everything_str_x));
            assert_matches!(bad_i_deref, Err(_));
        }
    }

    #[test]
    fn test_u32() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let i = parse_mode.parse_redis_value(redis_value!(simple:"42"));
            assert_eq!(i, Ok(42u32));

            let bad_i: Result<u32, _> = parse_mode.parse_redis_value(redis_value!(simple:"-1"));
            assert_matches!(bad_i, Err(_));
        }
    }

    /// A reply carries the same number whether the server encodes it as a
    /// number or as a string, so both encodings have to convert to the same
    /// result for every integer type.
    mod numeric_and_string_replies_agree {
        use quickcheck::quickcheck;
        use redis::{FromRedisValue, Value};

        fn string_value(s: String) -> Value {
            Value::BulkString(s.into_bytes())
        }

        macro_rules! agree_on_int {
            ($name:ident, $t:ty) => {
                quickcheck! {
                    fn $name(val: i64) -> bool {
                        let from_int = <$t>::from_redis_value(Value::Int(val));
                        let from_string =
                            <$t>::from_redis_value(string_value(val.to_string()));
                        match (from_int, from_string) {
                            (Ok(a), Ok(b)) => a == b,
                            (Err(_), Err(_)) => true,
                            _ => false,
                        }
                    }
                }
            };
        }

        agree_on_int!(u8_agrees, u8);
        agree_on_int!(i8_agrees, i8);
        agree_on_int!(u16_agrees, u16);
        agree_on_int!(i16_agrees, i16);
        agree_on_int!(u32_agrees, u32);
        agree_on_int!(i32_agrees, i32);
        agree_on_int!(u64_agrees, u64);
        agree_on_int!(i64_agrees, i64);
        agree_on_int!(u128_agrees, u128);
        agree_on_int!(i128_agrees, i128);
        agree_on_int!(usize_agrees, usize);
        agree_on_int!(isize_agrees, isize);

        macro_rules! agree_on_double {
            ($name:ident, $t:ty) => {
                quickcheck! {
                    fn $name(val: f64) -> bool {
                        let from_double = <$t>::from_redis_value(Value::Double(val));
                        // Negative zero is zero, but it writes as "-0" and
                        // `str::parse` refuses a sign on an unsigned type, so
                        // compare against the spelling of the value itself.
                        let val = if val == 0.0 { 0.0 } else { val };
                        // A whole number is written exactly by `{:.0}`, which is
                        // what a server sending it as a string would write. Every
                        // other double is spelled the way it prints, and none of
                        // those spellings parse as an integer.
                        let spelled = if val.is_finite() && val.fract() == 0.0 {
                            format!("{val:.0}")
                        } else {
                            format!("{val}")
                        };
                        let from_string = <$t>::from_redis_value(string_value(spelled));
                        match (from_double, from_string) {
                            (Ok(a), Ok(b)) => a == b,
                            (Err(_), Err(_)) => true,
                            _ => false,
                        }
                    }
                }
            };
        }

        agree_on_double!(u8_agrees_on_double, u8);
        agree_on_double!(i8_agrees_on_double, i8);
        agree_on_double!(u32_agrees_on_double, u32);
        agree_on_double!(i32_agrees_on_double, i32);
        agree_on_double!(u64_agrees_on_double, u64);
        agree_on_double!(i64_agrees_on_double, i64);
        agree_on_double!(u128_agrees_on_double, u128);
        agree_on_double!(i128_agrees_on_double, i128);
    }

    #[test]
    fn test_out_of_range_integer_reply_is_an_error() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            // `TTL` replies with `:-1` when the key has no expiry and with `:-2`
            // when it does not exist. Neither fits in an unsigned type, and used
            // to wrap around to `u64::MAX` / `u64::MAX - 1` instead of erroring.
            let bad: Result<u64, _> = parse_mode.parse_redis_value(Value::Int(-1));
            assert_matches!(bad, Err(_));
            let bad: Result<usize, _> = parse_mode.parse_redis_value(Value::Int(-2));
            assert_matches!(bad, Err(_));
            let bad: Result<u32, _> = parse_mode.parse_redis_value(Value::Int(-1));
            assert_matches!(bad, Err(_));

            // Too large for the narrower types.
            let bad: Result<u8, _> = parse_mode.parse_redis_value(Value::Int(300));
            assert_matches!(bad, Err(_));
            let bad: Result<i8, _> = parse_mode.parse_redis_value(Value::Int(128));
            assert_matches!(bad, Err(_));
            let bad: Result<i32, _> = parse_mode.parse_redis_value(Value::Int(i64::MAX));
            assert_matches!(bad, Err(_));

            // An integer reply and the equivalent string reply must agree: the
            // same command can reply with either depending on the protocol
            // version in use.
            let bad: Result<u8, _> =
                parse_mode.parse_redis_value(Value::BulkString(b"300".to_vec()));
            assert_matches!(bad, Err(_));

            // Values that do fit still convert, including the exact boundaries.
            assert_eq!(parse_mode.parse_redis_value(Value::Int(-1)), Ok(-1i64));
            assert_eq!(parse_mode.parse_redis_value(Value::Int(255)), Ok(255u8));
            assert_eq!(parse_mode.parse_redis_value(Value::Int(-128)), Ok(-128i8));
            assert_eq!(parse_mode.parse_redis_value(Value::Int(127)), Ok(127i8));
            assert_eq!(
                parse_mode.parse_redis_value(Value::Int(i64::MAX)),
                Ok(i64::MAX)
            );
            assert_eq!(
                parse_mode.parse_redis_value(Value::Int(i64::MIN)),
                Ok(i64::MIN as i128)
            );
        }
    }

    #[test]
    fn test_out_of_range_double_reply_is_an_error() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            // RESP3 replies with a double where RESP2 replies with a bulk
            // string, e.g. for `ZSCORE`. A score that does not fit used to
            // saturate to `i64::MAX` (and NaN used to become `0`) rather than
            // producing the error the string reply produces.
            let bad: Result<i64, _> = parse_mode.parse_redis_value(Value::Double(3e40));
            assert_matches!(bad, Err(_));
            let bad: Result<u64, _> = parse_mode.parse_redis_value(Value::Double(-5.0));
            assert_matches!(bad, Err(_));
            let bad: Result<i64, _> = parse_mode.parse_redis_value(Value::Double(f64::NAN));
            assert_matches!(bad, Err(_));
            let bad: Result<i64, _> = parse_mode.parse_redis_value(Value::Double(f64::INFINITY));
            assert_matches!(bad, Err(_));
            let bad: Result<i64, _> =
                parse_mode.parse_redis_value(Value::Double(f64::NEG_INFINITY));
            assert_matches!(bad, Err(_));

            // `i64::MAX as f64` rounds up to 2^63, which is out of range.
            let bad: Result<i64, _> =
                parse_mode.parse_redis_value(Value::Double(9223372036854775808.0));
            assert_matches!(bad, Err(_));

            // A fractional double is not an integer, the same way "1.9" is not
            // one for `str::parse`.
            let bad: Result<i64, _> = parse_mode.parse_redis_value(Value::Double(1.9));
            assert_matches!(bad, Err(_));
            let bad: Result<i64, _> = parse_mode.parse_redis_value(Value::Double(-1.9));
            assert_matches!(bad, Err(_));

            // Doubles that are whole numbers in range convert as before.
            assert_eq!(parse_mode.parse_redis_value(Value::Double(1.0)), Ok(1i64));
            assert_eq!(parse_mode.parse_redis_value(Value::Double(-1.0)), Ok(-1i64));
            assert_eq!(
                parse_mode.parse_redis_value(Value::Double(255.0)),
                Ok(255u8)
            );
            assert_eq!(parse_mode.parse_redis_value(Value::Double(0.0)), Ok(0u64));

            // Floating point targets are unaffected.
            assert_eq!(
                parse_mode.parse_redis_value(Value::Double(f64::INFINITY)),
                Ok(f64::INFINITY)
            );
        }
    }

    #[test]
    fn test_parse_boxed() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let simple_string_exp = "Simple string".to_string();
            let v = parse_mode.parse_redis_value(Value::SimpleString(simple_string_exp.clone()));
            assert_eq!(v, Ok(Box::new(simple_string_exp)));
        }
    }

    #[test]
    fn test_parse_arc() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let simple_string_exp = "Simple string".to_string();
            let v = parse_mode.parse_redis_value(Value::SimpleString(simple_string_exp.clone()));
            assert_eq!(v, Ok(Arc::new(simple_string_exp.clone())));

            // works with optional
            let v = parse_mode.parse_redis_value(Value::SimpleString(simple_string_exp.clone()));
            assert_eq!(v, Ok(Arc::new(Some(simple_string_exp))));
        }
    }

    #[test]
    fn test_parse_rc() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let simple_string_exp = "Simple string".to_string();
            let v = parse_mode.parse_redis_value(Value::SimpleString(simple_string_exp.clone()));
            assert_eq!(v, Ok(Rc::new(simple_string_exp.clone())));

            // works with optional
            let v = parse_mode.parse_redis_value(Value::SimpleString(simple_string_exp.clone()));
            assert_eq!(v, Ok(Rc::new(Some(simple_string_exp))));
        }
    }

    #[test]
    fn test_vec() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::Array(vec![
                Value::BulkString("1".into()),
                Value::BulkString("2".into()),
                Value::BulkString("3".into()),
            ]));
            assert_eq!(v, Ok(vec![1i32, 2, 3]));

            let content: &[u8] = b"\x01\x02\x03\x04";
            let content_vec: Vec<u8> = Vec::from(content);
            let v = parse_mode.parse_redis_value(Value::BulkString(content_vec.clone()));
            assert_eq!(v, Ok(content_vec));

            let content: &[u8] = b"1";
            let content_vec: Vec<u8> = Vec::from(content);
            let v = parse_mode.parse_redis_value(Value::BulkString(content_vec.clone()));
            assert_eq!(v, Ok(vec![b'1']));
            let v = parse_mode.parse_redis_value(Value::BulkString(content_vec));
            assert_eq!(v, Ok(vec![1_u16]));
        }
    }

    #[test]
    fn test_box_slice() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::Array(vec![
                Value::BulkString("1".into()),
                Value::BulkString("2".into()),
                Value::BulkString("3".into()),
            ]));
            assert_eq!(v, Ok(vec![1i32, 2, 3].into_boxed_slice()));

            let content: &[u8] = b"\x01\x02\x03\x04";
            let content_vec: Vec<u8> = Vec::from(content);
            let v = parse_mode.parse_redis_value(Value::BulkString(content_vec.clone()));
            assert_eq!(v, Ok(content_vec.into_boxed_slice()));

            let content: &[u8] = b"1";
            let content_vec: Vec<u8> = Vec::from(content);
            let v = parse_mode.parse_redis_value(Value::BulkString(content_vec.clone()));
            assert_eq!(v, Ok(vec![b'1'].into_boxed_slice()));
            let v = parse_mode.parse_redis_value(Value::BulkString(content_vec));
            assert_eq!(v, Ok(vec![1_u16].into_boxed_slice()));

            assert_eq!(
                Box::<[i32]>::from_redis_value_ref(&Value::BulkString("just a string".into()))
                    .unwrap_err()
                    .to_string(),
                "Incompatible type - \"Conversion to alloc::boxed::Box<[i32]> failed.\" (value was bulk-string('\"just a string\"'))",
            );
        }
    }

    #[test]
    fn test_arc_slice() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value::<Arc<[_]>>(Value::Array(vec![
                Value::BulkString("1".into()),
                Value::BulkString("2".into()),
                Value::BulkString("3".into()),
            ]));
            assert_eq!(v, Ok(Arc::from(vec![1i32, 2, 3])));

            let content: &[u8] = b"\x01\x02\x03\x04";
            let content_vec: Vec<u8> = Vec::from(content);
            let v =
                parse_mode.parse_redis_value::<Arc<[_]>>(Value::BulkString(content_vec.clone()));
            assert_eq!(v, Ok(Arc::from(content_vec)));

            let content: &[u8] = b"1";
            let content_vec: Vec<u8> = Vec::from(content);
            let v: Result<Arc<[u8]>, _> =
                parse_mode.parse_redis_value(Value::BulkString(content_vec.clone()));
            assert_eq!(v, Ok(Arc::from(vec![b'1'])));
            let v = parse_mode.parse_redis_value::<Arc<[_]>>(Value::BulkString(content_vec));
            assert_eq!(v, Ok(Arc::from(vec![1_u16])));

            assert_eq!(
                Arc::<[i32]>::from_redis_value_ref(&Value::BulkString("just a string".into()))
                    .unwrap_err()
                    .to_string(),
                // The path in `type_name`'s output varies between compiler versions.
                format!(
                    "Incompatible type - \"Conversion to {} failed.\" (value was bulk-string('\"just a string\"'))",
                    std::any::type_name::<Arc<[i32]>>()
                ),
            );
        }
    }

    #[test]
    fn test_single_bool_vec() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::BulkString("1".into()));

            assert_eq!(v, Ok(vec![true]));
        }
    }

    #[test]
    fn test_single_i32_vec() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::BulkString("1".into()));

            assert_eq!(v, Ok(vec![1i32]));
        }
    }

    #[test]
    fn test_single_u32_vec() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::BulkString("42".into()));

            assert_eq!(v, Ok(vec![42u32]));
        }
    }

    #[test]
    fn test_single_string_vec() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::BulkString("1".into()));
            assert_eq!(v, Ok(vec!["1".to_string()]));
        }
    }

    #[test]
    fn test_tuple() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::Array(vec![Value::Array(vec![
                Value::BulkString("1".into()),
                Value::BulkString("2".into()),
                Value::BulkString("3".into()),
            ])]));

            assert_eq!(v, Ok(((1i32, 2, 3,),)));
        }
    }

    #[test]
    fn test_tuple_does_not_panic_if_vec_is_wrong_size() {
        let val = Value::Array(vec![Value::Array(vec![
            Value::BulkString("1".into()),
            Value::BulkString("2".into()),
            Value::BulkString("3".into()),
        ])]);
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let err = RedisError::from(
                parse_mode
                    .parse_redis_value::<Vec<(u8, u8)>>(val.clone())
                    .unwrap_err(),
            );
            assert_eq!(err.kind(), ErrorKind::Parse);
            assert!(
                err.to_string()
                    .contains("Vector with length 1 doesn't have arity of 2"),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn test_hashmap() {
        use fnv::FnvHasher;
        use std::collections::HashMap;
        use std::hash::BuildHasherDefault;

        type Hm = HashMap<String, i32>;

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v: Result<Hm, _> = parse_mode.parse_redis_value(Value::Array(vec![
                Value::BulkString("a".into()),
                Value::BulkString("1".into()),
                Value::BulkString("b".into()),
                Value::BulkString("2".into()),
                Value::BulkString("c".into()),
                Value::BulkString("3".into()),
            ]));
            let mut e: Hm = HashMap::new();
            e.insert("a".into(), 1);
            e.insert("b".into(), 2);
            e.insert("c".into(), 3);
            assert_eq!(v, Ok(e));

            type Hasher = BuildHasherDefault<FnvHasher>;
            type HmHasher = HashMap<String, i32, Hasher>;
            let v: Result<HmHasher, _> = parse_mode.parse_redis_value(Value::Array(vec![
                Value::BulkString("a".into()),
                Value::BulkString("1".into()),
                Value::BulkString("b".into()),
                Value::BulkString("2".into()),
                Value::BulkString("c".into()),
                Value::BulkString("3".into()),
            ]));

            let fnv = Hasher::default();
            let mut e: HmHasher = HashMap::with_hasher(fnv);
            e.insert("a".into(), 1);
            e.insert("b".into(), 2);
            e.insert("c".into(), 3);
            assert_eq!(v, Ok(e));

            let v: Result<Hm, _> =
                parse_mode.parse_redis_value(Value::Array(vec![Value::BulkString("a".into())]));
            assert_matches!(v, Err(_));
        }
    }

    /// RESP3 replaces the flat `[member, score, member, score]` array RESP2 used
    /// for `ZRANGE ... WITHSCORES` (and ZPOPMIN/ZPOPMAX/ZRANDMEMBER/ZDIFF/ZUNION/
    /// ZINTER) with an array of `[member, score]` pairs. Both shapes must convert
    /// into a map type identically. `Vec<(K, V)>` already handled both.
    #[test]
    fn test_map_from_resp3_array_of_pairs() {
        type MapType = HashMap<String, f64>;

        let expected: MapType = [("a".to_string(), 1.0), ("b".to_string(), 2.5)]
            .into_iter()
            .collect();

        // RESP2: flat array.
        let resp2 = Value::Array(vec![
            Value::BulkString("a".into()),
            Value::BulkString("1".into()),
            Value::BulkString("b".into()),
            Value::BulkString("2.5".into()),
        ]);
        // RESP3: array of two-element pairs.
        let resp3 = Value::Array(vec![
            Value::Array(vec![Value::BulkString("a".into()), Value::Double(1.0)]),
            Value::Array(vec![Value::BulkString("b".into()), Value::Double(2.5)]),
        ]);

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            assert_eq!(
                parse_mode.parse_redis_value::<MapType>(resp2.clone()),
                Ok(expected.clone())
            );
            assert_eq!(
                parse_mode.parse_redis_value::<MapType>(resp3.clone()),
                Ok(expected.clone())
            );

            // `Vec<(K, V)>` accepted both shapes before and must keep doing so.
            let pairs: Vec<(String, f64)> = parse_mode.parse_redis_value(resp3.clone()).unwrap();
            assert_eq!(pairs, vec![("a".to_string(), 1.0), ("b".to_string(), 2.5)]);

            // An even-length array of pairs must not be paired up *as pairs*.
            let four = Value::Array(vec![
                Value::Array(vec![Value::BulkString("a".into()), Value::Double(1.0)]),
                Value::Array(vec![Value::BulkString("b".into()), Value::Double(2.0)]),
                Value::Array(vec![Value::BulkString("c".into()), Value::Double(3.0)]),
                Value::Array(vec![Value::BulkString("d".into()), Value::Double(4.0)]),
            ]);
            let m: MapType = parse_mode.parse_redis_value(four).unwrap();
            assert_eq!(m.len(), 4);
            assert_eq!(m["d"], 4.0);

            // An empty array is still an empty map, not a "nested pairs" array.
            let empty: MapType = parse_mode.parse_redis_value(Value::Array(vec![])).unwrap();
            assert!(empty.is_empty());

            // A flat array of non-collections keeps the old pairwise behaviour.
            let flat: HashMap<String, String> = parse_mode
                .parse_redis_value(Value::Array(vec![
                    Value::BulkString("k".into()),
                    Value::BulkString("v".into()),
                ]))
                .unwrap();
            assert_eq!(flat["k"], "v");
        }
    }

    #[cfg(feature = "hashbrown")]
    #[test]
    fn test_hashbrown_hashmap() {
        use fnv::FnvHasher;
        use hashbrown::HashMap;
        use std::hash::BuildHasherDefault;

        type Hm = HashMap<String, i32>;

        let test_arr = vec![
            Value::BulkString("a".into()),
            Value::BulkString("1".into()),
            Value::BulkString("b".into()),
            Value::BulkString("2".into()),
            Value::BulkString("c".into()),
            Value::BulkString("3".into()),
        ];
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v: Result<Hm, _> = parse_mode.parse_redis_value(Value::Array(test_arr.clone()));
            let mut e: Hm = HashMap::new();
            e.insert("a".into(), 1);
            e.insert("b".into(), 2);
            e.insert("c".into(), 3);
            assert_eq!(v, Ok(e));

            type Hasher = BuildHasherDefault<FnvHasher>;
            type HmHasher = HashMap<String, i32, Hasher>;
            let v: Result<HmHasher, _> =
                parse_mode.parse_redis_value(Value::Array(test_arr.clone()));

            let fnv = Hasher::default();
            let mut e: HmHasher = HashMap::with_hasher(fnv);
            e.insert("a".into(), 1);
            e.insert("b".into(), 2);
            e.insert("c".into(), 3);
            assert_eq!(v, Ok(e));

            let v: Result<Hm, _> =
                parse_mode.parse_redis_value(Value::Array(vec![Value::BulkString("a".into())]));
            assert_matches!(v, Err(_));
        }
    }

    #[cfg(feature = "hashbrown")]
    #[test]
    fn test_hashbrown_hashset() {
        use hashbrown::HashSet;

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v: Result<HashSet<String>, _> = parse_mode.parse_redis_value(Value::Array(vec![
                Value::BulkString("a".into()),
                Value::BulkString("b".into()),
                Value::BulkString("c".into()),
            ]));

            let mut expected = HashSet::new();
            expected.insert("a".to_string());
            expected.insert("b".to_string());
            expected.insert("c".to_string());

            assert_eq!(v, Ok(expected));

            let v: Result<HashSet<i32>, _> = parse_mode.parse_redis_value(Value::Int(42));
            assert_matches!(v, Err(_));

            let mut set = HashSet::new();
            set.insert("x".to_string());
            set.insert("y".to_string());
            set.insert("z".to_string());

            let args = set.to_redis_args();
            assert_eq!(args.len(), 3);

            let args_set: HashSet<Vec<u8>> = args.into_iter().collect();
            assert!(args_set.contains(&b"x"[..].to_vec()));
            assert!(args_set.contains(&b"y"[..].to_vec()));
            assert!(args_set.contains(&b"z"[..].to_vec()));
        }
    }

    #[test]
    fn test_bool() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let v = parse_mode.parse_redis_value(Value::BulkString("1".into()));
            assert_eq!(v, Ok(true));

            let v = parse_mode.parse_redis_value(Value::BulkString("0".into()));
            assert_eq!(v, Ok(false));

            let v = parse_mode.parse_redis_value(Value::BulkString("true".into()));
            assert_eq!(v, Ok(true));

            let v = parse_mode.parse_redis_value(Value::BulkString("false".into()));
            assert_eq!(v, Ok(false));

            let v: Result<bool, _> =
                parse_mode.parse_redis_value(Value::BulkString("garbage".into()));
            assert_matches!(v, Err(_));

            let v = parse_mode.parse_redis_value(redis_value!(simple:"1"));
            assert_eq!(v, Ok(true));

            let v = parse_mode.parse_redis_value(redis_value!(simple:"0"));
            assert_eq!(v, Ok(false));

            let v = parse_mode.parse_redis_value(redis_value!(simple:"true"));
            assert_eq!(v, Ok(true));

            let v = parse_mode.parse_redis_value(redis_value!(simple:"false"));
            assert_eq!(v, Ok(false));

            let v: Result<bool, _> = parse_mode.parse_redis_value(redis_value!(simple:"garbage"));
            assert_matches!(v, Err(_));

            let v = parse_mode.parse_redis_value(Value::Okay);
            assert_eq!(v, Ok(true));

            let v = parse_mode.parse_redis_value(Value::Nil);
            assert_eq!(v, Ok(false));

            let v = parse_mode.parse_redis_value(Value::Int(0));
            assert_eq!(v, Ok(false));

            let v = parse_mode.parse_redis_value(Value::Int(42));
            assert_eq!(v, Ok(true));
        }
    }

    #[cfg(feature = "bytes")]
    #[test]
    fn test_bytes() {
        use bytes::Bytes;

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let content: &[u8] = b"\x01\x02\x03\x04";
            let content_vec: Vec<u8> = Vec::from(content);
            let content_bytes = Bytes::from_static(content);

            let v: Result<Bytes, _> = parse_mode.parse_redis_value(Value::BulkString(content_vec));
            assert_eq!(v, Ok(content_bytes));

            let v: Result<Bytes, _> = parse_mode.parse_redis_value(redis_value!(simple:"garbage"));
            assert_matches!(v, Err(_));

            let v: Result<Bytes, _> = parse_mode.parse_redis_value(Value::Okay);
            assert_matches!(v, Err(_));

            let v: Result<Bytes, _> = parse_mode.parse_redis_value(Value::Nil);
            assert_matches!(v, Err(_));

            let v: Result<Bytes, _> = parse_mode.parse_redis_value(Value::Int(0));
            assert_matches!(v, Err(_));

            let v: Result<Bytes, _> = parse_mode.parse_redis_value(Value::Int(42));
            assert_matches!(v, Err(_));
        }
    }

    #[cfg(feature = "uuid")]
    #[test]
    fn test_uuid() {
        use std::str::FromStr;

        use uuid::Uuid;

        let uuid = Uuid::from_str("abab64b7-e265-4052-a41b-23e1e28674bf").unwrap();
        let bytes = uuid.as_bytes().to_vec();

        let v: Result<Uuid, _> = FromRedisValue::from_redis_value_ref(&Value::BulkString(bytes));
        assert_eq!(v, Ok(uuid));

        let v: Result<Uuid, _> =
            FromRedisValue::from_redis_value_ref(&redis_value!(simple:"garbage"));
        assert_matches!(v, Err(_));

        let v: Result<Uuid, _> = FromRedisValue::from_redis_value_ref(&Value::Okay);
        assert_matches!(v, Err(_));

        let v: Result<Uuid, _> = FromRedisValue::from_redis_value_ref(&Value::Nil);
        assert_matches!(v, Err(_));

        let v: Result<Uuid, _> = FromRedisValue::from_redis_value_ref(&Value::Int(0));
        assert_matches!(v, Err(_));

        let v: Result<Uuid, _> = FromRedisValue::from_redis_value_ref(&Value::Int(42));
        assert_matches!(v, Err(_));
    }

    #[test]
    fn test_cstring() {
        use std::ffi::CString;

        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let content: &[u8] = b"\x01\x02\x03\x04";
            let content_vec: Vec<u8> = Vec::from(content);

            let v: Result<CString, _> =
                parse_mode.parse_redis_value(Value::BulkString(content_vec));
            assert_eq!(v, Ok(CString::new(content).unwrap()));

            let v: Result<CString, _> =
                parse_mode.parse_redis_value(redis_value!(simple:"garbage"));
            assert_eq!(v, Ok(CString::new("garbage").unwrap()));

            let v: Result<CString, _> = parse_mode.parse_redis_value(Value::Okay);
            assert_eq!(v, Ok(CString::new("OK").unwrap()));

            let v: Result<CString, _> =
                parse_mode.parse_redis_value(redis_value!(simple:"gar\0bage"));
            assert_matches!(v, Err(_));

            let v: Result<CString, _> = parse_mode.parse_redis_value(Value::Nil);
            assert_matches!(v, Err(_));

            let v: Result<CString, _> = parse_mode.parse_redis_value(redis_value!(0));
            assert_matches!(v, Err(_));

            let v: Result<CString, _> = parse_mode.parse_redis_value(redis_value!(42));
            assert_matches!(v, Err(_));
        }
    }

    #[test]
    fn test_std_types_to_redis_args() {
        use std::collections::BTreeMap;
        use std::collections::BTreeSet;
        use std::collections::HashMap;
        use std::collections::HashSet;

        assert!(!5i32.to_redis_args().is_empty());
        assert!(!"abc".to_redis_args().is_empty());
        assert!(!"abc".to_redis_args().is_empty());
        assert!(!String::from("x").to_redis_args().is_empty());

        assert!(
            ![5, 4]
                .iter()
                .cloned()
                .collect::<HashSet<_>>()
                .to_redis_args()
                .is_empty()
        );

        assert!(
            ![5, 4]
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .to_redis_args()
                .is_empty()
        );

        // this can be used on something HMSET
        assert!(
            ![("a", 5), ("b", 6), ("C", 7)]
                .iter()
                .cloned()
                .collect::<BTreeMap<_, _>>()
                .to_redis_args()
                .is_empty()
        );

        // this can also be used on something HMSET
        assert!(
            ![("d", 8), ("e", 9), ("f", 10)]
                .iter()
                .cloned()
                .collect::<HashMap<_, _>>()
                .to_redis_args()
                .is_empty()
        );
    }

    #[test]
    #[allow(unused_allocation)]
    fn test_deref_types_to_redis_args() {
        use std::collections::BTreeMap;

        let number = 456i64;
        let expected_result = number.to_redis_args();
        assert_eq!(Arc::new(number).to_redis_args(), expected_result);
        assert_eq!(Arc::new(&number).to_redis_args(), expected_result);
        assert_eq!(Box::new(number).to_redis_args(), expected_result);
        assert_eq!(Rc::new(&number).to_redis_args(), expected_result);

        let array = vec![1, 2, 3];
        let expected_array = array.to_redis_args();
        assert_eq!(Arc::new(array.clone()).to_redis_args(), expected_array);
        assert_eq!(Arc::new(&array).to_redis_args(), expected_array);
        assert_eq!(Box::new(array.clone()).to_redis_args(), expected_array);
        assert_eq!(Rc::new(array).to_redis_args(), expected_array);

        let map = [("k1", "v1"), ("k2", "v2")]
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        let expected_map = map.to_redis_args();
        assert_eq!(Arc::new(map.clone()).to_redis_args(), expected_map);
        assert_eq!(Box::new(map.clone()).to_redis_args(), expected_map);
        assert_eq!(Rc::new(map).to_redis_args(), expected_map);
    }

    #[test]
    fn test_cow_types_to_redis_args() {
        use std::borrow::Cow;

        let s = "key".to_string();
        let expected_string = s.to_redis_args();
        assert_eq!(Cow::Borrowed(s.as_str()).to_redis_args(), expected_string);
        assert_eq!(Cow::<str>::Owned(s).to_redis_args(), expected_string);

        let array = vec![0u8, 4, 2, 3, 1];
        let expected_array = array.to_redis_args();

        assert_eq!(
            Cow::Borrowed(array.as_slice()).to_redis_args(),
            expected_array
        );
        assert_eq!(Cow::<[u8]>::Owned(array).to_redis_args(), expected_array);
    }

    #[test]
    fn test_cow_types_num_of_args_and_numeric_behavior() {
        use redis::NumericBehavior;
        use std::borrow::Cow;

        let keys = vec!["key1", "key2"];
        assert_eq!(Cow::Borrowed(keys.as_slice()).num_of_args(), 2);
        assert_eq!(Cow::<[&str]>::Owned(keys).num_of_args(), 2);

        let array = vec![0u8, 4, 2, 3, 1];
        assert_eq!(Cow::Borrowed(array.as_slice()).num_of_args(), 1);
        assert_eq!(Cow::<[u8]>::Owned(array).num_of_args(), 1);

        assert_eq!(
            Cow::Borrowed(&1.5f64).describe_numeric_behavior(),
            NumericBehavior::NumberIsFloat
        );
        assert_eq!(
            Cow::<f64>::Owned(1.5).describe_numeric_behavior(),
            NumericBehavior::NumberIsFloat
        );
    }

    #[test]
    fn test_tuple_num_of_args_counts_the_args_of_each_item() {
        let tuple = ("key1", "key2");
        assert_eq!(tuple.num_of_args(), 2);
        assert_arg_metadata(&tuple);

        let tuple = ("key1", vec!["key2", "key3"]);
        assert_eq!(tuple.num_of_args(), 3);
        assert_eq!(tuple.to_redis_args().len(), 3);
        assert_arg_metadata(&tuple);

        let tuple = (("key1", "key2"), "key3");
        assert_eq!(tuple.num_of_args(), 3);
        assert_arg_metadata(&tuple);

        let tuple = ("key1", None::<&str>);
        assert_eq!(tuple.num_of_args(), 1);
        assert_eq!(tuple.to_redis_args().len(), 1);
        assert_arg_metadata(&tuple);

        let items = vec![("field1", Some("value1")), ("field2", None)];
        assert_eq!(items.num_of_args(), 3);
        assert_eq!(items.to_redis_args().len(), 3);
    }

    fn assert_num_of_args_matches_written<T: ToRedisArgs + std::fmt::Debug>(value: &T) {
        assert_eq!(
            value.num_of_args(),
            value.to_redis_args().len(),
            "num_of_args for {value:?}"
        );
    }

    #[test]
    fn test_enum_num_of_args_matches_written_args() {
        for expiry in [
            redis::Expiry::EX(1),
            redis::Expiry::PX(1),
            redis::Expiry::EXAT(1),
            redis::Expiry::PXAT(1),
            redis::Expiry::PERSIST,
        ] {
            assert_num_of_args_matches_written(&expiry);
        }

        let copy_options = redis::CopyOptions::default();
        assert_num_of_args_matches_written(&copy_options);
        assert_num_of_args_matches_written(&copy_options.replace(true));
        assert_num_of_args_matches_written(&copy_options.db(1));
        assert_num_of_args_matches_written(&copy_options.db(1).replace(true));

        #[cfg(feature = "streams")]
        {
            use redis::streams::{
                StreamIdempotencyMode, StreamMaxlen, StreamTrimStrategy, StreamTrimmingMode,
            };
            assert_num_of_args_matches_written(&StreamMaxlen::Equals(10));
            assert_num_of_args_matches_written(&StreamMaxlen::Approx(10));
            assert_num_of_args_matches_written(&StreamTrimStrategy::maxlen(
                StreamTrimmingMode::Exact,
                10,
            ));
            assert_num_of_args_matches_written(
                &StreamTrimStrategy::minid(StreamTrimmingMode::Approx, "0-1").limit(5),
            );
            assert_num_of_args_matches_written(&StreamIdempotencyMode::Manual {
                producer_id: "p".to_string(),
                idempotent_id: "i".to_string(),
            });
            assert_num_of_args_matches_written(&StreamIdempotencyMode::Automatic {
                producer_id: "p".to_string(),
            });
        }

        #[cfg(feature = "search")]
        for sortable in [redis::search::Sortable::Yes, redis::search::Sortable::Unf] {
            assert_num_of_args_matches_written(&sortable);
        }

        #[cfg(feature = "vector-sets")]
        {
            use redis::vector_sets::{EmbeddingInput, VectorAddInput, VectorSimilaritySearchInput};
            let floats = [1.0_f32, 2.0, 3.0];
            let doubles = [1.0_f64, 2.0];
            let strings = ["1", "2", "3", "4"];
            for embedding in [
                EmbeddingInput::Float32(&floats),
                EmbeddingInput::Float64(&doubles),
                EmbeddingInput::String(&strings),
                EmbeddingInput::Float32(&[]),
            ] {
                assert_num_of_args_matches_written(&embedding);
                assert_num_of_args_matches_written(&VectorAddInput::Values(embedding.clone()));
                assert_num_of_args_matches_written(&VectorSimilaritySearchInput::Values(embedding));
            }
            assert_num_of_args_matches_written(&VectorAddInput::Fp32(&floats));
            assert_num_of_args_matches_written(&VectorSimilaritySearchInput::Fp32(&floats));
            assert_num_of_args_matches_written(&VectorSimilaritySearchInput::Element("e"));
        }
    }

    #[test]
    fn test_expire_option_none_generates_no_args() {
        use redis::ExpireOption;

        // `NONE` writes no argument, so it must not be counted as one:
        // containers that sum `num_of_args` (tuples, slices) would
        // otherwise report more arguments than are actually sent.
        assert_eq!(ExpireOption::NONE.to_redis_args().len(), 0);
        assert_eq!(ExpireOption::NONE.num_of_args(), 0);
        assert_eq!(ExpireOption::NONE.args_size(), 0);
        assert_arg_metadata(&ExpireOption::NONE);

        let tuple = ("key1", ExpireOption::NONE);
        assert_eq!(tuple.num_of_args(), 1);
        assert_eq!(tuple.to_redis_args().len(), 1);

        for option in [
            ExpireOption::NX,
            ExpireOption::XX,
            ExpireOption::GT,
            ExpireOption::LT,
        ] {
            assert_eq!(option.to_redis_args().len(), 1);
            assert_eq!(option.num_of_args(), 1);
            assert_eq!(option.args_size(), 2);
            assert_arg_metadata(&option);
        }
    }

    #[test]
    fn test_large_usize_array_to_redis_args_and_back() {
        use crate::support::encode_value;

        let mut array = [0; 1000];
        for (i, item) in array.iter_mut().enumerate() {
            *item = i;
        }

        let vec = (&array).to_redis_args();
        assert_eq!(array.len(), vec.len());

        let value = Value::Array(
            vec.iter()
                .map(|val| Value::BulkString(val.clone()))
                .collect(),
        );
        let mut encoded_input = Vec::new();
        encode_value(&value, &mut encoded_input).unwrap();

        let new_array: [usize; 1000] = FromRedisValue::from_redis_value_ref(&value).unwrap();
        assert_eq!(new_array, array);
    }

    #[test]
    fn test_large_u8_array_to_redis_args_and_back() {
        use crate::support::encode_value;

        let mut array: [u8; 1000] = [0; 1000];
        for (i, item) in array.iter_mut().enumerate() {
            *item = (i % 256) as u8;
        }

        let vec = (&array).to_redis_args();
        assert_eq!(vec.len(), 1);
        assert_eq!(array.len(), vec[0].len());

        let value = Value::Array(vec[0].iter().map(|val| Value::Int(*val as i64)).collect());
        let mut encoded_input = Vec::new();
        encode_value(&value, &mut encoded_input).unwrap();

        let new_array: [u8; 1000] = FromRedisValue::from_redis_value_ref(&value).unwrap();
        assert_eq!(new_array, array);
    }

    #[test]
    fn test_large_string_array_to_redis_args_and_back() {
        use crate::support::encode_value;

        let mut array: [String; 1000] = [(); 1000].map(|_| String::new());
        for (i, item) in array.iter_mut().enumerate() {
            *item = format!("{i}");
        }

        let vec = (&array).to_redis_args();
        assert_eq!(array.len(), vec.len());

        let value = Value::Array(
            vec.iter()
                .map(|val| Value::BulkString(val.clone()))
                .collect(),
        );
        let mut encoded_input = Vec::new();
        encode_value(&value, &mut encoded_input).unwrap();

        let new_array: [String; 1000] = FromRedisValue::from_redis_value_ref(&value).unwrap();
        assert_eq!(new_array, array);
    }

    #[test]
    fn test_0_length_usize_array_to_redis_args_and_back() {
        use crate::support::encode_value;

        let array: [usize; 0] = [0; 0];

        let vec = (&array).to_redis_args();
        assert_eq!(array.len(), vec.len());

        let value = Value::Array(
            vec.iter()
                .map(|val| Value::BulkString(val.clone()))
                .collect(),
        );
        let mut encoded_input = Vec::new();
        encode_value(&value, &mut encoded_input).unwrap();

        let new_array: [usize; 0] = FromRedisValue::from_redis_value_ref(&value).unwrap();
        assert_eq!(new_array, array);

        let new_array: [usize; 0] = FromRedisValue::from_redis_value_ref(&Value::Nil).unwrap();
        assert_eq!(new_array, array);
    }

    #[test]
    fn test_attributes() {
        use redis::parse_redis_value;
        let bytes: &[u8] = b"*3\r\n:1\r\n:2\r\n|1\r\n+ttl\r\n:3600\r\n:3\r\n";
        let val = parse_redis_value(bytes).unwrap();
        {
            // The case user doesn't expect attributes from server
            let x: Vec<i32> = redis::FromRedisValue::from_redis_value_ref(&val).unwrap();
            assert_eq!(x, vec![1, 2, 3]);
        }
        {
            // The case user wants raw value from server
            let x: Value = FromRedisValue::from_redis_value_ref(&val).unwrap();
            assert_eq!(
                x,
                redis_value!([
                    1,
                    2,
                    (Value::Attribute {
                        data: Box::new(redis_value!(3)),
                        attributes: vec![(redis_value!(simple:"ttl"), redis_value!(3600))]
                    })
                ])
            );
        }
    }

    /// Conversions drop RESP3 attributes, wherever the server put them in the reply.
    mod attributes {
        use super::RedisParseMode;
        use redis::{FromRedisValue, Value};
        use redis_test::redis_value;
        use std::collections::BTreeMap;
        use std::fmt::Debug;

        fn attribute(data: Value) -> Value {
            Value::Attribute {
                data: Box::new(data),
                attributes: vec![(redis_value!(simple:"ttl"), redis_value!(3600))],
            }
        }

        /// Wraps the value, and every value nested in it, in an attribute.
        fn wrap_all(value: Value) -> Value {
            let wrap_items = |items: Vec<Value>| items.into_iter().map(wrap_all).collect();
            attribute(match value {
                Value::Array(items) => Value::Array(wrap_items(items)),
                Value::Set(items) => Value::Set(wrap_items(items)),
                Value::Map(pairs) => Value::Map(
                    pairs
                        .into_iter()
                        .map(|(key, value)| (wrap_all(key), wrap_all(value)))
                        .collect(),
                ),
                other => other,
            })
        }

        /// Not all reply types implement `PartialEq`, so this compares their debug output.
        #[track_caller]
        fn assert_same<T: FromRedisValue + Debug>(plain: Value, wrapped: Value) {
            let expected = format!("{:?}", T::from_redis_value_ref(&plain).unwrap());
            for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
                let actual: T = parse_mode.parse_redis_value(wrapped.clone()).unwrap();
                assert_eq!(format!("{actual:?}"), expected);
            }
        }

        #[track_caller]
        fn assert_unwraps<T: FromRedisValue + Debug>(value: Value) {
            assert_same::<T>(value.clone(), attribute(value.clone()));
            assert_same::<T>(value.clone(), wrap_all(value));
        }

        #[test]
        fn server_errors() {
            let error = redis::parse_redis_value(b"-ERR broken\r\n").unwrap();
            for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
                let wrapped = attribute(error.clone());
                let result: redis::RedisResult<i32> =
                    parse_mode.parse_redis_value(wrapped.clone()).unwrap();
                assert_eq!(result.unwrap_err().detail(), Some("broken"));
                parse_mode.parse_redis_value::<()>(wrapped).unwrap_err();
            }
        }

        #[test]
        fn raw_values_keep_the_attribute() {
            let wrapped = attribute(redis_value!(1));
            for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
                let result: redis::RedisResult<Value> =
                    parse_mode.parse_redis_value(wrapped.clone()).unwrap();
                assert_eq!(result.unwrap(), wrapped);
            }
        }

        #[test]
        fn hotkeys_replies() {
            assert_unwraps::<redis::HotkeysResponse>(redis_value!([[
                "tracking-active",
                1,
                "selected-slots",
                [[0, 100], [200]],
                "by-cpu-time-us",
                ["key", 1500],
                "by-net-bytes",
                ["key", 20]
            ]]));
            assert_unwraps::<redis::HotkeysResponse>(redis_value!({
                "tracking-active": 1,
                "selected-slots": [[0, 100]]
            }));
        }

        #[cfg(feature = "acl")]
        #[test]
        fn acl_replies() {
            assert_unwraps::<redis::acl::AclInfo>(redis_value!([
                "flags",
                ["on"],
                "passwords",
                ["abc"],
                "commands",
                "+@all -get",
                "keys",
                "~*",
                "channels",
                ["&chan"],
                "selectors",
                [["commands", "+get", "keys", "~a"]]
            ]));
        }

        #[cfg(feature = "bloom")]
        #[test]
        fn bloom_replies() {
            use redis::bloom::{BloomFilterDumpChunk, BloomFilterInfoTypeResponse};

            assert_unwraps::<BloomFilterDumpChunk>(redis_value!([1, "data"]));
            assert_unwraps::<BloomFilterInfoTypeResponse>(redis_value!([7]));
            assert_unwraps::<BloomFilterInfoTypeResponse>(redis_value!({"Capacity": 7}));
            assert_unwraps::<BloomFilterInfoTypeResponse>(Value::Nil);
        }

        #[cfg(feature = "search")]
        #[test]
        fn search_replies() {
            use redis::search::AttributeInfo;

            let value = redis_value!([
                "identifier",
                "title",
                "attribute",
                "title",
                "type",
                "TEXT",
                "WEIGHT",
                "1",
                "SORTABLE",
                "NOSTEM"
            ]);
            let info = AttributeInfo::from_redis_value_ref(&value).unwrap();
            assert_eq!(info.flags, ["SORTABLE", "NOSTEM"]);
            assert_unwraps::<AttributeInfo>(value);
        }
    }

    #[test]
    fn arrays_to_tuples() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let value = redis_value!([["Hi1", "Bye1"], ["Hi2", "Bye2"]]);
            let res: Vec<(String, String)> = parse_mode.parse_redis_value(value).unwrap();

            assert_eq!(
                res,
                vec![
                    ("Hi1".to_string(), "Bye1".to_string()),
                    ("Hi2".to_string(), "Bye2".to_string()),
                ]
            );
        }
    }

    #[test]
    fn test_complex_nested_tuples() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let value = redis_value!([
                ["Hi1", "Bye1", "Hi2", "Bye2"],
                ["S1", "S2", "S3"],
                ["Hi3", "Bye3", "Hi4", "Bye4", "Hi5", "Bye5"],
                ["S4", "S5"],
                ["Hi6", "Bye6"],
                ["S6"]
            ]);
            let res: Vec<(HashMap<String, String>, Vec<String>)> =
                parse_mode.parse_redis_value(value).unwrap();

            let mut expected_map1 = HashMap::new();
            expected_map1.insert("Hi1".to_string(), "Bye1".to_string());
            expected_map1.insert("Hi2".to_string(), "Bye2".to_string());

            let mut expected_map2 = HashMap::new();
            expected_map2.insert("Hi3".to_string(), "Bye3".to_string());
            expected_map2.insert("Hi4".to_string(), "Bye4".to_string());
            expected_map2.insert("Hi5".to_string(), "Bye5".to_string());

            let mut expected_map3 = HashMap::new();
            expected_map3.insert("Hi6".to_string(), "Bye6".to_string());

            assert_eq!(
                res,
                vec![
                    (
                        expected_map1,
                        vec!["S1".to_string(), "S2".to_string(), "S3".to_string()]
                    ),
                    (expected_map2, vec!["S4".to_string(), "S5".to_string()]),
                    (expected_map3, vec!["S6".to_string()])
                ]
            );
        }
    }

    #[test]
    fn test_complex_nested_tuples_resp3() {
        for parse_mode in [RedisParseMode::Owned, RedisParseMode::Ref] {
            let value = redis_value!([
                {"Hi1": "Bye1", "Hi2": "Bye2"},
                (set:["S1", "S2", "S3"]),
                {"Hi3": "Bye3", "Hi4": "Bye4"},
                (set:["S4", "S5", "S6"])
            ]);
            let res: Vec<(HashMap<String, String>, HashSet<String>)> =
                parse_mode.parse_redis_value(value).unwrap();

            let mut expected_map1 = HashMap::new();
            expected_map1.insert("Hi1".to_string(), "Bye1".to_string());
            expected_map1.insert("Hi2".to_string(), "Bye2".to_string());
            let mut expected_set1 = HashSet::new();
            expected_set1.insert("S1".to_string());
            expected_set1.insert("S2".to_string());
            expected_set1.insert("S3".to_string());

            let mut expected_map2 = HashMap::new();
            expected_map2.insert("Hi3".to_string(), "Bye3".to_string());
            expected_map2.insert("Hi4".to_string(), "Bye4".to_string());
            let mut expected_set2 = HashSet::new();
            expected_set2.insert("S4".to_string());
            expected_set2.insert("S5".to_string());
            expected_set2.insert("S6".to_string());

            assert_eq!(
                res,
                vec![
                    (expected_map1, expected_set1),
                    (expected_map2, expected_set2)
                ]
            );
        }
    }
}
