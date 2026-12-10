//! Types for `FT.SEARCH`.

use crate::errors::ParsingError;
pub use crate::types::SearchOptions;
use crate::types::{FromRedisValue, ParsingOptions, RedisWrite, ToRedisArgs, Value};

/// The reply of `FT.SEARCH`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SearchReply {
    /// Placeholder: a copy of `SearchOptions::with_payloads` for a RESP2
    /// reply, `false` for a RESP3 reply.
    pub foo: bool,
}

impl SearchReply {
    fn parse(v: Value, options: Option<&SearchOptions>) -> Result<Self, ParsingError> {
        match (v, options) {
            // A RESP3 reply names each field, so the parser does not need the
            // options to know what a value is.
            (Value::Map(_), _) => Ok(Self { foo: false }),
            (Value::Array(_), Some(options)) => Ok(Self {
                foo: options.with_payloads,
            }),
            // The layout of a RESP2 reply depends on the options, and a guess
            // can read a score as a document id.
            (Value::Array(_), None) => Err(
                "Cannot parse a RESP2 FT.SEARCH reply without the options of the command".into(),
            ),
            (v, _) => crate::errors::invalid_type_error!(v, "Not an FT.SEARCH reply"),
        }
    }
}

impl FromRedisValue for SearchReply {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        Self::parse(v, None)
    }

    fn from_redis_value_with_options(
        v: Value,
        options: &ParsingOptions,
    ) -> Result<Self, ParsingError> {
        match options {
            ParsingOptions::Search(options) => Self::parse(v, Some(options)),
            _ => Self::parse(v, None),
        }
    }
}

impl ToRedisArgs for SearchOptions {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        if self.no_content {
            out.write_arg(b"NOCONTENT");
        }
        if self.with_scores {
            out.write_arg(b"WITHSCORES");
        }
        if self.with_payloads {
            out.write_arg(b"WITHPAYLOADS");
        }
        if self.with_sortkeys {
            out.write_arg(b"WITHSORTKEYS");
        }
    }
}
