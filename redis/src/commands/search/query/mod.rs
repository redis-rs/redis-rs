//! Types for `FT.SEARCH`.

use crate::cmd::{Arg, CmdRef};
use crate::errors::ParsingError;
use crate::types::{FromRedisValue, RedisWrite, ToRedisArgs, Value};

/// Search options that change the layout of a RESP2 reply.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct SearchOptions {
    /// Sends `NOCONTENT`.
    pub no_content: bool,
    /// Sends `WITHSCORES`.
    pub with_scores: bool,
    /// Sends `WITHPAYLOADS`.
    pub with_payloads: bool,
    /// Sends `WITHSORTKEYS`.
    pub with_sortkeys: bool,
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

/// The reply of `FT.SEARCH`.
///
/// A RESP3 reply parses from any API. A RESP2 reply parses only when it comes from `ft_search`
/// through `query`, `query_async` or a pipeline, because only these read the command's
/// arguments to learn the reply's layout. APIs that return the raw reply, such as
/// `req_command`, `send_packed_command` and `route_command`, skip that step, and so does a
/// command built with `cmd("FT.SEARCH")`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SearchReply {
    /// Placeholder: `true` if a RESP2 reply came from a command that sent `WITHPAYLOADS`,
    /// `false` for a RESP3 reply.
    pub with_payloads: bool,
}

const WITH_PAYLOADS: &str = "with_payloads";

/// Rewrites a RESP2 `FT.SEARCH` reply into a map, so that [`SearchReply`] can parse it without
/// the command's arguments.
pub(crate) fn search_reply_hook(cmd: &CmdRef<'_>, reply: Value) -> Value {
    match reply {
        Value::Array(_) => {
            // Skip the command name, the index name and the query, which a user can set to
            // any string.
            let with_payloads = cmd.args_iter().skip(3).any(
                |arg| matches!(arg, Arg::Simple(arg) if arg.eq_ignore_ascii_case(b"WITHPAYLOADS")),
            );
            Value::Map(vec![(
                Value::SimpleString(WITH_PAYLOADS.to_string()),
                Value::Boolean(with_payloads),
            )])
        }
        reply => reply,
    }
}

impl FromRedisValue for SearchReply {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        match v {
            Value::Map(items) => {
                let with_payloads = items
                    .into_iter()
                    .find_map(|(key, value)| match (key, value) {
                        (Value::SimpleString(key), Value::Boolean(with_payloads))
                            if key == WITH_PAYLOADS =>
                        {
                            Some(with_payloads)
                        }
                        _ => None,
                    });
                Ok(Self {
                    with_payloads: with_payloads.unwrap_or(false),
                })
            }
            // The layout of a RESP2 reply depends on the command's arguments, and a guess can
            // read a score as a document id. Only `search_reply_hook` can rewrite it.
            Value::Array(_) => Err(
                "Cannot parse a RESP2 FT.SEARCH reply that did not come from \
                 `ft_search` through `query`, `query_async` or a pipeline. A pipeline reply \
                 parses into a tuple or a `Vec`, not into one `SearchReply`."
                    .into(),
            ),
            v => crate::errors::invalid_type_error!(v, "Not an FT.SEARCH reply"),
        }
    }
}
