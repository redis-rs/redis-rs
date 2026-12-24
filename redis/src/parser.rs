use std::{
    io::{self, Read},
    str,
};

use crate::errors::{ParsingError, RedisError, Repr, ServerError, ServerErrorKind};
use crate::types::{PushKind, RedisResult, Str, Value, VerbatimFormat};

use bytes::Bytes;

use combine::{
    ParseError, Parser as _, any,
    error::StreamError,
    opaque,
    parser::{
        byte::{crlf, take_until_bytes},
        combinator::{AnySendSyncPartialState, any_send_sync_partial_state},
        range::{recognize, take},
    },
    stream::{
        PointerOffset, RangeStream, StreamErrorFor,
        decoder::{self, Decoder},
    },
    unexpected_any,
};

const MAX_RECURSE_DEPTH: usize = 100;

/// The detail of the `ERR` reply to `SELECT` with an index the server doesn't have. Redis and
/// Valkey use the same text.
const DB_INDEX_OUT_OF_RANGE: &str = "DB index is out of range";

fn err_parser(line: &str) -> ServerError {
    let mut pieces = line.splitn(2, ' ');
    let code = pieces.next().unwrap();
    let detail = pieces.next();
    let kind = match code {
        "ERR" if detail.is_some_and(|detail| detail.starts_with(DB_INDEX_OUT_OF_RANGE)) => {
            ServerErrorKind::DbIndexOutOfRange
        }
        "ERR" => ServerErrorKind::ResponseError,
        "EXECABORT" => ServerErrorKind::ExecAbort,
        "LOADING" => ServerErrorKind::BusyLoading,
        "NOSCRIPT" => ServerErrorKind::NoScript,
        "MOVED" => ServerErrorKind::Moved,
        "ASK" => ServerErrorKind::Ask,
        "TRYAGAIN" => ServerErrorKind::TryAgain,
        "CLUSTERDOWN" => ServerErrorKind::ClusterDown,
        "CROSSSLOT" => ServerErrorKind::CrossSlot,
        "MASTERDOWN" => ServerErrorKind::MasterDown,
        "READONLY" => ServerErrorKind::ReadOnly,
        "NOTBUSY" => ServerErrorKind::NotBusy,
        "NOSUB" => ServerErrorKind::NoSub,
        "NOPERM" => ServerErrorKind::NoPerm,
        code => {
            return ServerError(Repr::Extension {
                code: code.into(),
                detail: detail.map(|str| str.into()),
            });
        }
    };
    let detail = detail.map(|str| str.into());
    ServerError(Repr::Known { kind, detail })
}

fn get_push_kind(kind: Str) -> PushKind {
    match kind.as_str() {
        "invalidate" => PushKind::Invalidate,
        "message" => PushKind::Message,
        "pmessage" => PushKind::PMessage,
        "smessage" => PushKind::SMessage,
        "unsubscribe" => PushKind::Unsubscribe,
        "punsubscribe" => PushKind::PUnsubscribe,
        "sunsubscribe" => PushKind::SUnsubscribe,
        "subscribe" => PushKind::Subscribe,
        "psubscribe" => PushKind::PSubscribe,
        "ssubscribe" => PushKind::SSubscribe,
        _ => PushKind::Other(kind.into()),
    }
}

// ---------------------------------------------------------------------------
// Fast path for complete replies.
//
// The `combine` grammar below can suspend in the middle of a value and resume
// once more bytes arrive. That machinery has a large per-reply cost, which is
// wasted whenever the whole reply is already buffered - the common case.
//
// `fast_parse_value` decodes one complete RESP value straight from a byte
// slice. It returns `Some((value, consumed))` only when it produced exactly
// the value `combine` would have produced. For anything else - incomplete
// input, malformed input, or input `combine` would reject - it returns `None`
// and the caller falls back to `combine`, which stays the only producer of
// parse errors.

/// Payloads shorter than this are copied even out of a frozen buffer.
///
/// A slice costs an atomic increment when it's made and a decrement when it's
/// dropped, and keeps the whole buffer alive. Copying a short payload is
/// cheaper than that, and the copy holds on to nothing else.
const MIN_SLICED_LEN: usize = 1024;

/// Aggregates whose payloads add up to less than this aren't frozen, nor are
/// buffers shorter than this.
///
/// Freezing and dropping the frame cost another pair of atomic operations,
/// which only pays off when they're shared by enough sliced bytes.
const MIN_FROZEN_LEN: usize = 4 * 1024;

/// Replies that are a single payload shorter than this aren't frozen.
///
/// Unlike an aggregate's, such a payload is the only one sliced out of the
/// buffer. If it's kept, the buffer can't be reused: the next read needs a new
/// one, and the start of the next reply is copied there. For pipelined replies
/// that cost about as much as copying the payload, unless it's this long.
const MIN_FROZEN_BLOB_LEN: usize = 16 * 1024;

/// The buffer the fast path decodes, and where the payloads of the values it
/// builds come from.
///
/// When the buffer is frozen, long payloads are reference-counted slices of
/// it. Other payloads are copied out of it.
struct Source<'a> {
    buf: &'a [u8],
    frame: Option<&'a Bytes>,
}

impl<'a> Source<'a> {
    fn copied(buf: &'a [u8]) -> Self {
        Self { buf, frame: None }
    }

    fn frozen(frame: &'a Bytes) -> Self {
        Self {
            buf: frame,
            frame: Some(frame),
        }
    }

    /// The payload `bytes`, which must be a part of `self.buf`.
    #[inline]
    fn bytes(&self, bytes: &[u8]) -> Bytes {
        match self.frame {
            Some(frame) if bytes.len() >= MIN_SLICED_LEN => slice(frame, bytes),
            _ => copy(bytes),
        }
    }

    /// The payload `text`, which must be a part of `self.buf`.
    #[inline]
    fn str(&self, text: &str) -> Str {
        match self.frame {
            Some(frame) if text.len() >= MIN_SLICED_LEN => slice_str(frame, text),
            _ => text.into(),
        }
    }
}

// Slicing is kept out of the decoding functions, which are measurably faster
// when they're small.
#[inline(never)]
fn slice(frame: &Bytes, bytes: &[u8]) -> Bytes {
    frame.slice_ref(bytes)
}

#[inline(never)]
fn slice_str(frame: &Bytes, text: &str) -> Str {
    // SAFETY: `slice_ref` returns a view of the very bytes of `text`, which is
    // a `str`, so they're valid UTF-8.
    unsafe { Str::from_utf8_unchecked(frame.slice_ref(text.as_bytes())) }
}

/// Copies `bytes`. This is a little faster than `Bytes::copy_from_slice`.
#[inline]
fn copy(bytes: &[u8]) -> Bytes {
    Box::<[u8]>::from(bytes).into()
}

/// Finds the first `\r\n` at or after `pos`, returning the index of its `\r`.
#[inline]
fn find_crlf(buf: &[u8], pos: usize) -> Option<usize> {
    let mut from = pos;
    loop {
        let cr = from + buf.get(from..)?.iter().position(|&b| b == b'\r')?;
        if *buf.get(cr + 1)? == b'\n' {
            return Some(cr);
        }
        from = cr + 1;
    }
}

/// Reads a `\r\n`-terminated UTF-8 line starting at `pos`. Returns the line
/// without its terminator, and the position just after the terminator.
#[inline]
fn fast_line(buf: &[u8], pos: usize) -> Option<(&str, usize)> {
    let cr = find_crlf(buf, pos)?;
    let line = str::from_utf8(&buf[pos..cr]).ok()?;
    Some((line, cr + 2))
}

/// Reads an integer line, with the same leniency as `combine`'s `int()`.
#[inline]
fn fast_int(buf: &[u8], pos: usize) -> Option<(i64, usize)> {
    // Nearly all integers are lengths and counters: a few plain digits. Read those directly,
    // and leave signs, whitespace and anything that might overflow to `parse`.
    const MAX_DIGITS: usize = 18;
    let mut n = 0;
    for (i, &b) in buf.get(pos..)?.iter().take(MAX_DIGITS + 1).enumerate() {
        match b {
            b'0'..=b'9' if i < MAX_DIGITS => n = n * 10 + i64::from(b - b'0'),
            b'\r' if i > 0 && buf.get(pos + i + 1) == Some(&b'\n') => {
                return Some((n, pos + i + 2));
            }
            _ => break,
        }
    }

    let (line, pos) = fast_line(buf, pos)?;
    Some((line.trim().parse().ok()?, pos))
}

/// Reads a `len`-byte payload starting at `pos`, followed by `\r\n`.
#[inline]
fn fast_payload(buf: &[u8], pos: usize, len: usize) -> Option<(&[u8], usize)> {
    let end = pos.checked_add(len)?;
    let payload = buf.get(pos..end)?;
    if buf.get(end..end.checked_add(2)?)? != b"\r\n" {
        return None;
    }
    Some((payload, end + 2))
}

/// What follows the length line of a blob or aggregate header.
enum Header {
    /// Nothing: the header is the whole value (`Nil`, or an empty push).
    Done,
    /// A payload of this many bytes, then `\r\n`.
    Payload(usize),
    /// This many child values.
    Children(usize),
}

/// Interprets the length `len` of a `marker` header the way `combine` does.
/// `None` means the fast path declines, either because `combine` rejects the
/// header or because the length doesn't fit in a `usize` (possible on 32-bit
/// targets).
///
/// Negative lengths mean `Nil` for `$`, `*` and `~`, and an empty push for
/// `>` (as does `0`). The spec only uses `-1` for null, but the two parsers
/// must agree on every input. The decoder and the codec's scan both use this,
/// so they can't disagree on what a header means.
#[inline]
fn header(marker: u8, len: i64) -> Option<Header> {
    let header = match (marker, usize::try_from(len)) {
        (b'$', Ok(len)) | (b'=' | b'!', Ok(len)) => Header::Payload(len),
        // `Err` is a negative length, or one too large for a `usize`.
        (b'$' | b'*' | b'~' | b'>', Err(_)) if len < 0 => Header::Done,
        (b'>', Ok(0)) => Header::Done,
        (b'*' | b'~' | b'>', Ok(len)) => Header::Children(len),
        (b'%', Ok(len)) => Header::Children(len.checked_mul(2)?),
        (b'|', Ok(len)) => Header::Children(len.checked_mul(2)?.checked_add(1)?),
        _ => return None,
    };
    Some(header)
}

/// Reads `len` consecutive values starting at `pos`.
///
/// `budget` is how many more elements may be reserved up front, across the
/// whole value being decoded.
fn fast_values<F: FnOnce(Vec<Value>) -> Option<Value>>(
    src: &Source<'_>,
    pos: usize,
    len: usize,
    depth: usize,
    budget: &mut usize,
    build: F,
) -> Option<(Value, usize)> {
    let buf = src.buf;
    // The shortest encoded value is 3 bytes (e.g. `_\r\n`), so if fewer than
    // `3 * len` bytes are buffered the aggregate can't be complete. Checking
    // this first avoids decoding a prefix only to throw it away.
    if len > buf.len().saturating_sub(pos) / 3 {
        return None;
    }
    // Nested aggregates each pass that check against the same bytes, so
    // reserving `len` at every level could add up to far more than the
    // buffer can hold: 100 levels of `*349000` in 1 MiB would reserve 1.9 GB.
    // A complete value never has more than `buf.len() / 3` elements in total,
    // so with that as the overall budget, valid replies still get exact
    // capacity and the reservation stays bounded by the buffer's size.
    //
    // The reservation is `capacity * size_of::<Value>()` bytes, so a hostile
    // header can transiently reserve a constant factor (the size of a `Value`
    // per 3 buffered bytes) more than the buffer's size, never more.
    let capacity = len.min(*budget);
    *budget -= capacity;
    let mut values = Vec::with_capacity(capacity);
    let mut pos = pos;
    for _ in 0..len {
        let (value, next) = fast_parse_at(src, pos, depth, budget)?;
        values.push(value);
        pos = next;
    }
    Some((build(values)?, pos))
}

fn into_pairs(values: Vec<Value>) -> Vec<(Value, Value)> {
    let mut it = values.into_iter();
    let mut pairs = Vec::with_capacity(it.len() / 2);
    while let (Some(k), Some(v)) = (it.next(), it.next()) {
        pairs.push((k, v));
    }
    pairs
}

fn verbatim_format(format: &str) -> VerbatimFormat {
    match format {
        "txt" => VerbatimFormat::Text,
        "mkd" => VerbatimFormat::Markdown,
        x => VerbatimFormat::Unknown(x.to_string()),
    }
}

fn fast_verbatim(src: &Source<'_>, payload: &[u8]) -> Option<Value> {
    let (format, text) = match str::from_utf8(payload) {
        Ok(payload) => {
            let (format, text) = payload.split_once(':')?;
            (verbatim_format(format), src.str(text))
        }
        // Invalid UTF-8 is replaced, as `combine` does.
        Err(_) => {
            let payload = String::from_utf8_lossy(payload);
            let (format, text) = payload.split_once(':')?;
            (verbatim_format(format), text.into())
        }
    };
    Some(Value::VerbatimString { format, text })
}

/// Parses one value starting at `pos`, returning it and the position after
/// it. `depth` follows the `combine` grammar's recursion count, so values
/// nested too deeply are left to `combine` to reject. See `fast_values` for
/// `budget`.
fn fast_parse_at(
    src: &Source<'_>,
    pos: usize,
    depth: usize,
    budget: &mut usize,
) -> Option<(Value, usize)> {
    if depth > MAX_RECURSE_DEPTH {
        return None;
    }
    let buf = src.buf;
    let marker = *buf.get(pos)?;
    let pos = pos + 1;
    // Arms are ordered roughly by how often each type shows up in replies.
    let parsed = match marker {
        b'$' => {
            let (len, pos) = fast_int(buf, pos)?;
            let Header::Payload(len) = header(b'$', len)? else {
                return Some((Value::Nil, pos));
            };
            let (payload, pos) = fast_payload(buf, pos, len)?;
            (Value::BulkString(src.bytes(payload)), pos)
        }
        b'*' => {
            let (len, pos) = fast_int(buf, pos)?;
            let Header::Children(len) = header(b'*', len)? else {
                return Some((Value::Nil, pos));
            };
            // A tail call, which builds the value straight in the result.
            return fast_values(src, pos, len, depth + 1, budget, |v| Some(Value::Array(v)));
        }
        b':' => {
            let (n, pos) = fast_int(buf, pos)?;
            (Value::Int(n), pos)
        }
        b'+' => {
            let (line, pos) = fast_line(buf, pos)?;
            let value = if line == "OK" {
                Value::Okay
            } else {
                Value::SimpleString(src.str(line))
            };
            (value, pos)
        }
        b'-' => {
            let (line, pos) = fast_line(buf, pos)?;
            (Value::ServerError(err_parser(line)), pos)
        }
        b'_' => {
            let (_, pos) = fast_line(buf, pos)?;
            (Value::Nil, pos)
        }
        _ => return fast_parse_resp3(src, marker, pos, depth, budget),
    };
    Some(parsed)
}

/// The less common types. Kept out of `fast_parse_at`, since a smaller hot
/// function measurably speeds up the common replies.
#[inline(never)]
fn fast_parse_resp3(
    src: &Source<'_>,
    marker: u8,
    pos: usize,
    depth: usize,
    budget: &mut usize,
) -> Option<(Value, usize)> {
    let buf = src.buf;
    let parsed = match marker {
        b'%' | b'~' | b'>' | b'|' => {
            let (len, pos) = fast_int(buf, pos)?;
            let len = match header(marker, len)? {
                Header::Children(len) => len,
                Header::Done if marker == b'~' => return Some((Value::Nil, pos)),
                Header::Done if marker == b'>' => {
                    let empty = Value::Push {
                        kind: PushKind::Other(String::new()),
                        data: vec![],
                    };
                    return Some((empty, pos));
                }
                // Unreachable: `header` gives neither of these for `%` or `|`.
                Header::Done | Header::Payload(_) => return None,
            };
            let build = move |mut values: Vec<Value>| {
                Some(match marker {
                    b'%' => Value::Map(into_pairs(values)),
                    b'~' => Value::Set(values),
                    b'>' => {
                        let mut values = values.into_iter();
                        // Never `None`: a push with no elements is `Done` above.
                        let kind = match values.next()? {
                            Value::BulkString(kind) => Str::from_utf8(kind).ok()?,
                            Value::SimpleString(kind) => kind,
                            _ => return None,
                        };
                        Value::Push {
                            kind: get_push_kind(kind),
                            data: values.collect(),
                        }
                    }
                    _ => {
                        // Never `None`: an attribute has `2 * len + 1` elements,
                        // the last of which is the value it applies to.
                        let data = Box::new(values.pop()?);
                        Value::Attribute {
                            data,
                            attributes: into_pairs(values),
                        }
                    }
                })
            };
            return fast_values(src, pos, len, depth + 1, budget, build);
        }
        b',' => {
            let (line, pos) = fast_line(buf, pos)?;
            (Value::Double(line.trim().parse().ok()?), pos)
        }
        b'#' => {
            let (line, pos) = fast_line(buf, pos)?;
            let value = match line {
                "t" => true,
                "f" => false,
                _ => return None,
            };
            (Value::Boolean(value), pos)
        }
        b'(' => {
            let (line, pos) = fast_line(buf, pos)?;
            #[cfg(feature = "num-bigint")]
            let number = num_bigint::BigInt::parse_bytes(line.as_bytes(), 10)?;
            #[cfg(not(feature = "num-bigint"))]
            let number = src.bytes(line.as_bytes());
            (Value::BigNumber(number), pos)
        }
        b'=' | b'!' => {
            let (len, pos) = fast_int(buf, pos)?;
            let Header::Payload(len) = header(marker, len)? else {
                return None;
            };
            let (payload, pos) = fast_payload(buf, pos, len)?;
            let value = if marker == b'=' {
                fast_verbatim(src, payload)?
            } else {
                Value::ServerError(err_parser(&String::from_utf8_lossy(payload)))
            };
            (value, pos)
        }
        _ => return None,
    };
    Some(parsed)
}

/// Decodes one complete value from the start of `src`. See the note above.
#[inline]
fn fast_parse_value(src: &Source<'_>) -> Option<(Value, usize)> {
    // `combine`'s recursion count starts at 1.
    fast_parse_at(src, 0, 1, &mut (src.buf.len() / 3))
}

/// How much of the buffer to freeze before decoding the value at its start.
/// See `freeze_plan`.
#[derive(Debug, PartialEq)]
enum Freeze {
    /// Nothing: payloads are copied.
    No,
    /// Everything buffered, once there's this much: the value ends there.
    /// Freezing everything lets the replies after it share the frame.
    Until(usize),
    /// Everything buffered, since where the value ends isn't known.
    All,
}

/// Decides whether to decode the value at the start of `buf` out of a frozen
/// buffer, so that its payloads can be sliced instead of copied.
///
/// Freezing isn't free. Sharing the buffer costs a pair of atomic operations,
/// and while any value shares it, the buffer can't be reused: if the values
/// are kept, the next read needs a new buffer. It only pays off when enough
/// bytes are sliced, so the buffer is frozen only if at least
/// `MIN_FROZEN_LEN` bytes are buffered, and the value is either:
///
/// - a payload of at least `MIN_FROZEN_BLOB_LEN` bytes,
/// - or an aggregate whose first payload is at least `MIN_SLICED_LEN` bytes
///   long, and whose payloads add up to at least `MIN_FROZEN_LEN` bytes if
///   they're all as long as the first one.
///
/// The first payload is looked for in the first few levels of aggregates. It
/// can be the second element of an aggregate if the first one is short or
/// nil, like a map's key, or a key missing from an `MGET`.
#[inline(always)]
fn freeze_plan(buf: &[u8]) -> Freeze {
    // A payload of `MIN_FROZEN_BLOB_LEN` bytes has a length of 5 digits or
    // more, and so does a buffer holding all of it. This keeps pipelines of
    // shorter payloads off `peek_payload`.
    if buf.len() < MIN_FROZEN_LEN {
        return Freeze::No;
    }
    if let [b'$' | b'=', len @ ..] = buf
        && (buf.len() < MIN_FROZEN_BLOB_LEN
            || !matches!(
                len,
                [
                    b'0'..=b'9',
                    b'0'..=b'9',
                    b'0'..=b'9',
                    b'0'..=b'9',
                    b'0'..=b'9',
                    ..
                ]
            ))
    {
        return Freeze::No;
    }
    peek_payload(buf).unwrap_or(Freeze::No)
}

#[inline(never)]
fn peek_payload(buf: &[u8]) -> Option<Freeze> {
    const MAX_PEEK_DEPTH: usize = 3;
    let mut pos = 0;
    // How many payloads the value holds, assuming that every aggregate on the
    // way to the first payload holds only aggregates like the first one.
    let mut count = 1usize;
    for depth in 0..=MAX_PEEK_DEPTH {
        if depth > 0 {
            pos = skip_short_element(buf, pos).unwrap_or(pos);
        }
        let marker = *buf.get(pos)?;
        // Nil and empty values have nothing to slice.
        if !buf.get(pos + 1)?.is_ascii_digit() {
            return None;
        }
        let (len, start) = fast_int(buf, pos + 1)?;
        let len = usize::try_from(len).ok()?;
        match marker {
            b'$' | b'=' if depth == 0 => {
                return (len >= MIN_FROZEN_BLOB_LEN)
                    .then(|| Freeze::Until(start.saturating_add(len).saturating_add(2)));
            }
            b'$' | b'=' => {
                return (len >= MIN_SLICED_LEN && len.saturating_mul(count) >= MIN_FROZEN_LEN)
                    .then_some(Freeze::All);
            }
            b'*' | b'%' | b'~' | b'>' | b'|' => {
                count = count.saturating_mul(len);
                pos = start;
            }
            _ => return None,
        }
    }
    None
}

/// If the element at `pos` is a nil or a blob shorter than `MIN_SLICED_LEN`,
/// returns the position after it.
#[inline]
fn skip_short_element(buf: &[u8], pos: usize) -> Option<usize> {
    match *buf.get(pos)? {
        b'_' => fast_line(buf, pos + 1).map(|(_, next)| next),
        b'$' if buf.get(pos + 1) == Some(&b'-') => fast_line(buf, pos + 1).map(|(_, next)| next),
        b'$' => {
            let (len, start) = fast_int(buf, pos + 1)?;
            let len = usize::try_from(len)
                .ok()
                .filter(|&len| len < MIN_SLICED_LEN)?;
            fast_payload(buf, start, len).map(|(_, next)| next)
        }
        _ => None,
    }
}

/// Checks that a single-line value (`+ - : _ , # (`) starting at `pos` is one
/// the fast path accepts, returning the position after it. Unlike
/// `fast_parse_at`, it builds no value, except for big numbers.
#[cfg(feature = "aio")]
fn skip_line_value(buf: &[u8], pos: usize) -> Option<usize> {
    match *buf.get(pos)? {
        b'+' | b'-' | b'_' => fast_line(buf, pos + 1).map(|(_, next)| next),
        b':' => fast_int(buf, pos + 1).map(|(_, next)| next),
        b',' | b'#' | b'(' => {
            fast_parse_at(&Source::copied(buf), pos, 1, &mut 0).map(|(_, next)| next)
        }
        _ => None,
    }
}

fn value<'a, I>(
    count: Option<usize>,
) -> impl combine::Parser<I, Output = Value, PartialState = AnySendSyncPartialState>
where
    I: RangeStream<Token = u8, Range = &'a [u8]>,
    I::Error: combine::ParseError<u8, &'a [u8], I::Position>,
{
    let count = count.unwrap_or(1);

    opaque!(any_send_sync_partial_state(
        any()
            .then_partial(move |&mut b| {
                if count > MAX_RECURSE_DEPTH {
                    combine::unexpected_any("Maximum recursion depth exceeded").left()
                } else {
                    combine::value(b).right()
                }
            })
            .then_partial(move |&mut b| {
                let line = || {
                    recognize(take_until_bytes(&b"\r\n"[..]).with(take(2).map(|_| ()))).and_then(
                        |line: &[u8]| {
                            str::from_utf8(&line[..line.len() - 2])
                                .map_err(StreamErrorFor::<I>::other)
                        },
                    )
                };

                let simple_string = || {
                    line().map(|line| {
                        if line == "OK" {
                            Value::Okay
                        } else {
                            Value::SimpleString(line.into())
                        }
                    })
                };

                let int = || {
                    line().and_then(|line| {
                        line.trim().parse::<i64>().map_err(|_| {
                            StreamErrorFor::<I>::message_static_message(
                                "Expected integer, got garbage",
                            )
                        })
                    })
                };

                let bulk_string = || {
                    int().then_partial(move |size| {
                        if *size < 0 {
                            combine::produce(|| Value::Nil).left()
                        } else {
                            take(*size as usize)
                                .map(|bs: &[u8]| Value::BulkString(copy(bs)))
                                .skip(crlf())
                                .right()
                        }
                    })
                };
                let blob = || {
                    // Reject here, not with `unexpected_any` in `then_partial`:
                    // that is a peek error, which at end of input is reported
                    // as unexpected EOF (and buffered as incomplete by the
                    // async codec) instead of a parse error.
                    int()
                        .and_then(|size| {
                            if size < 0 {
                                Err(StreamErrorFor::<I>::message_static_message(
                                    "Blob length must not be negative",
                                ))
                            } else {
                                Ok(size)
                            }
                        })
                        .then_partial(move |size| {
                            take(*size as usize)
                                .map(|bs: &[u8]| String::from_utf8_lossy(bs).to_string())
                                .skip(crlf())
                        })
                };

                let array = || {
                    int().then_partial(move |&mut length| {
                        if length < 0 {
                            combine::produce(|| Value::Nil).left()
                        } else {
                            let length = length as usize;
                            combine::count_min_max(length, length, value(Some(count + 1)))
                                .map(Value::Array)
                                .right()
                        }
                    })
                };

                let error = || line().map(err_parser);
                let map = || {
                    int().then_partial(move |&mut kv_length| {
                        match (kv_length as usize).checked_mul(2) {
                            Some(length) => {
                                combine::count_min_max(length, length, value(Some(count + 1)))
                                    .map(move |result: Vec<Value>| {
                                        let mut it = result.into_iter();
                                        let mut x = vec![];
                                        for _ in 0..kv_length {
                                            if let (Some(k), Some(v)) = (it.next(), it.next()) {
                                                x.push((k, v));
                                            }
                                        }
                                        Value::Map(x)
                                    })
                                    .left()
                            }
                            None => {
                                unexpected_any("Attribute key-value length is too large").right()
                            }
                        }
                    })
                };
                let attribute = || {
                    int().then_partial(move |&mut kv_length| {
                        match (kv_length as usize).checked_mul(2) {
                            Some(length) => {
                                // + 1 is for data!
                                let length = length + 1;
                                combine::count_min_max(length, length, value(Some(count + 1)))
                                    .map(move |result: Vec<Value>| {
                                        let mut it = result.into_iter();
                                        let mut attributes = vec![];
                                        for _ in 0..kv_length {
                                            if let (Some(k), Some(v)) = (it.next(), it.next()) {
                                                attributes.push((k, v));
                                            }
                                        }
                                        Value::Attribute {
                                            data: Box::new(it.next().unwrap()),
                                            attributes,
                                        }
                                    })
                                    .left()
                            }
                            None => {
                                unexpected_any("Attribute key-value length is too large").right()
                            }
                        }
                    })
                };
                let set = || {
                    int().then_partial(move |&mut length| {
                        if length < 0 {
                            combine::produce(|| Value::Nil).left()
                        } else {
                            let length = length as usize;
                            combine::count_min_max(length, length, value(Some(count + 1)))
                                .map(Value::Set)
                                .right()
                        }
                    })
                };
                let push = || {
                    int().then_partial(move |&mut length| {
                        if length <= 0 {
                            combine::produce(|| Value::Push {
                                kind: PushKind::Other(String::new()),
                                data: vec![],
                            })
                            .left()
                        } else {
                            let length = length as usize;
                            combine::count_min_max(length, length, value(Some(count + 1)))
                                .and_then(|result: Vec<Value>| {
                                    let mut it = result.into_iter();
                                    let first = it.next().unwrap_or(Value::Nil);
                                    if let Value::BulkString(kind) = first {
                                        let push_kind = Str::from_utf8(kind)
                                            .map_err(StreamErrorFor::<I>::other)?;
                                        Ok(Value::Push {
                                            kind: get_push_kind(push_kind),
                                            data: it.collect(),
                                        })
                                    } else if let Value::SimpleString(kind) = first {
                                        Ok(Value::Push {
                                            kind: get_push_kind(kind),
                                            data: it.collect(),
                                        })
                                    } else {
                                        Err(StreamErrorFor::<I>::message_static_message(
                                            "parse error when decoding push",
                                        ))
                                    }
                                })
                                .right()
                        }
                    })
                };
                let null = || line().map(|_| Value::Nil);
                let double = || {
                    line().and_then(|line| {
                        line.trim()
                            .parse::<f64>()
                            .map_err(StreamErrorFor::<I>::other)
                    })
                };
                let boolean = || {
                    line().and_then(|line: &str| match line {
                        "t" => Ok(true),
                        "f" => Ok(false),
                        _ => Err(StreamErrorFor::<I>::message_static_message(
                            "Expected boolean, got garbage",
                        )),
                    })
                };
                let blob_error = || blob().map(|line| err_parser(&line));
                let verbatim = || {
                    blob().and_then(|line| {
                        if let Some((format, text)) = line.split_once(':') {
                            Ok(Value::VerbatimString {
                                format: verbatim_format(format),
                                text: text.into(),
                            })
                        } else {
                            Err(StreamErrorFor::<I>::message_static_message(
                                "parse error when decoding verbatim string",
                            ))
                        }
                    })
                };
                let big_number = || {
                    line().and_then(|line| {
                        #[cfg(not(feature = "num-bigint"))]
                        return Ok::<_, StreamErrorFor<I>>(Value::BigNumber(
                            Bytes::copy_from_slice(line.as_bytes()),
                        ));
                        #[cfg(feature = "num-bigint")]
                        num_bigint::BigInt::parse_bytes(line.as_bytes(), 10)
                            .ok_or_else(|| {
                                StreamErrorFor::<I>::message_static_message(
                                    "Expected bigint, got garbage",
                                )
                            })
                            .map(Value::BigNumber)
                    })
                };
                combine::dispatch!(b;
                    b'+' => simple_string(),
                    b':' => int().map(Value::Int),
                    b'$' => bulk_string(),
                    b'*' => array(),
                    b'%' => map(),
                    b'|' => attribute(),
                    b'~' => set(),
                    b'-' => error().map(Value::ServerError),
                    b'_' => null(),
                    b',' => double().map(Value::Double),
                    b'#' => boolean().map(Value::Boolean),
                    b'!' => blob_error().map(Value::ServerError),
                    b'=' => verbatim(),
                    b'(' => big_number(),
                    b'>' => push(),
                    b => combine::unexpected_any(combine::error::Token(b))
                )
            })
    ))
}

// a macro is needed because of lifetime shenanigans with `decoder`.
macro_rules! to_redis_err {
    ($err: expr, $decoder: expr) => {
        match $err {
            decoder::Error::Io { error, .. } => error.into(),
            decoder::Error::Parse(err) => {
                if err.is_unexpected_end_of_input() {
                    RedisError::from(io::Error::from(io::ErrorKind::UnexpectedEof))
                } else {
                    let err = err
                        .map_range(|range| format!("{range:?}"))
                        .map_position(|pos| pos.translate_position($decoder.buffer()))
                        .to_string();
                    RedisError::from(ParsingError::from(err))
                }
            }
        }
    };
}

#[cfg(feature = "aio")]
mod aio_support {
    use super::*;

    use bytes::{Buf, BytesMut};
    use tokio::io::AsyncRead;
    use tokio_util::codec::{Decoder, Encoder};

    /// Decodes Redis replies out of an async byte stream.
    ///
    /// Harness-visible through the `doc(hidden)` re-export in `lib.rs`, for
    /// the codec microbenchmarks and the differential fuzz targets in
    /// `afl/parser`, which also use `ValueCodec::combine_only`.
    ///
    /// Long payloads are sliced out of the read buffer instead of copied (see
    /// `freeze_plan`). To do that, the codec freezes the reply, or for an
    /// aggregate everything buffered, into `frame` and decodes the replies in
    /// it from there. A frozen buffer can't take more bytes, so a reply that
    /// isn't complete is moved back to the read buffer, which then collects
    /// the rest of it.
    #[derive(Default)]
    pub struct ValueCodec {
        state: AnySendSyncPartialState,
        pub(super) mode: Mode,
        // Never use the fast path. See `combine_only`.
        combine_only: bool,
        // Bytes that were frozen out of the read buffer and not decoded yet.
        // They come before the bytes left in the read buffer. Only ever
        // non-empty in `Mode::Fast`.
        frame: Bytes,
        // Whether a frame was split off the read buffer since the codec last
        // asked for more bytes. See `need_more`.
        split: bool,
    }

    /// The least spare capacity to give the read buffer before waiting for
    /// more bytes, after a frame was split off it. See `ValueCodec::need_more`.
    pub(super) const MIN_READ_CAPACITY: usize = 4 * 1024;

    /// The most room `ValueCodec` makes in the read buffer for the rest of an
    /// incomplete payload, ahead of its bytes arriving. Longer payloads grow
    /// the buffer as they arrive.
    const MAX_RESERVED_LEN: usize = 16 * 1024 * 1024;

    /// A new read buffer holding `a` and then `b`, with room for a read.
    fn joined(a: &[u8], b: &[u8]) -> BytesMut {
        let mut joined = BytesMut::with_capacity(a.len() + b.len() + MIN_READ_CAPACITY);
        joined.extend_from_slice(a);
        joined.extend_from_slice(b);
        joined
    }

    /// Which decoder the next reply goes to.
    #[derive(Debug, Default)]
    pub(super) enum Mode {
        /// The buffer starts at a reply boundary: try the fast path.
        #[default]
        Fast,
        /// An incomplete reply is buffered. The fast path decodes it once
        /// the scan finds its end.
        Scanning(Scan),
        /// `combine` holds state from an incomplete reply, and the buffer
        /// starts in the middle of it, so `combine` must finish it.
        Combine,
    }

    /// The outcome of scanning a buffer for the end of a reply.
    #[derive(Debug, PartialEq)]
    pub(super) enum ScanResult {
        /// The buffer holds the whole reply.
        Complete,
        /// The reply so far is well formed, but more bytes are needed.
        Incomplete,
        /// The reply is malformed, or uses something the scan doesn't
        /// handle. It's left to `combine`.
        Unsure,
    }

    /// Finds where an incomplete reply ends without decoding it, so it can be
    /// decoded once, by the fast path, after all of it has arrived.
    ///
    /// Without this, an incomplete reply is decoded by the fast path, which
    /// fails and throws that work away, and then by `combine`. For large
    /// aggregates this made fragmented replies slower than with `combine`
    /// alone. The scan resumes from where the previous read left off, so each
    /// byte is scanned once. It builds no values, except big numbers.
    ///
    /// The scan only decides *when* to try the fast path. If it gets
    /// anything wrong, the fast path declines and `combine` decodes the
    /// reply from its start, since no bytes are consumed while scanning.
    ///
    /// The scan can report an error later than `combine` alone would. An
    /// element is only checked once it's complete: for `$5\r\nhelloX`,
    /// `combine` fails at `X`, but the scan waits for the two bytes after the
    /// payload. The error is the same, it may just come one or more reads
    /// later, and at EOF the codec hands over to `combine`. The fuzz tests
    /// compare results, not when errors happen.
    #[derive(Debug, Default)]
    pub(super) struct Scan {
        // Start of the first element not yet scanned.
        pos: usize,
        // Where to resume looking for the `\r\n` ending the line at `pos`.
        line_searched: usize,
        // How many more elements each open aggregate needs, innermost last.
        pending: Vec<usize>,
        // Where the reply ends, if it's a payload and its header was scanned.
        // Otherwise 0.
        payload_end: usize,
    }

    impl Scan {
        /// If the reply is a payload long enough to be sliced, makes room in
        /// `bytes` for the rest of it at once, and at least `MIN_READ_CAPACITY`
        /// bytes. The
        /// buffer it's sliced out of is then not much longer than the reply,
        /// and the start of the reply is copied once at most, as the buffer
        /// grows. Lengths are untrusted, so for a payload that needs more than
        /// `MAX_RESERVED_LEN` bytes, the buffer grows as the bytes arrive.
        fn reserve_payload(&self, bytes: &mut BytesMut) {
            if self.payload_end > MIN_FROZEN_BLOB_LEN {
                let rest = self.payload_end.saturating_sub(bytes.len());
                // Growing copies the buffer, so make room for a whole read, and
                // `need_more` doesn't grow it again.
                if rest <= MAX_RESERVED_LEN && bytes.capacity() - bytes.len() < rest {
                    bytes.reserve(rest.max(MIN_READ_CAPACITY));
                }
            }
        }

        pub(super) fn resume(&mut self, buf: &[u8]) -> ScanResult {
            loop {
                let pos = self.pos;
                let Some(&marker) = buf.get(pos) else {
                    return ScanResult::Incomplete;
                };
                // The depth `fast_parse_at` would see for this element.
                let depth = self.pending.len() + 1;
                if depth > MAX_RECURSE_DEPTH {
                    return ScanResult::Unsure;
                }
                // Reject an unknown type byte right away, as `combine` does,
                // instead of buffering until a `\r\n` shows up (or forever).
                if !matches!(
                    marker,
                    b'+' | b'-'
                        | b':'
                        | b'$'
                        | b'*'
                        | b'_'
                        | b'%'
                        | b'~'
                        | b','
                        | b'#'
                        | b'!'
                        | b'='
                        | b'('
                        | b'>'
                        | b'|'
                ) {
                    return ScanResult::Unsure;
                }
                // Each element starts with a line. Search only the bytes that
                // arrived since the last read, so a long line arriving over
                // many reads is scanned once. The final byte is searched
                // again, since it may be the `\r` of a split `\r\n`.
                let Some(cr) = find_crlf(buf, self.line_searched.max(pos + 1)) else {
                    self.line_searched = buf.len() - 1;
                    return ScanResult::Incomplete;
                };
                let (next, children) = if matches!(
                    marker,
                    b'$' | b'=' | b'!' | b'*' | b'~' | b'>' | b'%' | b'|'
                ) {
                    let Some(len) = str::from_utf8(&buf[pos + 1..cr])
                        .ok()
                        .and_then(|line| line.trim().parse().ok())
                    else {
                        return ScanResult::Unsure;
                    };
                    let start = cr + 2;
                    match header(marker, len) {
                        Some(Header::Done) => (start, 0),
                        Some(Header::Children(children)) => (start, children),
                        Some(Header::Payload(len)) => {
                            let Some(end) = start.checked_add(len).and_then(|e| e.checked_add(2))
                            else {
                                return ScanResult::Unsure;
                            };
                            if buf.len() < end {
                                if self.pending.is_empty() {
                                    self.payload_end = end;
                                }
                                return ScanResult::Incomplete;
                            }
                            if &buf[end - 2..end] != b"\r\n" {
                                return ScanResult::Unsure;
                            }
                            (end, 0)
                        }
                        None => return ScanResult::Unsure,
                    }
                } else {
                    match skip_line_value(buf, pos) {
                        Some(next) => (next, 0),
                        None => return ScanResult::Unsure,
                    }
                };
                self.pos = next;
                self.line_searched = 0;
                if children > 0 {
                    self.pending.push(children);
                    continue;
                }
                // An element is complete, which may complete its parents.
                loop {
                    let Some(left) = self.pending.last_mut() else {
                        return ScanResult::Complete;
                    };
                    *left -= 1;
                    if *left > 0 {
                        break;
                    }
                    self.pending.pop();
                }
            }
        }
    }

    impl ValueCodec {
        /// A codec that decodes everything with `combine`, as the reference
        /// for differential fuzzing of the fast path.
        #[doc(hidden)]
        pub fn combine_only() -> Self {
            Self {
                combine_only: true,
                ..Self::default()
            }
        }

        fn decode_stream(&mut self, bytes: &mut BytesMut, eof: bool) -> RedisResult<Option<Value>> {
            if !self.frame.is_empty() {
                if let Some((value, consumed)) = fast_parse_value(&Source::frozen(&self.frame)) {
                    self.frame.advance(consumed);
                    if self.frame.is_empty() {
                        // An empty frame still shares the read buffer's
                        // allocation, which then can't be reused.
                        self.frame = Bytes::new();
                    }
                    return Ok(Some(value));
                }
                // The frame ends with an incomplete reply, or one that only
                // `combine` decodes.
                self.unfreeze(bytes);
                return self.decode_after_fast_path(bytes, eof);
            }
            match &mut self.mode {
                Mode::Combine => {}
                _ if self.combine_only => {}
                Mode::Fast => {
                    // `Framed` calls `decode` again after draining the buffer.
                    // Don't hand an empty buffer to `combine`, which would
                    // switch to `Mode::Combine` and push the next reply off
                    // the fast path.
                    if bytes.is_empty() {
                        return Ok(self.need_more(bytes, eof));
                    }
                    match freeze_plan(bytes) {
                        Freeze::No => {}
                        // Wait for the rest of the reply without freezing.
                        Freeze::Until(end) if end > bytes.len() => {
                            return self.decode_after_fast_path(bytes, eof);
                        }
                        Freeze::Until(end) => {
                            // Only this reply: the next one is frozen if it's
                            // as long.
                            self.frame = bytes.split_to(end).freeze();
                            self.split = true;
                            return self.decode_stream(bytes, eof);
                        }
                        Freeze::All => {
                            // The aggregate's end isn't known, so freeze
                            // everything: replies after it are decoded from
                            // the frame too.
                            self.frame = bytes.split().freeze();
                            self.split = true;
                            return self.decode_stream(bytes, eof);
                        }
                    }
                    if let Some((value, consumed)) = fast_parse_value(&Source::copied(bytes)) {
                        bytes.advance(consumed);
                        return Ok(Some(value));
                    }
                    return self.decode_after_fast_path(bytes, eof);
                }
                Mode::Scanning(_) if eof => {
                    // `combine` alone would already have consumed the buffered
                    // bytes, before seeing EOF. Do the same, so that EOF in
                    // the middle of a reply is handled the same way.
                    self.mode = Mode::Fast;
                    if let Some(value) = self.decode_combine(bytes, false)? {
                        return Ok(Some(value));
                    }
                }
                Mode::Scanning(scan) => match scan.resume(bytes) {
                    ScanResult::Incomplete => {
                        scan.reserve_payload(bytes);
                        return Ok(self.need_more(bytes, eof));
                    }
                    ScanResult::Complete => {
                        let len = scan.pos;
                        self.mode = Mode::Fast;
                        if freeze_plan(bytes) != Freeze::No {
                            // Only this reply: the bytes after it may be the
                            // start of an incomplete one.
                            self.frame = bytes.split_to(len).freeze();
                            self.split = true;
                            return self.decode_stream(bytes, eof);
                        }
                        if let Some((value, consumed)) = fast_parse_value(&Source::copied(bytes)) {
                            bytes.advance(consumed);
                            return Ok(Some(value));
                        }
                    }
                    ScanResult::Unsure => self.mode = Mode::Fast,
                },
            }
            self.decode_combine(bytes, eof)
        }

        /// Decodes a reply that the fast path declined, because it's
        /// incomplete, or only `combine` decodes it.
        fn decode_after_fast_path(
            &mut self,
            bytes: &mut BytesMut,
            eof: bool,
        ) -> RedisResult<Option<Value>> {
            if !eof {
                let mut scan = Scan::default();
                if scan.resume(bytes) == ScanResult::Incomplete {
                    scan.reserve_payload(bytes);
                    self.mode = Mode::Scanning(scan);
                    return Ok(self.need_more(bytes, eof));
                }
            }
            self.decode_combine(bytes, eof)
        }

        /// Moves the frame back to the front of the read buffer.
        ///
        /// This happens at most once per reply, when it didn't arrive in one
        /// read: the bytes it still needs are collected in the read buffer,
        /// which isn't frozen again until the scan finds the end of the reply.
        #[cold]
        fn unfreeze(&mut self, bytes: &mut BytesMut) {
            let frame = std::mem::take(&mut self.frame);
            if bytes.is_empty() {
                // Let go of the buffer's spare capacity first. Then, unless a
                // decoded value still shares it, the frame's allocation becomes
                // the read buffer again, without a copy, spare capacity
                // included. Otherwise it's copied to a new buffer with room
                // for a read, so `need_more` doesn't grow it again.
                *bytes = BytesMut::new();
                match frame.try_into_mut() {
                    Ok(frame) => *bytes = frame,
                    Err(frame) => *bytes = joined(&frame, &[]),
                }
            } else {
                *bytes = joined(&frame, bytes);
            }
        }

        /// Returns `None`, for the caller to read more bytes into `bytes`.
        ///
        /// `Framed` only reserves a single byte before reading, so the next
        /// read takes as much as the buffer's spare capacity. Splitting a
        /// frame off the buffer may leave it with too little room for a
        /// sensible read. Otherwise the buffer is left as it is, since
        /// reserving can move the bytes in it.
        fn need_more(&mut self, bytes: &mut BytesMut, eof: bool) -> Option<Value> {
            if std::mem::take(&mut self.split)
                && !eof
                && bytes.capacity() - bytes.len() < MIN_READ_CAPACITY
            {
                bytes.reserve(MIN_READ_CAPACITY);
            }
            None
        }

        fn decode_combine(
            &mut self,
            bytes: &mut BytesMut,
            eof: bool,
        ) -> RedisResult<Option<Value>> {
            let (opt, removed_len) = {
                let buffer = &bytes[..];
                let mut stream =
                    combine::easy::Stream(combine::stream::MaybePartialStream(buffer, !eof));
                match combine::stream::decode_tokio(value(None), &mut stream, &mut self.state) {
                    Ok(x) => x,
                    Err(err) => {
                        // Parse errors close the connection, so nothing will be
                        // resumed after this.
                        self.mode = Mode::Fast;
                        let err = err
                            .map_position(|pos| pos.translate_position(buffer))
                            .map_range(|range| format!("{range:?}"))
                            .to_string();
                        return Err(RedisError::from(ParsingError::from(err)));
                    }
                }
            };

            bytes.advance(removed_len);
            match opt {
                Some(result) => {
                    self.mode = Mode::Fast;
                    Ok(Some(result))
                }
                None => {
                    self.mode = Mode::Combine;
                    Ok(self.need_more(bytes, eof))
                }
            }
        }
    }

    /// Commands of at least this many bytes replace an empty write buffer instead of being copied
    /// into it. Smaller commands are copied, which keeps the buffer's allocation for batching the
    /// commands that follow. This is `Framed`'s default backpressure boundary, so by default a
    /// command that replaced the buffer is flushed before another one is encoded.
    const MIN_LEN_TO_REUSE: usize = 8 * 1024;

    impl Encoder<Vec<u8>> for ValueCodec {
        type Error = RedisError;
        fn encode(&mut self, item: Vec<u8>, dst: &mut BytesMut) -> Result<(), Self::Error> {
            if dst.is_empty() && item.len() >= MIN_LEN_TO_REUSE {
                // This takes over the allocation of `item`, without copying it.
                *dst = Bytes::from(item).into();
            } else {
                dst.extend_from_slice(&item);
            }
            Ok(())
        }
    }

    impl Decoder for ValueCodec {
        type Item = Value;
        type Error = RedisError;

        fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            self.decode_stream(src, false)
        }

        fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            self.decode_stream(buf, true)
        }
    }

    /// Parses a redis value asynchronously.
    pub async fn parse_redis_value_async<R>(
        decoder: &mut combine::stream::Decoder<AnySendSyncPartialState, PointerOffset<[u8]>>,
        read: &mut R,
    ) -> RedisResult<Value>
    where
        R: AsyncRead + std::marker::Unpin,
    {
        let result = combine::decode_tokio!(*decoder, *read, value(None), |input, _| {
            combine::stream::easy::Stream::from(input)
        });
        match result {
            Err(err) => Err(to_redis_err!(err, decoder)),
            Ok(result) => Ok(result),
        }
    }
}

#[cfg(feature = "aio")]
#[cfg_attr(docsrs, doc(cfg(feature = "aio")))]
pub use self::aio_support::*;

/// The internal redis response parser.
pub struct Parser {
    decoder: Decoder<AnySendSyncPartialState, PointerOffset<[u8]>>,
}

impl Default for Parser {
    fn default() -> Self {
        Self::new()
    }
}

/// The parser can be used to parse redis responses into values.  Generally
/// you normally do not use this directly as it's already done for you by
/// the client but in some more complex situations it might be useful to be
/// able to parse the redis responses.
impl Parser {
    /// Creates a new parser that parses the data behind the reader.  More
    /// than one value can be behind the reader in which case the parser can
    /// be invoked multiple times.  In other words: the stream does not have
    /// to be terminated.
    pub fn new() -> Self {
        Self {
            decoder: Decoder::new(),
        }
    }

    // public api

    /// Parses synchronously into a single value from the reader.
    pub fn parse_value<T: Read>(&mut self, mut reader: T) -> RedisResult<Value> {
        let mut decoder = &mut self.decoder;
        let result = combine::decode!(decoder, reader, value(None), |input, _| {
            combine::stream::easy::Stream::from(input)
        });
        match result {
            Err(err) => Err(to_redis_err!(err, decoder)),
            Ok(result) => Ok(result),
        }
    }
}

/// Parses bytes into a redis value.
///
/// This is the most straightforward way to parse something into a low
/// level redis value instead of having to use a whole parser.
pub fn parse_redis_value(bytes: &[u8]) -> RedisResult<Value> {
    // Copy the value once, instead of every payload in it.
    let parsed = match freeze_plan(bytes) {
        Freeze::No => fast_parse_value(&Source::copied(bytes)),
        Freeze::Until(end) => match bytes.get(..end) {
            Some(value) => fast_parse_value(&Source::frozen(&Bytes::copy_from_slice(value))),
            // Incomplete: `combine` reports it.
            None => None,
        },
        Freeze::All => fast_parse_value(&Source::frozen(&Bytes::copy_from_slice(bytes))),
    };
    if let Some((value, _consumed)) = parsed {
        return Ok(value);
    }
    let mut parser = Parser::new();
    parser.parse_value(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::ErrorKind;
    use std::assert_matches;

    /// RESP-shaped random input for differential testing. Half of the inputs
    /// are encodings of valid value trees of every type, possibly truncated or
    /// with one corrupted byte. The other half are short sequences of type
    /// markers followed by plausible or random line contents.
    #[derive(Clone, Debug)]
    struct RespishBytes(Vec<u8>);

    fn arbitrary_frame(g: &mut quickcheck::Gen, out: &mut Vec<u8>, depth: usize) {
        use quickcheck::Arbitrary;
        let blob = |out: &mut Vec<u8>, marker: u8, data: &[u8]| {
            out.push(marker);
            out.extend_from_slice(format!("{}\r\n", data.len()).as_bytes());
            out.extend_from_slice(data);
            out.extend_from_slice(b"\r\n");
        };
        let word = |g: &mut quickcheck::Gen| -> &'static [u8] {
            g.choose(&[
                &b"OK"[..],
                b"x",
                b"",
                b"invalidate",
                b"message",
                b"txt:a",
                b"ERR e",
            ])
            .unwrap()
        };
        let kind = u8::arbitrary(g) % if depth == 0 { 10 } else { 15 };
        match kind {
            0 => blob(out, b'$', word(g)),
            1 => blob(out, b'$', &Vec::<u8>::arbitrary(g)),
            2 => out.extend_from_slice(format!(":{}\r\n", i64::arbitrary(g)).as_bytes()),
            3 => {
                out.push(b'+');
                out.extend_from_slice(word(g));
                out.extend_from_slice(b"\r\n");
            }
            4 => out.extend_from_slice(b"-ERR boom\r\n"),
            5 => out.extend_from_slice(g.choose(&[&b"_\r\n"[..], b"$-1\r\n", b"*-1\r\n"]).unwrap()),
            6 => out.extend_from_slice(format!(",{}\r\n", f64::arbitrary(g)).as_bytes()),
            7 => out.extend_from_slice(g.choose(&[&b"#t\r\n"[..], b"#f\r\n"]).unwrap()),
            8 => out.extend_from_slice(format!("({}\r\n", i128::arbitrary(g)).as_bytes()),
            9 => blob(out, *g.choose(b"=!").unwrap(), word(g)),
            _ => {
                let marker = *g.choose(b"*%~>|").unwrap();
                let len = usize::arbitrary(g) % 4;
                let children = match marker {
                    b'%' => len * 2,
                    b'|' => len * 2 + 1,
                    _ => len,
                };
                out.extend_from_slice(format!("{}{len}\r\n", marker as char).as_bytes());
                for _ in 0..children {
                    arbitrary_frame(g, out, depth - 1);
                }
            }
        }
    }

    impl quickcheck::Arbitrary for RespishBytes {
        fn arbitrary(g: &mut quickcheck::Gen) -> Self {
            const MARKERS: &[u8] = b"+-:$*_%~,#!=(>|";
            const BODIES: &[&[u8]] = &[
                b"-1",
                b"0",
                b"1",
                b"2",
                b"3",
                b"5",
                b"t",
                b"f",
                b"OK",
                b"txt:a",
                b"1.5",
                b"invalidate",
                b"\xff",
            ];
            let mut out = Vec::new();
            if bool::arbitrary(g) {
                arbitrary_frame(g, &mut out, 3);
                match u8::arbitrary(g) % 4 {
                    0 => out.truncate(usize::arbitrary(g) % (out.len() + 1)),
                    1 => {
                        let i = usize::arbitrary(g) % out.len();
                        out[i] = u8::arbitrary(g);
                    }
                    _ => {}
                }
                return Self(out);
            }
            for _ in 0..(usize::arbitrary(g) % 8) + 1 {
                out.push(*g.choose(MARKERS).unwrap());
                if bool::arbitrary(g) {
                    out.extend_from_slice(g.choose(BODIES).unwrap());
                } else {
                    for _ in 0..(usize::arbitrary(g) % 6) {
                        out.push(u8::arbitrary(g));
                    }
                }
                if u8::arbitrary(g) % 8 != 0 {
                    out.extend_from_slice(b"\r\n");
                }
            }
            Self(out)
        }
    }

    #[cfg(feature = "aio")]
    #[test]
    fn test_encode_reuses_only_large_commands_in_an_empty_buffer() {
        use tokio_util::codec::Encoder;

        let mut codec = ValueCodec::default();
        let large = vec![b'x'; 8 * 1024];
        let small = vec![b'y'; 8 * 1024 - 1];

        let mut dst = bytes::BytesMut::new();
        let item = large.clone();
        let allocation = item.as_ptr();
        codec.encode(item, &mut dst).unwrap();
        assert_eq!(dst.as_ptr(), allocation);
        assert_eq!(dst, large);

        // Commands are appended to a buffer that isn't empty, whatever their size.
        codec.encode(small.clone(), &mut dst).unwrap();
        codec.encode(large.clone(), &mut dst).unwrap();
        assert_eq!(dst, [&large[..], &small, &large].concat());

        let mut dst = bytes::BytesMut::with_capacity(16 * 1024);
        let allocation = dst.as_ptr();
        codec.encode(small.clone(), &mut dst).unwrap();
        assert_eq!(dst.as_ptr(), allocation);
        assert_eq!(dst, small);
    }

    #[test]
    fn test_err_parser_recognizes_db_index_out_of_range() {
        let err = err_parser("ERR DB index is out of range");
        assert_eq!(err.kind(), Some(ServerErrorKind::DbIndexOutOfRange));
        assert_eq!(err.code(), "ERR");
        assert_eq!(err.details(), Some("DB index is out of range"));

        // Other `ERR` replies stay generic response errors.
        let err = err_parser("ERR value is not an integer or out of range");
        assert_eq!(err.kind(), Some(ServerErrorKind::ResponseError));
        let err = err_parser("ERR");
        assert_eq!(err.kind(), Some(ServerErrorKind::ResponseError));
    }

    #[test]
    fn test_fast_int_agrees_with_parse() {
        for line in [
            "0",
            "7",
            "007",
            "-1",
            "+5",
            " 12 ",
            "",
            "-",
            "1a",
            "1 2",
            "999999999999999999",
            "1000000000000000000",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775808",
            "00000000000000000000001",
            "1\r2",
            "\r1",
        ] {
            let input = format!("{line}\r\nrest");
            let expected = line.trim().parse().ok().map(|n: i64| (n, line.len() + 2));
            assert_eq!(fast_int(input.as_bytes(), 0), expected, "{line:?}");
            // The terminator is incomplete.
            for end in 0..line.len() + 2 {
                assert_eq!(fast_int(&input.as_bytes()[..end], 0), None, "{line:?}");
            }
        }
    }

    fn assert_same_as_combine(input: &[u8]) {
        let fast = parse_redis_value(input);
        let combine = Parser::new().parse_value(input);
        match (&fast, &combine) {
            // Compare `Debug` output too, since `NaN != NaN`.
            (Ok(a), Ok(b)) => assert!(
                a == b || format!("{a:?}") == format!("{b:?}"),
                "values differ for {input:?}: {a:?} vs {b:?}"
            ),
            (Err(_), Err(_)) => {}
            _ => panic!("{input:?}: parse_redis_value {fast:?}, combine {combine:?}"),
        }
    }

    #[test]
    fn fast_path_never_diverges_from_combine_fuzz() {
        fn prop(input: RespishBytes) -> bool {
            assert_same_as_combine(&input.0);
            true
        }
        quickcheck::QuickCheck::new()
            .tests(100_000)
            .max_tests(100_000)
            .quickcheck(prop as fn(RespishBytes) -> bool);
    }

    #[test]
    fn fast_path_matches_combine() {
        let handled: &[&[u8]] = &[
            b"+OK\r\n",
            b"+hello world\r\n",
            b"+\r\n",
            b"-ERR bad\r\n",
            b"-MOVED 1234 127.0.0.1:6379\r\n",
            b":12345\r\n",
            b":-9\r\n",
            b": 7 \r\n",
            b"$5\r\nhello\r\n",
            b"$5\r\nhe\r\no\r\n",
            b"$0\r\n\r\n",
            b"$-1\r\n",
            b"$-2\r\n",
            b"_\r\n",
            b"*3\r\n$3\r\nfoo\r\n:1\r\n+OK\r\n",
            b"*-1\r\n",
            b"*0\r\n",
            b"*2\r\n*1\r\n:1\r\n$1\r\na\r\n",
            b"%1\r\n+a\r\n:1\r\n",
            b"%0\r\n",
            b"~2\r\n:1\r\n:2\r\n",
            b"~-1\r\n",
            b",3.14\r\n",
            b",inf\r\n",
            b"#t\r\n",
            b"#f\r\n",
            b"(12345\r\n",
            b">2\r\n$7\r\nmessage\r\n$1\r\nx\r\n",
            b">2\r\n+invalidate\r\n*1\r\n$1\r\nk\r\n",
            b">0\r\n",
            b">-1\r\n",
            b"=9\r\ntxt:hello\r\n",
            b"=9\r\nmkd:hello\r\n",
            b"=9\r\nxyz:hello\r\n",
            b"!9\r\nERR hello\r\n",
            b"|1\r\n+key\r\n+value\r\n:5\r\n",
            b"+OK\r\n+trailing\r\n",
        ];
        for input in handled {
            assert!(
                fast_parse_value(&Source::copied(input)).is_some(),
                "fast path should handle {input:?}"
            );
            assert_same_as_combine(input);
        }

        let declined: &[&[u8]] = &[
            // Incomplete.
            b"",
            b"$5\r\nhel",
            b"$5\r\nhello\r",
            b"*2\r\n:1\r\n",
            b"*1000000\r\n:1\r\n",
            b"+OK\r",
            b":12",
            // Not valid UTF-8 where `combine` requires it.
            b"_\xff\r\n",
            b"+\xff\r\n",
            b":\xff\r\n",
            b"-\xff\r\n",
            b"$\xff\r\n",
            b"*\xff\r\n",
            b",\xff\r\n",
            b"(\xff\r\n",
            // Malformed.
            b"$3\r\nhello\r\n",
            b":abc\r\n",
            b"#x\r\n",
            b",abc\r\n",
            b"=5\r\nhello\r\n",
            b"=-1\r\n",
            b"!-1\r\n",
            b"%-1\r\n",
            b"|-1\r\n",
            b">1\r\n:1\r\n",
            b">1\r\n+OK\r\n",
            b">1\r\n$1\r\n\xff\r\n",
            b"?\r\n",
        ];
        for input in declined {
            assert!(
                fast_parse_value(&Source::copied(input)).is_none(),
                "fast path should decline {input:?}"
            );
            assert_same_as_combine(input);
        }
    }

    #[test]
    fn fast_path_recursion_limit_matches_combine() {
        for depth in [
            MAX_RECURSE_DEPTH - 1,
            MAX_RECURSE_DEPTH,
            MAX_RECURSE_DEPTH + 1,
        ] {
            let mut input = b"*1\r\n".repeat(depth);
            input.extend_from_slice(b":1\r\n");
            assert_eq!(
                fast_parse_value(&Source::copied(&input)).is_some(),
                depth < MAX_RECURSE_DEPTH,
                "depth {depth}"
            );
            assert_same_as_combine(&input);
        }
    }

    /// Decodes a stream split at every possible chunk size, so that each frame
    /// is decoded by the fast path, by `combine` resuming across reads, or by a
    /// mix of both.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_fast_path_and_partial_interleave() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let wire: &[u8] =
            b"$5\r\nhello\r\n+OK\r\n:42\r\n*2\r\n:1\r\n:2\r\n_\r\n$-1\r\n-ERR boom\r\n\
            %1\r\n+k\r\n,1.5\r\n>2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n";
        let expected = vec![
            Value::BulkString(b"hello".to_vec().into()),
            Value::Okay,
            Value::Int(42),
            Value::Array(vec![Value::Int(1), Value::Int(2)]),
            Value::Nil,
            Value::Nil,
            Value::ServerError(err_parser("ERR boom")),
            Value::Map(vec![(Value::SimpleString("k".into()), Value::Double(1.5))]),
            Value::Push {
                kind: PushKind::Invalidate,
                data: vec![Value::Array(vec![Value::BulkString(b"k".to_vec().into())])],
            },
        ];

        for chunk in 1..=wire.len() {
            let mut codec = ValueCodec::default();
            let mut buf = BytesMut::new();
            let mut got = Vec::new();
            for piece in wire.chunks(chunk) {
                buf.extend_from_slice(piece);
                while let Some(v) = codec.decode(&mut buf).unwrap() {
                    got.push(v);
                }
            }
            while let Some(v) = codec.decode_eof(&mut buf).unwrap() {
                got.push(v);
            }
            assert_eq!(
                got, expected,
                "decoded sequence mismatch at chunk size {chunk}"
            );
            assert!(buf.is_empty(), "stranded bytes at chunk size {chunk}");
        }
    }

    /// `Framed` calls `decode` once more after the buffer is drained. That
    /// call mustn't take the codec off the fast path for the next reply.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_stays_on_fast_path_after_draining() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::from(&b"+OK\r\n"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), Some(Value::Okay));
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert_matches!(codec.mode, Mode::Fast);

        // An incomplete reply is scanned until it completes, then decoded by
        // the fast path.
        buf.extend_from_slice(b"$5\r\nhel");
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert_matches!(codec.mode, Mode::Scanning(_));
        buf.extend_from_slice(b"lo\r\n");
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(Value::BulkString(b"hello".to_vec().into()))
        );
        assert_matches!(codec.mode, Mode::Fast);

        // So is a long line arriving over many reads.
        let long = vec![b'a'; 5000];
        buf.extend_from_slice(b"+");
        for piece in long.chunks(7) {
            buf.extend_from_slice(piece);
            assert_eq!(codec.decode(&mut buf).unwrap(), None);
            assert_matches!(codec.mode, Mode::Scanning(_));
        }
        buf.extend_from_slice(b"\r");
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        buf.extend_from_slice(b"\n");
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(Value::SimpleString(String::from_utf8(long).unwrap().into()))
        );
        assert_matches!(codec.mode, Mode::Fast);
    }

    /// What one `decode` or `decode_eof` call returned.
    #[cfg(feature = "aio")]
    #[derive(Debug, PartialEq)]
    enum Call {
        Value,
        Pending,
        Failed,
    }

    /// The result of `decode_in_reads`.
    #[cfg(feature = "aio")]
    #[derive(Debug)]
    struct Decoded {
        values: Vec<Value>,
        failed: bool,
        /// The outcome of every call, in order. Parity here means a value was
        /// returned on exactly the same read.
        calls: Vec<Call>,
    }

    /// Decodes `wire` split into reads of the given sizes, finishing with
    /// `decode_eof`. With `combine_only`, the fast path is never used.
    #[cfg(feature = "aio")]
    fn decode_in_reads(wire: &[u8], reads: &[usize], combine_only: bool) -> Decoded {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let mut codec = if combine_only {
            ValueCodec::combine_only()
        } else {
            ValueCodec::default()
        };
        let mut buf = BytesMut::new();
        let mut out = Decoded {
            values: Vec::new(),
            failed: false,
            calls: Vec::new(),
        };
        let mut rest = wire;
        let mut reads = reads.iter().cycle();
        loop {
            let eof = rest.is_empty();
            if !eof {
                let n = (*reads.next().unwrap()).clamp(1, rest.len());
                buf.extend_from_slice(&rest[..n]);
                rest = &rest[n..];
            }
            loop {
                let result = if eof {
                    codec.decode_eof(&mut buf)
                } else {
                    codec.decode(&mut buf)
                };
                match result {
                    Ok(Some(value)) => {
                        out.calls.push(Call::Value);
                        out.values.push(value);
                    }
                    Ok(None) => {
                        out.calls.push(Call::Pending);
                        break;
                    }
                    Err(_) => {
                        out.calls.push(Call::Failed);
                        out.failed = true;
                        return out;
                    }
                }
            }
            if eof {
                return out;
            }
        }
    }

    /// Feeds random replies, some malformed, through the codec in random
    /// read sizes, and checks it decodes what `combine` alone does.
    ///
    /// `combine` alone isn't consistent on malformed input: an invalid type
    /// byte at the very end of a read is skipped, while one in the middle of
    /// a read is an error. So the codec must match `combine` given either the
    /// same reads or the whole input in one read. When the input decodes
    /// without error, the codec must also return each value on the same call
    /// as `combine` does, so no value is ever delayed.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_never_diverges_from_combine_fuzz() {
        fn prop(frames: Vec<RespishBytes>, reads: Vec<u8>) -> bool {
            let wire: Vec<u8> = frames.iter().take(4).flat_map(|f| f.0.clone()).collect();
            let reads: Vec<usize> = reads.iter().map(|&n| usize::from(n % 32) + 1).collect();
            let reads = if reads.is_empty() {
                vec![wire.len()]
            } else {
                reads
            };
            let got = decode_in_reads(&wire, &reads, false);
            let same_reads = decode_in_reads(&wire, &reads, true);
            let one_read = decode_in_reads(&wire, &[usize::MAX], true);
            let results = |d: &Decoded| format!("{:?}", (&d.values, d.failed));
            assert!(
                results(&got) == results(&same_reads) || results(&got) == results(&one_read),
                "{wire:?} in reads of {reads:?}: codec {got:?}, combine {same_reads:?}, \
                combine in one read {one_read:?}"
            );
            if !one_read.failed {
                assert_eq!(
                    got.calls, same_reads.calls,
                    "{wire:?} in reads of {reads:?}: a value was delayed or early"
                );
            }
            true
        }
        quickcheck::QuickCheck::new()
            .tests(30_000)
            .max_tests(30_000)
            .quickcheck(prop as fn(Vec<RespishBytes>, Vec<u8>) -> bool);
    }

    /// Like `codec_never_diverges_from_combine_fuzz`, with long payloads in
    /// the stream and larger reads, so that buffers get frozen: replies are
    /// decoded from a frame, and an incomplete one is moved back to the read
    /// buffer.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_with_frozen_buffers_never_diverges_from_combine_fuzz() {
        fn long_bulk(len: usize) -> Vec<u8> {
            let mut out = format!("${len}\r\n").into_bytes();
            out.extend((0..len).map(|i| i as u8));
            out.extend_from_slice(b"\r\n");
            out
        }
        fn prop(frames: Vec<(RespishBytes, u8)>, reads: Vec<u16>) -> bool {
            let mut wire = Vec::new();
            for (frame, long) in frames.iter().take(6) {
                match long % 4 {
                    0 => wire.extend(long_bulk(MIN_FROZEN_BLOB_LEN + usize::from(*long))),
                    1 => {
                        // An aggregate whose first payload is long, after a
                        // nil.
                        wire.extend_from_slice(b"*5\r\n$-1\r\n");
                        wire.extend(long_bulk(MIN_SLICED_LEN + usize::from(*long)));
                        wire.extend(long_bulk(usize::from(*long)));
                        wire.extend(long_bulk(MIN_FROZEN_LEN));
                        wire.extend(long_bulk(MIN_SLICED_LEN));
                    }
                    _ => {}
                }
                wire.extend_from_slice(&frame.0);
            }
            let reads: Vec<usize> = reads.iter().map(|&n| usize::from(n % 20000) + 1).collect();
            let reads = if reads.is_empty() {
                vec![wire.len()]
            } else {
                reads
            };
            let got = decode_in_reads(&wire, &reads, false);
            let same_reads = decode_in_reads(&wire, &reads, true);
            let one_read = decode_in_reads(&wire, &[usize::MAX], true);
            let results = |d: &Decoded| format!("{:?}", (&d.values, d.failed));
            assert!(
                results(&got) == results(&same_reads) || results(&got) == results(&one_read),
                "{wire:?} in reads of {reads:?}: codec {got:?}, combine {same_reads:?}, \
                combine in one read {one_read:?}"
            );
            if !one_read.failed {
                assert_eq!(
                    got.calls, same_reads.calls,
                    "{wire:?} in reads of {reads:?}: a value was delayed or early"
                );
            }
            true
        }
        quickcheck::QuickCheck::new()
            .tests(3_000)
            .max_tests(3_000)
            .quickcheck(prop as fn(Vec<(RespishBytes, u8)>, Vec<u16>) -> bool);
    }

    /// Whether `payload` points into the allocation that `buffer` points to the
    /// start of.
    #[cfg(feature = "aio")]
    fn points_into(payload: &[u8], buffer: *const u8, capacity: usize) -> bool {
        let start = buffer as usize;
        (start..start + capacity).contains(&(payload.as_ptr() as usize))
    }

    #[cfg(feature = "aio")]
    #[test]
    fn codec_slices_long_payloads_and_copies_short_ones() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let long = vec![b'l'; MIN_SLICED_LEN];
        let short = vec![b's'; MIN_SLICED_LEN - 1];
        let mut wire = Vec::new();
        for _ in 0..4 {
            wire.extend_from_slice(b"*4\r\n");
            for _ in 0..2 {
                wire.extend_from_slice(format!("${}\r\n", long.len()).as_bytes());
                wire.extend_from_slice(&long);
                wire.extend_from_slice(format!("\r\n${}\r\n", short.len()).as_bytes());
                wire.extend_from_slice(&short);
                wire.extend_from_slice(b"\r\n");
            }
        }
        // Another reply with a long payload follows, but isn't complete.
        wire.extend_from_slice(format!("${}\r\nabc", long.len()).as_bytes());
        assert!(wire.len() >= MIN_FROZEN_LEN);

        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::with_capacity(64 * 1024);
        let (start, capacity) = (buf.as_ptr(), buf.capacity());
        buf.extend_from_slice(&wire);
        for _ in 0..4 {
            let Some(Value::Array(items)) = codec.decode(&mut buf).unwrap() else {
                panic!("expected an array");
            };
            let [Value::BulkString(sliced), Value::BulkString(copied), _, _] = &items[..] else {
                panic!("expected four bulk strings, got {items:?}");
            };
            assert_eq!(sliced, &long);
            assert_eq!(copied, &short);
            assert!(points_into(sliced, start, capacity));
            assert!(!points_into(copied, start, capacity));
        }
        // The incomplete reply is moved back to the read buffer, which then
        // collects the rest of it.
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert_eq!(&buf[..], format!("${}\r\nabc", long.len()).as_bytes());
        buf.extend_from_slice(&long[3..]);
        buf.extend_from_slice(b"\r\n+OK\r\n");
        let mut expected = b"abc".to_vec();
        expected.extend_from_slice(&long[3..]);
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(Value::BulkString(expected.into()))
        );
        assert_eq!(codec.decode(&mut buf).unwrap(), Some(Value::Okay));
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert!(buf.is_empty());
    }

    /// Once the replies sliced out of the read buffer are dropped, its
    /// allocation is reused.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_reuses_the_read_buffer_after_long_replies() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let long = vec![b'l'; MIN_FROZEN_BLOB_LEN];
        let mut wire = format!("${}\r\n", long.len()).into_bytes();
        wire.extend_from_slice(&long);
        wire.extend_from_slice(b"\r\n");

        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::with_capacity(64 * 1024);
        let start = buf.as_ptr();
        for _ in 0..100 {
            buf.reserve(64 * 1024 - buf.len());
            buf.extend_from_slice(&wire);
            let Some(Value::BulkString(value)) = codec.decode(&mut buf).unwrap() else {
                panic!("expected a bulk string");
            };
            assert_eq!(value, long);
            assert!(points_into(&value, start, 64 * 1024));
        }
    }

    /// A reply that's moved back to the read buffer while a value sliced out of
    /// the frame is kept is copied to a new buffer with room for a read.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_copies_an_incomplete_reply_with_room_to_read() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let long = vec![b'l'; MIN_SLICED_LEN];
        let mut wire = b"*4\r\n".to_vec();
        for _ in 0..4 {
            wire.extend_from_slice(format!("${}\r\n", long.len()).as_bytes());
            wire.extend_from_slice(&long);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"*2\r\n+a\r\n");

        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::with_capacity(8 * 1024);
        let (start, capacity) = (buf.as_ptr(), buf.capacity());
        buf.extend_from_slice(&wire);
        let kept = codec.decode(&mut buf).unwrap().unwrap();
        let Value::Array(items) = &kept else {
            panic!("expected an array, got {kept:?}");
        };
        let Value::BulkString(sliced) = &items[0] else {
            panic!("expected a bulk string, got {items:?}");
        };
        assert!(points_into(sliced, start, capacity));
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert_eq!(&buf[..], b"*2\r\n+a\r\n");
        assert!(buf.capacity() - buf.len() >= MIN_READ_CAPACITY);
        buf.extend_from_slice(b"+b\r\n");
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(Value::Array(vec![
                Value::SimpleString(Str::from_static("a")),
                Value::SimpleString(Str::from_static("b")),
            ]))
        );
    }

    /// The read buffer grows once to hold all of an incomplete long payload,
    /// which is then sliced out of it.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_makes_room_for_long_payloads_at_once() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let long = vec![b'l'; 64 * 1024];
        let mut wire = format!("${}\r\n", long.len()).into_bytes();
        wire.extend_from_slice(&long);
        wire.extend_from_slice(b"\r\n");

        // In one read and in many, whatever the first read holds.
        for first in [3, 100, 8 * 1024] {
            let mut codec = ValueCodec::default();
            let mut buf = BytesMut::with_capacity(8 * 1024);
            buf.extend_from_slice(&wire[..first]);
            assert_eq!(codec.decode(&mut buf).unwrap(), None);
            let mut rest = &wire[first..];
            if first == 3 {
                // The length isn't known yet.
                buf.extend_from_slice(&rest[..100]);
                rest = &rest[100..];
                assert_eq!(codec.decode(&mut buf).unwrap(), None);
            }
            assert!(buf.capacity() >= wire.len(), "{first}");
            let (start, capacity) = (buf.as_ptr(), buf.capacity());
            for chunk in rest.chunks(1460) {
                assert_eq!(codec.decode(&mut buf).unwrap(), None);
                buf.extend_from_slice(chunk);
            }
            let Some(Value::BulkString(value)) = codec.decode(&mut buf).unwrap() else {
                panic!("expected a bulk string");
            };
            assert_eq!(value, long);
            assert!(points_into(&value, start, capacity));
        }
    }

    #[test]
    fn freeze_plan_looks_for_enough_long_payloads() {
        fn bulk(len: usize) -> String {
            format!("${len}\r\n{}\r\n", "x".repeat(len))
        }
        let blob = bulk(MIN_FROZEN_BLOB_LEN);
        let blob_end = blob.len();
        let filler = bulk(MIN_FROZEN_LEN);
        let cases = [
            // A long payload, alone or pipelined, or incomplete.
            (blob.clone(), Freeze::Until(blob_end)),
            (blob.clone() + &filler, Freeze::Until(blob_end)),
            // An incomplete one isn't looked at until `MIN_FROZEN_BLOB_LEN`
            // bytes are buffered.
            (blob[..MIN_FROZEN_LEN].to_owned(), Freeze::No),
            (
                blob[..MIN_FROZEN_BLOB_LEN].to_owned(),
                Freeze::Until(blob_end),
            ),
            // Pipelined payloads that aren't that long.
            (bulk(MIN_FROZEN_BLOB_LEN - 1), Freeze::No),
            (bulk(4 * 1024).repeat(4), Freeze::No),
            // Aggregates of enough long payloads.
            (format!("*4\r\n{}", bulk(1024).repeat(4)), Freeze::All),
            (format!("*2\r\n*2\r\n{}", bulk(1024).repeat(4)), Freeze::All),
            (format!("*1\r\n{}", bulk(4 * 1024)), Freeze::All),
            (
                format!("*3\r\n{}", bulk(1024).repeat(3)) + &filler,
                Freeze::No,
            ),
            (
                format!("*4\r\n{}", bulk(1023).repeat(4)) + &filler,
                Freeze::No,
            ),
            // Long values after a short key or a nil.
            (
                format!("%2\r\n{}", (bulk(5) + &bulk(2048)).repeat(2)),
                Freeze::All,
            ),
            (
                format!("*4\r\n{}", (bulk(5) + &bulk(2048)).repeat(2)),
                Freeze::All,
            ),
            (
                format!("*3\r\n$-1\r\n{}", bulk(2048).repeat(2)),
                Freeze::All,
            ),
            (format!("*3\r\n_\r\n{}", bulk(2048).repeat(2)), Freeze::All),
            // Only the first element is skipped.
            (format!("*3\r\n$-1\r\n$-1\r\n{}", bulk(4096)), Freeze::No),
            // Short buffers, and values with nothing to slice.
            (bulk(MIN_FROZEN_LEN - 10), Freeze::No),
            (format!("*1000\r\n{}", ":1\r\n".repeat(1000)), Freeze::No),
        ];
        for (buf, expected) in cases {
            assert_eq!(freeze_plan(buf.as_bytes()), expected, "{:?}", &buf[..40]);
        }
    }

    /// Short replies leave the read buffer alone, so its allocation is reused.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_does_not_freeze_short_replies() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::with_capacity(64 * 1024);
        let start = buf.as_ptr();
        for _ in 0..1000 {
            buf.extend_from_slice(b"*2\r\n$3\r\nfoo\r\n+bar\r\n");
            let value = codec.decode(&mut buf).unwrap().unwrap();
            assert_eq!(
                value,
                Value::Array(vec![
                    Value::BulkString(Bytes::from_static(b"foo")),
                    Value::SimpleString(Str::from_static("bar")),
                ])
            );
            // Reserving reclaims the space of the decoded replies, which only
            // works while nothing else shares the allocation.
            buf.reserve(64 * 1024 - buf.len());
            assert_eq!(buf.as_ptr(), start);
        }
    }

    #[test]
    fn parse_redis_value_slices_long_payloads_out_of_one_copy() {
        let mut input = format!(
            "*2\r\n${0}\r\n{1}\r\n${0}\r\n{1}\r\n",
            3000,
            "x".repeat(3000)
        );
        input.push_str("trailing");
        let Value::Array(items) = parse_redis_value(input.as_bytes()).unwrap() else {
            panic!("expected an array");
        };
        let [Value::BulkString(a), Value::BulkString(b)] = &items[..] else {
            panic!("expected two bulk strings, got {items:?}");
        };
        assert_eq!(a, &"x".repeat(3000).as_bytes());
        // Both are slices of the same copy of the input.
        assert_eq!(b.as_ptr() as usize - a.as_ptr() as usize, 3000 + 2 + 7);
    }

    /// Server errors, like every other value, are returned on the same read
    /// as with `combine` alone, however the stream is split.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_returns_values_on_same_read_as_combine() {
        let wires: [&[u8]; 5] = [
            b"-ERR x\r\n",
            b"!4\r\nab\r\n\r\n",
            b"*2\r\n-ERR a\r\n:1\r\n",
            b"-ERR x\r\n!4\r\nab\r\n\r\n*2\r\n-ERR a\r\n:1\r\n+OK\r\n",
            b"*2\r\n!3\r\nabc\r\n*1\r\n-ERR b\r\n",
        ];
        for wire in wires {
            let splits: Vec<Vec<usize>> = (1..=wire.len())
                .map(|n| vec![n])
                .chain([vec![1, 2], vec![2, 1], vec![3, 1, 4], vec![5, 2]])
                .collect();
            for reads in splits {
                let got = decode_in_reads(wire, &reads, false);
                let want = decode_in_reads(wire, &reads, true);
                assert!(!want.failed, "{wire:?}");
                assert_eq!(got.calls, want.calls, "{wire:?} in reads of {reads:?}");
                assert_eq!(got.values, want.values, "{wire:?} in reads of {reads:?}");
            }
        }
    }

    /// An invalid type byte is an error on the first call, even if the rest
    /// of the line hasn't arrived, as with `combine` alone.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_rejects_invalid_type_byte_immediately() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        for prefix in [&b"?"[..], b"*2\r\n+a\r\n?", b"*2\r\n*1\r\n:1\r\n?"] {
            let mut codec = ValueCodec::default();
            let mut reference = ValueCodec::combine_only();
            let mut buf = BytesMut::from(prefix);
            let mut ref_buf = BytesMut::from(prefix);
            buf.extend_from_slice(&[b'a'; 1000]);
            ref_buf.extend_from_slice(&[b'a'; 1000]);
            assert!(
                reference.decode(&mut ref_buf).is_err(),
                "reference {prefix:?}"
            );
            assert!(codec.decode(&mut buf).is_err(), "{prefix:?}");
        }
    }

    /// A large reply arriving over many reads is scanned, never decoded by
    /// `combine`.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_scans_fragmented_aggregate() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let mut wire = b"*3\r\n%1\r\n+k\r\n*2\r\n:1\r\n$3\r\nabc\r\n_\r\n".to_vec();
        wire.extend_from_slice(b">2\r\n$7\r\nmessage\r\n,1.5\r\n");
        let expected = parse_redis_value(&wire).unwrap();
        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::new();
        let (last, init) = wire.split_last().unwrap();
        for &byte in init {
            buf.extend_from_slice(&[byte]);
            assert_eq!(codec.decode(&mut buf).unwrap(), None);
            assert_matches!(codec.mode, Mode::Scanning(_));
        }
        buf.extend_from_slice(&[*last]);
        assert_eq!(codec.decode(&mut buf).unwrap(), Some(expected));
        assert!(buf.is_empty());
        assert_matches!(codec.mode, Mode::Fast);
    }

    /// A malformed element inside an incomplete aggregate is still reported,
    /// as soon as it's buffered.
    #[cfg(feature = "aio")]
    #[test]
    fn codec_scan_reports_malformed_element() {
        use bytes::BytesMut;
        use tokio_util::codec::Decoder;

        let mut codec = ValueCodec::default();
        let mut buf = BytesMut::from(&b"*3\r\n:1\r\n"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert_matches!(codec.mode, Mode::Scanning(_));
        buf.extend_from_slice(b":nope\r\n");
        codec.decode(&mut buf).unwrap_err();
        assert_matches!(codec.mode, Mode::Fast);
    }

    #[cfg(feature = "aio")]
    #[test]
    fn decode_eof_returns_none_at_eof() {
        use tokio_util::codec::Decoder;
        let mut codec = ValueCodec::default();

        let mut bytes = bytes::BytesMut::from(&b"+GET 123\r\n"[..]);
        assert_eq!(
            codec.decode_eof(&mut bytes),
            Ok(Some(parse_redis_value(b"+GET 123\r\n").unwrap()))
        );
        assert_eq!(codec.decode_eof(&mut bytes), Ok(None));
        assert_eq!(codec.decode_eof(&mut bytes), Ok(None));
    }

    #[cfg(feature = "aio")]
    #[test]
    fn decode_eof_returns_error_inside_array_and_can_parse_more_inputs() {
        use tokio_util::codec::Decoder;
        let mut codec = ValueCodec::default();

        let mut bytes =
            bytes::BytesMut::from(b"*3\r\n+OK\r\n-LOADING server is loading\r\n+OK\r\n".as_slice());
        let result = codec.decode_eof(&mut bytes).unwrap().unwrap();

        assert_eq!(
            result,
            Value::Array(vec![
                Value::Okay,
                Value::ServerError(ServerError(Repr::Known {
                    kind: ServerErrorKind::BusyLoading,
                    detail: Some(arcstr::literal!("server is loading"))
                })),
                Value::Okay
            ])
        );

        let mut bytes = bytes::BytesMut::from(b"+OK\r\n".as_slice());
        let result = codec.decode_eof(&mut bytes).unwrap().unwrap();

        assert_eq!(result, Value::Okay);
    }

    #[test]
    fn parse_nested_error_and_handle_more_inputs() {
        // from https://redis.io/docs/interact/transactions/ -
        // "EXEC returned two-element bulk string reply where one is an OK code and the other an error reply. It's up to the client library to find a sensible way to provide the error to the user."

        let bytes = b"*3\r\n+OK\r\n-LOADING server is loading\r\n+OK\r\n";
        let result = parse_redis_value(bytes);

        assert_eq!(
            result.unwrap(),
            Value::Array(vec![
                Value::Okay,
                Value::ServerError(ServerError(Repr::Known {
                    kind: ServerErrorKind::BusyLoading,
                    detail: Some(arcstr::literal!("server is loading"))
                })),
                Value::Okay
            ])
        );

        let result = parse_redis_value(b"+OK\r\n").unwrap();

        assert_eq!(result, Value::Okay);
    }

    #[test]
    fn decode_resp3_double() {
        let val = parse_redis_value(b",1.23\r\n").unwrap();
        assert_eq!(val, Value::Double(1.23));
        let val = parse_redis_value(b",nan\r\n").unwrap();
        if let Value::Double(val) = val {
            assert!(val.is_sign_positive());
            assert!(val.is_nan());
        } else {
            panic!("expected double");
        }
        // -nan is supported prior to redis 7.2
        let val = parse_redis_value(b",-nan\r\n").unwrap();
        if let Value::Double(val) = val {
            assert!(val.is_sign_negative());
            assert!(val.is_nan());
        } else {
            panic!("expected double");
        }
        //Allow doubles in scientific E notation
        let val = parse_redis_value(b",2.67923e+8\r\n").unwrap();
        assert_eq!(val, Value::Double(267923000.0));
        let val = parse_redis_value(b",2.67923E+8\r\n").unwrap();
        assert_eq!(val, Value::Double(267923000.0));
        let val = parse_redis_value(b",-2.67923E+8\r\n").unwrap();
        assert_eq!(val, Value::Double(-267923000.0));
        let val = parse_redis_value(b",2.1E-2\r\n").unwrap();
        assert_eq!(val, Value::Double(0.021));

        let val = parse_redis_value(b",-inf\r\n").unwrap();
        assert_eq!(val, Value::Double(-f64::INFINITY));
        let val = parse_redis_value(b",inf\r\n").unwrap();
        assert_eq!(val, Value::Double(f64::INFINITY));
    }

    #[test]
    fn decode_resp3_map() {
        let val = parse_redis_value(b"%2\r\n+first\r\n:1\r\n+second\r\n:2\r\n").unwrap();
        let mut v = val.as_map_iter().unwrap();
        assert_eq!(
            (
                &Value::SimpleString("first".to_string().into()),
                &Value::Int(1)
            ),
            v.next().unwrap()
        );
        assert_eq!(
            (
                &Value::SimpleString("second".to_string().into()),
                &Value::Int(2)
            ),
            v.next().unwrap()
        );
    }

    #[test]
    fn decode_resp3_boolean() {
        let val = parse_redis_value(b"#t\r\n").unwrap();
        assert_eq!(val, Value::Boolean(true));
        let val = parse_redis_value(b"#f\r\n").unwrap();
        assert_eq!(val, Value::Boolean(false));
        let val = parse_redis_value(b"#x\r\n");
        assert_matches!(val, Err(_));
        let val = parse_redis_value(b"#\r\n");
        assert_matches!(val, Err(_));
    }

    #[test]
    fn decode_resp3_blob_error() {
        let val = parse_redis_value(b"!21\r\nSYNTAX invalid syntax\r\n");
        assert_eq!(
            val.unwrap(),
            Value::ServerError(ServerError(Repr::Extension {
                code: arcstr::literal!("SYNTAX"),
                detail: Some(arcstr::literal!("invalid syntax"))
            }))
        );
    }

    #[test]
    fn decode_resp3_negative_blob_length() {
        // Blob errors and verbatim strings have no null form: a negative
        // length is malformed, not a payload of `usize::MAX` bytes.
        for input in [&b"!-1\r\n"[..], b"=-1\r\n", b"*1\r\n!-1\r\n"] {
            match parse_redis_value(input) {
                Ok(_) => panic!("Expected ParseError for {input:?}"),
                Err(e) => assert_matches!(e.kind(), ErrorKind::Parse),
            }
        }
    }

    #[test]
    fn decode_resp3_big_number() {
        let val = parse_redis_value(b"(3492890328409238509324850943850943825024385\r\n").unwrap();
        #[cfg(feature = "num-bigint")]
        let expected = Value::BigNumber(
            num_bigint::BigInt::parse_bytes(b"3492890328409238509324850943850943825024385", 10)
                .unwrap(),
        );
        #[cfg(not(feature = "num-bigint"))]
        let expected = Value::BigNumber(Bytes::from_static(
            b"3492890328409238509324850943850943825024385",
        ));
        assert_eq!(val, expected);
    }

    #[test]
    fn decode_resp3_set() {
        let val = parse_redis_value(b"~5\r\n+orange\r\n+apple\r\n#t\r\n:100\r\n:999\r\n").unwrap();
        let v = val.as_sequence().unwrap();
        assert!(v.len() >= 5);
        assert_eq!(Value::SimpleString("orange".to_string().into()), v[0]);
        assert_eq!(Value::SimpleString("apple".to_string().into()), v[1]);
        assert_eq!(Value::Boolean(true), v[2]);
        assert_eq!(Value::Int(100), v[3]);
        assert_eq!(Value::Int(999), v[4]);
    }

    #[test]
    fn decode_resp3_push() {
        let val = parse_redis_value(b">3\r\n+message\r\n+somechannel\r\n+this is the message\r\n")
            .unwrap();
        if let Value::Push { ref kind, ref data } = val {
            assert_eq!(&PushKind::Message, kind);
            assert_eq!(
                Value::SimpleString("somechannel".to_string().into()),
                data[0]
            );
            assert_eq!(
                Value::SimpleString("this is the message".to_string().into()),
                data[1]
            );
        } else {
            panic!("Expected Value::Push")
        }
    }

    #[test]
    fn test_max_recursion_depth_set_and_array() {
        for test_byte in ["*", "~"] {
            let initial = format!("{test_byte}1\r\n").as_bytes().to_vec();
            let end = format!("{test_byte}0\r\n").as_bytes().to_vec();

            let mut ba = initial.repeat(MAX_RECURSE_DEPTH - 1).to_vec();
            ba.extend(end.clone());
            match parse_redis_value(&ba) {
                Ok(Value::Array(a)) => assert_eq!(a.len(), 1),
                Ok(Value::Set(s)) => assert_eq!(s.len(), 1),
                _ => panic!("Expected valid array or set"),
            }

            let mut ba = initial.repeat(MAX_RECURSE_DEPTH).to_vec();
            ba.extend(end);
            match parse_redis_value(&ba) {
                Ok(_) => panic!("Expected ParseError"),
                Err(e) => assert_matches!(e.kind(), ErrorKind::Parse),
            }
        }
    }

    #[test]
    fn test_max_recursion_depth_map() {
        let initial = b"%1\r\n+a\r\n";
        let end = b"%0\r\n";

        let mut ba = initial.repeat(MAX_RECURSE_DEPTH - 1).to_vec();
        ba.extend(*end);
        match parse_redis_value(&ba) {
            Ok(Value::Map(m)) => assert_eq!(m.len(), 1),
            Ok(Value::Set(s)) => assert_eq!(s.len(), 1),
            _ => panic!("Expected valid array or set"),
        }

        let mut ba = initial.repeat(MAX_RECURSE_DEPTH).to_vec();
        ba.extend(end);
        match parse_redis_value(&ba) {
            Ok(_) => panic!("Expected ParseError"),
            Err(e) => assert_matches!(e.kind(), ErrorKind::Parse),
        }
    }
}
