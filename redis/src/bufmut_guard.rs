//! The only module in this crate that is allowed to use `unsafe`.
//!
//! [`bytes::BufMut`] is an `unsafe` trait, so a buffer that has to run code once the
//! caller is done writing can't be expressed without an `unsafe impl`. Keeping that
//! `impl` here lets the rest of the crate be compiled with `deny(unsafe_code)`.

use bytes::{Buf, BufMut, buf::UninitSlice};

/// Forwards all writes to `buf`, and calls `on_drop` with it when dropped.
pub(crate) struct BufMutGuard<B: BufMut, F: FnMut(&mut B)> {
    buf: B,
    on_drop: F,
}

impl<B: BufMut, F: FnMut(&mut B)> BufMutGuard<B, F> {
    pub(crate) fn new(buf: B, on_drop: F) -> Self {
        Self { buf, on_drop }
    }
}

impl<B: BufMut, F: FnMut(&mut B)> Drop for BufMutGuard<B, F> {
    fn drop(&mut self) {
        (self.on_drop)(&mut self.buf);
    }
}

// SAFETY: every method forwards to the same `buf`, whose own `BufMut` implementation
// upholds the contract of the trait. `buf` is private and `on_drop` only gets access to
// it on drop, so it can't change between a call to `chunk_mut` and one to `advance_mut`.
unsafe impl<B: BufMut, F: FnMut(&mut B)> BufMut for BufMutGuard<B, F> {
    fn remaining_mut(&self) -> usize {
        self.buf.remaining_mut()
    }

    unsafe fn advance_mut(&mut self, cnt: usize) {
        // SAFETY: the caller upholds the contract of `advance_mut`, and the bytes it
        // initialized belong to `buf`, since that is where `chunk_mut` points to.
        unsafe { self.buf.advance_mut(cnt) }
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        self.buf.chunk_mut()
    }

    // `Vec` specializes these methods, so forward them too.
    fn put<T: Buf>(&mut self, src: T)
    where
        Self: Sized,
    {
        self.buf.put(src);
    }

    fn put_slice(&mut self, src: &[u8]) {
        self.buf.put_slice(src);
    }

    fn put_bytes(&mut self, val: u8, cnt: usize) {
        self.buf.put_bytes(val, cnt);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwards_every_kind_of_write_and_runs_on_drop_once() {
        let mut data = b"start:".to_vec();
        let mut lengths = Vec::new();
        {
            let mut guard = BufMutGuard::new(&mut data, |buf: &mut &mut Vec<u8>| {
                lengths.push(buf.len());
            });
            guard.put_slice(b"ab");
            guard.put_bytes(b'-', 3);
            guard.put(&b"cd"[..]);
            guard.put_u8(b'!');

            // The path used by callers that write to the spare capacity directly.
            guard.chunk_mut()[..2].copy_from_slice(b"ef");
            // SAFETY: the two bytes were initialized above.
            unsafe { guard.advance_mut(2) };
        }
        assert_eq!(data, b"start:ab---cd!ef");
        assert_eq!(lengths, [data.len()]);
    }

    /// Only has the required methods, so it uses the default `bufmut_for_next_arg`.
    #[derive(Default)]
    struct MinimalWriter(Vec<Vec<u8>>);

    impl crate::RedisWrite for MinimalWriter {
        fn write_arg(&mut self, arg: &[u8]) {
            self.0.push(arg.to_vec());
        }

        fn writer_for_next_arg(&mut self) -> impl std::io::Write + '_ {
            self.0.push_mut(Vec::new())
        }
    }

    #[test]
    fn default_bufmut_for_next_arg_writes_a_single_arg() {
        use crate::RedisWrite;

        let mut writer = MinimalWriter::default();
        {
            let mut buf = writer.bufmut_for_next_arg(2);
            buf.put_slice(b"foo");
            buf.put_slice(b"bar");
        }
        drop(writer.bufmut_for_next_arg(0));
        assert_eq!(writer.0, [b"foobar".to_vec(), Vec::new()]);
    }
}
