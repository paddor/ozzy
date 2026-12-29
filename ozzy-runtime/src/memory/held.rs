//! Bytes that keep something else alive.

use bytes::Bytes;

/// `bytes` whose last alias releases `guard`: a lease, a budget charge, or the
/// allocation another part of the same message lives in.
pub(crate) fn hold(bytes: impl AsRef<[u8]> + Send + 'static, guard: impl Send + 'static) -> Bytes {
    Bytes::from_owner(Held {
        bytes,
        _guard: guard,
    })
}

struct Held<B, G> {
    bytes: B,
    _guard: G,
}

impl<B: AsRef<[u8]>, G> AsRef<[u8]> for Held<B, G> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}
