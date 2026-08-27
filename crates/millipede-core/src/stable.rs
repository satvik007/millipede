//! Stable hashing primitives shared by cross-layer selection contracts.

/// Maps a byte sequence to a stable index using 64-bit FNV-1a.
///
/// Callers must preserve the exact byte framing of their selection contract. For example,
/// namespaced values can chain `namespace`, a delimiter, and the value without allocating.
///
/// # Panics
///
/// Panics if `len` is zero.
pub fn stable_fnv1a_index(bytes: impl IntoIterator<Item = u8>, len: usize) -> usize {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    assert!(len > 0, "stable index requires a non-empty collection");

    let mut hash = OFFSET;
    for byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    (hash % len as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::stable_fnv1a_index;

    #[test]
    fn direct_seed_is_a_stable_cross_platform_contract() {
        assert_eq!(stable_fnv1a_index("session-A".bytes(), 17), 16);
    }

    #[test]
    fn composed_input_is_a_stable_cross_platform_contract() {
        assert_eq!(
            stable_fnv1a_index("session-a".bytes().chain((3_u64).to_le_bytes()), 17,),
            9,
        );
    }
}
