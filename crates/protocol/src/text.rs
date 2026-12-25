use core::hash::{
    Hash,
    Hasher,
};

use hashbrown::Equivalent;

/// Owned string key compared and hashed ASCII-case-insensitively.
#[derive(Debug, Clone, Eq)]
pub struct AsciiCaseInsensitiveKey(String);

impl AsciiCaseInsensitiveKey {
    /// Creates a new ASCII-case-insensitive key wrapping `value`.
    #[must_use]
    pub const fn new(value: String) -> Self {
        Self(value)
    }

    /// Borrows the original stored string value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for AsciiCaseInsensitiveKey {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for AsciiCaseInsensitiveKey {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl PartialEq for AsciiCaseInsensitiveKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(&other.0)
    }
}

impl Hash for AsciiCaseInsensitiveKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_ascii_lowercase(&self.0, state);
    }
}

/// Borrowed lookup key compatible with [`AsciiCaseInsensitiveKey`] in `hashbrown` maps.
#[derive(Debug, Clone, Copy)]
pub struct AsciiCaseInsensitiveRef<'a>(pub &'a str);

impl Hash for AsciiCaseInsensitiveRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_ascii_lowercase(self.0, state);
    }
}

impl Equivalent<AsciiCaseInsensitiveKey> for AsciiCaseInsensitiveRef<'_> {
    fn equivalent(&self, key: &AsciiCaseInsensitiveKey) -> bool {
        self.0.eq_ignore_ascii_case(&key.0)
    }
}

fn hash_ascii_lowercase<H: Hasher>(value: &str, state: &mut H) {
    for byte in value.bytes() {
        state.write_u8(byte.to_ascii_lowercase());
    }
    state.write_u8(0xff);
}

#[cfg(test)]
mod tests {
    use hashbrown::HashMap;
    use hashbrown::hash_map::EntryRef;

    use super::*;

    #[test]
    fn supports_case_insensitive_lookup_and_entry_ref() {
        let mut map: HashMap<AsciiCaseInsensitiveKey, u32> = HashMap::new();
        map.insert(AsciiCaseInsensitiveKey::from("Portal 2"), 620);

        assert_eq!(map.get(&AsciiCaseInsensitiveRef("portal 2")), Some(&620));
        assert_eq!(map.get(&AsciiCaseInsensitiveRef("PORTAL 2")), Some(&620));

        match map.entry_ref(&AsciiCaseInsensitiveRef("PoRtAl 2")) {
            EntryRef::Occupied(mut slot) => {
                slot.insert(621);
            }
            EntryRef::Vacant(slot) => {
                slot.insert_with_key(AsciiCaseInsensitiveKey::from("PoRtAl 2"), 621);
            }
        }
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(&AsciiCaseInsensitiveRef("portal 2")), Some(&621));
    }
}
