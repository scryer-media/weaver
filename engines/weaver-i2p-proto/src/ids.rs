// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

macro_rules! hash_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name([u8; 32]);

        impl $name {
            pub const fn new(bytes: [u8; 32]) -> Self {
                Self(bytes)
            }
            pub const fn as_bytes(&self) -> &[u8; 32] {
                &self.0
            }
        }

        // A hash names a party on I2P, so it is never written.
        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(concat!(stringify!($name), "(..)"))
            }
        }
    };
}

hash_id! {
    /// The SHA-256 of a router's identity: which router it is.
    RouterHash
}
hash_id! {
    /// The SHA-256 of a destination: which I2P address it is. Never
    /// interchangeable with a [`RouterHash`]: linking the two is what I2P
    /// exists to prevent.
    DestHash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hash_is_not_written() {
        assert_eq!(format!("{:?}", RouterHash::new([7; 32])), "RouterHash(..)");
        assert_eq!(format!("{:?}", DestHash::new([7; 32])), "DestHash(..)");
    }
}
