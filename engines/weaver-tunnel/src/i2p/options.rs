// The shape of the tunnels an I2P session asks its router for.
use crate::TunnelError;

/// Tunnels per direction a session may ask for.
pub const QUANTITY: std::ops::RangeInclusive<u8> = 1..=16;
/// Hops per tunnel a session may ask for.
pub const LENGTH: std::ops::RangeInclusive<u8> = 0..=7;
/// Random hops added to or taken from each tunnel's length.
pub const LENGTH_VARIANCE: std::ops::RangeInclusive<i8> = -7..=7;

/// One direction's tunnels: how many, how long, and how much their length
/// varies. Built only within the bounds above; a value outside them is
/// refused, never clamped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TunnelShape {
    quantity: u8,
    length: u8,
    length_variance: i8,
}

impl TunnelShape {
    pub fn new(quantity: i32, length: i32, length_variance: i32) -> Result<Self, TunnelError> {
        fn within<T: TryFrom<i32> + PartialOrd + Copy + Into<i64>>(
            name: &'static str,
            value: i32,
            range: std::ops::RangeInclusive<T>,
        ) -> Result<T, TunnelError> {
            T::try_from(value)
                .ok()
                .filter(|value| range.contains(value))
                .ok_or_else(|| {
                    crate::HopFault::I2pOption {
                        name,
                        value,
                        min: (*range.start()).into(),
                        max: (*range.end()).into(),
                    }
                    .configuration()
                })
        }
        Ok(Self {
            quantity: within("quantity", quantity, QUANTITY)?,
            length: within("length", length, LENGTH)?,
            length_variance: within("length variance", length_variance, LENGTH_VARIANCE)?,
        })
    }
    pub fn quantity(&self) -> u8 {
        self.quantity
    }
    pub fn length(&self) -> u8 {
        self.length
    }
    pub fn length_variance(&self) -> i8 {
        self.length_variance
    }
}

/// libtorrent's defaults (`i2p_session_options`): three tunnels of three
/// hops, no variance.
impl Default for TunnelShape {
    fn default() -> Self {
        Self {
            quantity: 3,
            length: 3,
            length_variance: 0,
        }
    }
}

/// What a session asks its router for, inbound and outbound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct I2pSessionOptions {
    pub inbound: TunnelShape,
    pub outbound: TunnelShape,
}

impl I2pSessionOptions {
    // The options of `SESSION CREATE`, in libtorrent's order.
    pub(crate) fn sam_options(&self) -> String {
        format!(
            "inbound.quantity={} outbound.quantity={} inbound.length={} outbound.length={} \
             inbound.lengthVariance={} outbound.lengthVariance={}",
            self.inbound.quantity,
            self.outbound.quantity,
            self.inbound.length,
            self.outbound.length,
            self.inbound.length_variance,
            self.outbound.length_variance,
        )
    }
}
