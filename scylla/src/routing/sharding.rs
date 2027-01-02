use std::collections::HashMap;
use std::num::NonZeroU16;
use std::ops::RangeInclusive;

use itertools::Either;
use rand::Rng as _;
use thiserror::Error;

use super::Token;

/// A range of ports that can be used for shard-aware connections.
///
/// The range is inclusive and has to be a sub-range of [1024, 65535].
#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct ShardAwarePortRange(RangeInclusive<u16>);

impl ShardAwarePortRange {
    /// The default shard-aware local port range - [49152, 65535].
    pub const EPHEMERAL_PORT_RANGE: Self = Self(49152..=65535);

    /// Creates a new `ShardAwarePortRange` with the given range.
    ///
    /// The error is returned in two cases:
    /// 1. Provided range is empty (`end` < `start`).
    /// 2. Provided range starts at a port lower than 1024. Ports 0-1023 are reserved and
    ///    should not be used by application.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(range: impl Into<RangeInclusive<u16>>) -> Result<Self, InvalidShardAwarePortRange> {
        let range = range.into();
        if range.is_empty() || range.start() < &1024 {
            return Err(InvalidShardAwarePortRange);
        }
        Ok(Self(range))
    }
}

impl Default for ShardAwarePortRange {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn default() -> Self {
        Self::EPHEMERAL_PORT_RANGE
    }
}

/// An error returned by [`ShardAwarePortRange::new()`].
#[derive(Debug, Error)]
#[error("Invalid shard-aware local port range")]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct InvalidShardAwarePortRange;

/// Identifies a single shard in a ScyllaDB node.
///
/// See [ScyllaDB explanation of sharding](https://www.scylladb.com/glossary/database-sharding/).
pub type Shard = u32;

/// Number of shards in the node.
pub type ShardCount = NonZeroU16;

/// Sharding information for a ScyllaDB node, read from the server's SUPPORTED frame.
#[derive(PartialEq, Eq, Clone, Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_invariant(self.msb_ignore < 64)]
#[cpp_contracts_macros::contract_derive_method(
    PartialEq,
    ensures(result == (self.shard == other.shard && self.nr_shards == other.nr_shards && self.msb_ignore == other.msb_ignore))
)]
pub(crate) struct ShardInfo {
    pub(crate) shard: u16,
    pub(crate) nr_shards: ShardCount,
    msb_ignore: u8,
}

/// Utility that can do calculation related to sharding:
/// - calculating the shard for a given token;
/// - calculating the shard for a given source port;
/// - drawing a source port for a given shard;
/// - iterating over all source ports for a given shard.
#[derive(PartialEq, Eq, Clone, Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_invariant(self.msb_ignore < 64)]
#[cpp_contracts_macros::contract_derive_method(
    PartialEq,
    ensures(result == (self.nr_shards == other.nr_shards && self.msb_ignore == other.msb_ignore))
)]
pub struct Sharder {
    /// Number of shards in the node.
    pub nr_shards: ShardCount,
    /// Number of most significant bits to ignore when calculating the shard.
    msb_ignore: u8,
}

impl std::str::FromStr for Token {
    type Err = std::num::ParseIntError;
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from_str(s: &str) -> Result<Token, std::num::ParseIntError> {
        Ok(Token { value: s.parse()? })
    }
}

#[cpp_contracts_macros::contract(ensures(result == (shard < nr_shards)))]
fn is_valid_shard_id(shard: u16, nr_shards: u16) -> bool {
    shard < nr_shards
}

impl ShardInfo {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn new(
        shard: u16,
        nr_shards: ShardCount,
        msb_ignore: u8,
    ) -> Result<Self, ShardingError> {
        if !is_valid_shard_id(shard, nr_shards.get()) {
            return Err(ShardingError::ShardIdOutOfRange {
                shard,
                nr_shards: nr_shards.get(),
            });
        }

        if msb_ignore >= 64 {
            return Err(ShardingError::InvalidMsbIgnore(msb_ignore));
        }

        Ok(ShardInfo {
            shard,
            nr_shards,
            msb_ignore,
        })
    }

    #[cpp_contracts_macros::contract(
        ensures(result.nr_shards == self.nr_shards && result.msb_ignore == self.msb_ignore)
    )]
    pub(crate) fn get_sharder(&self) -> Sharder {
        Sharder {
            nr_shards: self.nr_shards,
            msb_ignore: self.msb_ignore,
        }
    }
}

// Translate the two's complement bit pattern into unsigned token order.
#[cpp_contracts_macros::contract(ensures(result == bits.wrapping_add(9223372036854775808u64)))]
fn bias_token(bits: u64) -> u64 {
    bits.wrapping_add(0x8000_0000_0000_0000)
}

#[cpp_contracts_macros::contract(
    requires(count > 0),
    ensures(result == token * count / 18446744073709551616 && result < count)
)]
fn scale_token(token: u64, count: u16) -> Shard {
    (((token as u128) * (count as u128)) >> 64) as Shard
}

#[cpp_contracts_macros::contract(requires(count > 0), ensures(result == port % count && result < count))]
fn route_port(port: u16, count: u16) -> u16 {
    port % count
}

#[cpp_contracts_macros::contract(
    requires(count > 0 && shard < count),
    ensures(result >= start && result < start + count && result % count == shard)
)]
fn first_candidate(start: u16, shard: u16, count: u16) -> u32 {
    let current = route_port(start, count);
    let base = (start - current) as u32;
    if current <= shard {
        base + shard as u32
    } else {
        base + count as u32 + shard as u32
    }
}

#[cpp_contracts_macros::contract(ensures(result == (candidate <= end)))]
fn within_range(candidate: u32, end: u16) -> bool {
    candidate <= end as u32
}

impl Sharder {
    /// Creates a new `Sharder` with the given number of shards and MSB ignore value.
    ///
    /// Returns `None` if `msb_ignore` is 64 or larger.
    #[cpp_contracts_macros::contract(ensures(result.is_some() == (msb_ignore < 64)))]
    pub fn new(nr_shards: ShardCount, msb_ignore: u8) -> Option<Self> {
        if msb_ignore >= 64 {
            return None;
        }
        Some(Self::from_validated(nr_shards, msb_ignore))
    }

    #[cpp_contracts_macros::contract(
        requires(msb_ignore < 64),
        ensures(result.nr_shards == nr_shards && result.msb_ignore == msb_ignore)
    )]
    fn from_validated(nr_shards: ShardCount, msb_ignore: u8) -> Self {
        Sharder {
            nr_shards,
            msb_ignore,
        }
    }

    /// Returns the number of high bits ignored during token routing.
    #[cpp_contracts_macros::contract(ensures(result == self.msb_ignore))]
    pub fn msb_ignore(&self) -> u8 {
        self.msb_ignore
    }

    /// Assuming the node is a replica for a given token, returns the shard that owns this token.
    ///
    /// The constructor checks that the shift fits a 64-bit token. Masking
    /// leaves that value unchanged and keeps the operation total over u8.
    #[cpp_contracts_macros::contract(
        ensures(result < self.nr_shards &&
            result == (token.value.cast_unsigned().wrapping_add(9223372036854775808u64) << (self.msb_ignore & 63u8))
                * self.nr_shards / 18446744073709551616)
    )]
    pub fn shard_of(&self, token: Token) -> Shard {
        let shifted = bias_token(token.value as u64) << (self.msb_ignore & 63);
        scale_token(shifted, self.nr_shards.get())
    }

    /// If we connect to ScyllaDB using ScyllaDB's shard aware port, then ScyllaDB assigns a shard to the
    /// connection based on the source port. This calculates the assigned shard.
    #[cpp_contracts_macros::contract(
        ensures(result == source_port % self.nr_shards && result < self.nr_shards)
    )]
    pub fn shard_of_source_port(&self, source_port: u16) -> Shard {
        route_port(source_port, self.nr_shards.get()) as Shard
    }

    /// Randomly choose a source port `p` such that `shard == shard_of_source_port(p)`.
    ///
    /// Returns `None` if the shard is invalid or has no port in the
    /// ephemeral range [49152, 65535].
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn draw_source_port_for_shard(&self, shard: Shard) -> Option<u16> {
        self.draw_source_port_for_shard_from_range(
            shard,
            &ShardAwarePortRange::EPHEMERAL_PORT_RANGE,
        )
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn calculate_lowest_port_for_shard_in_range(
        &self,
        shard: u16,
        port_range: &ShardAwarePortRange,
    ) -> Option<u16> {
        let (range_start, range_end) = (*port_range.0.start(), *port_range.0.end());
        let nr_shards = self.nr_shards.get();

        if shard >= nr_shards {
            return None;
        }

        // Compare before narrowing. A candidate above u16::MAX cannot
        // lie in any valid port range.
        let candidate = first_candidate(range_start, shard, nr_shards);
        within_range(candidate, range_end).then_some(candidate as u16)
    }

    /// Randomly choose a source port `p` such that `shard == shard_of_source_port(p)`.
    ///
    /// The port is chosen from the provided port range.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn draw_source_port_for_shard_from_range(
        &self,
        shard: Shard,
        port_range: &ShardAwarePortRange,
    ) -> Option<u16> {
        self.iter_source_ports_for_shard_from_range(shard, port_range)
            .next()
    }

    /// Returns iterator over source ports `p` such that `shard == shard_of_source_port(p)`.
    /// Starts at a random port and goes forward by `nr_shards`. After reaching maximum wraps back around.
    /// Stops once all possible ports have been returned
    ///
    /// The ports are chosen from ephemeral port range [49152, 65535].
    /// Invalid shards yield an empty iterator.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn iter_source_ports_for_shard(&self, shard: Shard) -> impl Iterator<Item = u16> + use<> {
        self.iter_source_ports_for_shard_from_range(
            shard,
            &ShardAwarePortRange::EPHEMERAL_PORT_RANGE,
        )
    }

    /// Returns iterator over source ports `p` such that `shard == shard_of_source_port(p)`.
    /// Starts at a random port and goes forward by `nr_shards`. After reaching maximum wraps back around.
    /// Stops once all possible ports have been returned
    ///
    /// The ports are chosen from the provided port range.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn iter_source_ports_for_shard_from_range(
        &self,
        shard: Shard,
        port_range: &ShardAwarePortRange,
    ) -> impl Iterator<Item = u16> + use<> {
        if shard >= u32::from(self.nr_shards.get()) {
            return Either::Right(std::iter::empty());
        }
        let shard = shard as u16;

        let range_end = port_range.0.end();

        // If we can't even calculate a single valid port, then we have no way
        // to calculate any other ones, thus early return.
        let Some(first_valid_port) =
            self.calculate_lowest_port_for_shard_in_range(shard, port_range)
        else {
            return Either::Right(std::iter::empty());
        };

        // Index zero always exists. The largest index maps to a port
        // at most range_end, including when range_end is u16::MAX.
        let last_index = range_end.saturating_sub(first_valid_port) / self.nr_shards;
        let pivot = rand::rng().random_range(0..=last_index);
        let step = u32::from(self.nr_shards.get());
        let first = u32::from(first_valid_port);
        Either::Left((pivot..=last_index).chain(0..pivot).filter_map(move |i| {
            let offset = u32::from(i).checked_mul(step)?;
            u16::try_from(first.checked_add(offset)?).ok()
        }))
    }

    // Guard only the methods. A separate conditional impl renumbers derived methods.
    #[cfg(scylla_contract_mutations)]
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(
        requires(self.msb_ignore < 64),
        ensures(result < self.nr_shards &&
            result == (token.value.cast_unsigned().wrapping_add(9223372036854775808u64) << self.msb_ignore)
                * self.nr_shards / 18446744073709551616)
    )]
    fn wrong_shift(&self, token: Token) -> Shard {
        let shifted = bias_token(token.value as u64) << (self.msb_ignore + 1);
        scale_token(shifted, self.nr_shards.get())
    }

    #[cfg(scylla_contract_mutations)]
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(
        ensures(result == source_port % self.nr_shards && result < self.nr_shards)
    )]
    fn wrong_source_port(&self, source_port: u16) -> Shard {
        route_port(source_port, self.nr_shards.get()) as Shard + 1
    }
}

#[derive(Clone, Error, Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(ParseIntError)]
pub(crate) enum ShardingError {
    /// This indicates that we are most likely connected to a Cassandra cluster.
    /// Unless, there is some serious bug in Scylla.
    #[error("Server did not provide any sharding information")]
    NoShardInfo,

    /// A bug in scylla. Some of the parameters are present, while others are missing.
    #[error("Missing some sharding info parameters")]
    MissingSomeShardInfoParameters,

    /// A bug in Scylla. All parameters are present, but some do not contain any values.
    #[error("Missing some sharding info parameter values")]
    MissingShardInfoParameterValues,

    /// A bug in Scylla. Number of shards is equal to zero.
    #[error("Sharding info contains an invalid number of shards (0)")]
    ZeroShards,

    /// A bug in Scylla. Shard IDs must be lower than the total number of shards.
    #[error(
        "Sharding info contains an invalid shard id ({shard}); it must be lower than the number of shards ({nr_shards})"
    )]
    ShardIdOutOfRange { shard: u16, nr_shards: u16 },

    #[error("Cannot ignore {0} bits in a 64-bit token")]
    InvalidMsbIgnore(u8),

    /// A bug in Scylla. Failed to parse string to number.
    #[error("Failed to parse a sharding info parameter's value: {0}")]
    ParseIntError(#[from] std::num::ParseIntError),
}

const SHARD_ENTRY: &str = "SCYLLA_SHARD";
const NR_SHARDS_ENTRY: &str = "SCYLLA_NR_SHARDS";
const MSB_IGNORE_ENTRY: &str = "SCYLLA_SHARDING_IGNORE_MSB";

impl<'a> TryFrom<&'a HashMap<String, Vec<String>>> for ShardInfo {
    type Error = ShardingError;
    #[cpp_contracts_macros::contract(ensures(true))]
    fn try_from(options: &'a HashMap<String, Vec<String>>) -> Result<Self, Self::Error> {
        let shard_entry = options.get(SHARD_ENTRY);
        let nr_shards_entry = options.get(NR_SHARDS_ENTRY);
        let msb_ignore_entry = options.get(MSB_IGNORE_ENTRY);

        // Unwrap entries.
        let (shard_entry, nr_shards_entry, msb_ignore_entry) =
            match (shard_entry, nr_shards_entry, msb_ignore_entry) {
                (Some(shard_entry), Some(nr_shards_entry), Some(msb_ignore_entry)) => {
                    (shard_entry, nr_shards_entry, msb_ignore_entry)
                }
                // All parameters are missing - most likely a Cassandra cluster.
                (None, None, None) => return Err(ShardingError::NoShardInfo),
                // At least one of the parameters is present, but some are missing. A bug in Scylla.
                _ => return Err(ShardingError::MissingSomeShardInfoParameters),
            };

        // Further unwrap entries (they should be the first entries of their corresponding Vecs).
        let (Some(shard_entry), Some(nr_shards_entry), Some(msb_ignore_entry)) = (
            shard_entry.first(),
            nr_shards_entry.first(),
            msb_ignore_entry.first(),
        ) else {
            return Err(ShardingError::MissingShardInfoParameterValues);
        };

        let shard = shard_entry.parse::<u16>()?;
        let nr_shards = nr_shards_entry.parse::<u16>()?;
        let nr_shards = ShardCount::new(nr_shards).ok_or(ShardingError::ZeroShards)?;
        let msb_ignore = msb_ignore_entry.parse::<u8>()?;
        ShardInfo::new(shard, nr_shards, msb_ignore)
    }
}

#[cfg(test)]
impl ShardInfo {
    pub(crate) fn add_to_options(&self, options: &mut HashMap<String, Vec<String>>) {
        for (k, v) in [
            (SHARD_ENTRY, &self.shard as &dyn std::fmt::Display),
            (NR_SHARDS_ENTRY, &self.nr_shards),
            (MSB_IGNORE_ENTRY, &self.msb_ignore),
        ] {
            options.insert(k.to_owned(), vec![v.to_string()]);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::routing::{Shard, ShardAwarePortRange};
    use crate::test_utils::setup_tracing;

    use super::Token;
    use super::{MSB_IGNORE_ENTRY, NR_SHARDS_ENTRY, SHARD_ENTRY};
    use super::{ShardCount, ShardInfo, Sharder, ShardingError};
    use std::collections::{HashMap, HashSet};

    #[test]
    fn test_shard_aware_port_range_constructor() {
        setup_tracing();

        // Test valid range
        let range = ShardAwarePortRange::new(49152..=65535).unwrap();
        assert_eq!(range, ShardAwarePortRange::EPHEMERAL_PORT_RANGE);

        // Test invalid range (empty)
        #[expect(clippy::reversed_empty_ranges)]
        {
            assert!(ShardAwarePortRange::new(49152..=49151).is_err());
        }
        // Test invalid range (too low)
        assert!(ShardAwarePortRange::new(0..=65535).is_err());
    }

    #[test]
    fn token_bias_preserves_original_routing() {
        for value in [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX] {
            let bias = (value as u64).wrapping_add(1u64 << 63);
            assert_eq!(super::bias_token(value as u64), bias);
            for count in [1, 2, 3, 16, u16::MAX] {
                for shift in 0..64 {
                    let sharder = Sharder::new(ShardCount::new(count).unwrap(), shift).unwrap();
                    let expected = ((u128::from(bias << shift) * u128::from(count)) >> 64) as Shard;
                    assert_eq!(sharder.shard_of(Token { value }), expected);
                }
            }
        }
    }

    #[test]
    fn source_port_routing_matches_nonzero_remainder() {
        for count in [1, 2, 3, 7, 16, 256, 4095, 32768, u16::MAX] {
            let shards = ShardCount::new(count).unwrap();
            let sharder = Sharder::new(shards, 0).unwrap();
            for port in 0..=u16::MAX {
                let shard = sharder.shard_of_source_port(port);
                assert_eq!(shard, (port % shards) as Shard);
                assert!(shard < Shard::from(count));
            }
        }
    }

    #[test]
    fn lowest_port_matches_original_checked_offset() {
        for count in [1u16, 2, 3, 7, 16, 257, 32768, u16::MAX] {
            let sharder = Sharder::new(ShardCount::new(count).unwrap(), 0).unwrap();
            for start in 1024..=u16::MAX {
                for shard in [0, start % count, count / 2, count - 1] {
                    let offset = (u32::from(count) - u32::from(start % count) + u32::from(shard))
                        % u32::from(count);
                    for end in [start, start.saturating_add(1), u16::MAX] {
                        let range = ShardAwarePortRange::new(start..=end).unwrap();
                        let expected = start.checked_add(offset as u16).filter(|&p| p <= end);
                        let actual =
                            sharder.calculate_lowest_port_for_shard_in_range(shard, &range);
                        assert_eq!(actual, expected);
                        if let Some(port) = actual {
                            assert_eq!(sharder.shard_of_source_port(port), u32::from(shard));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_shard_of() {
        setup_tracing();
        /* Test values taken from the gocql driver.  */
        let sharder = Sharder::new(ShardCount::new(4).unwrap(), 12).unwrap();
        assert_eq!(
            sharder.shard_of(Token {
                value: -9219783007514621794
            }),
            3
        );
        assert_eq!(
            sharder.shard_of(Token {
                value: 9222582454147032830
            }),
            3
        );
    }

    fn sharding_options(shard: u16, nr_shards: u16) -> HashMap<String, Vec<String>> {
        [
            (SHARD_ENTRY.to_owned(), vec![shard.to_string()]),
            (NR_SHARDS_ENTRY.to_owned(), vec![nr_shards.to_string()]),
            (MSB_IGNORE_ENTRY.to_owned(), vec!["12".to_owned()]),
        ]
        .into()
    }

    #[test]
    fn shard_info_rejects_out_of_range_shard_ids() {
        setup_tracing();

        for shard in [4, 5] {
            let options = sharding_options(shard, 4);
            let error = ShardInfo::try_from(&options).unwrap_err();

            assert!(matches!(
                error,
                ShardingError::ShardIdOutOfRange {
                    shard: rejected_shard,
                    nr_shards: 4,
                } if rejected_shard == shard
            ));
        }
    }

    #[test]
    fn shard_info_constructor_rejects_out_of_range_shard_ids() {
        setup_tracing();

        let nr_shards = ShardCount::new(4).unwrap();
        let error = ShardInfo::new(4, nr_shards, 12).unwrap_err();

        assert!(matches!(
            error,
            ShardingError::ShardIdOutOfRange {
                shard: 4,
                nr_shards: 4,
            }
        ));
    }

    #[test]
    fn shard_info_accepts_highest_valid_shard_id() {
        setup_tracing();

        let options = sharding_options(3, 4);
        let shard_info = ShardInfo::try_from(&options).unwrap();

        assert_eq!(shard_info.shard, 3);
        assert_eq!(shard_info.nr_shards, ShardCount::new(4).unwrap());
        assert_eq!(shard_info.msb_ignore, 12);
    }

    #[test]
    fn source_port_choices_match_filtered_range_up_to_rotation() {
        for count in [1, 2, 7, 512, u16::MAX] {
            let sharder = Sharder::new(ShardCount::new(count).unwrap(), 0).unwrap();
            for shard in [0, count / 2, count - 1] {
                for (start, end) in [(1024, 1024), (1024, 1056), (65400, 65535), (65535, 65535)] {
                    let range = ShardAwarePortRange::new(start..=end).unwrap();
                    let mut expected: Vec<_> =
                        (start..=end).filter(|p| p % count == shard).collect();
                    let chosen =
                        sharder.draw_source_port_for_shard_from_range(shard.into(), &range);
                    let iterated: Vec<_> = sharder
                        .iter_source_ports_for_shard_from_range(shard.into(), &range)
                        .collect();
                    assert_eq!(iterated.len(), expected.len());
                    if expected.is_empty() {
                        assert_eq!(chosen, None);
                    } else {
                        assert!(expected.contains(&chosen.unwrap()));
                        let pivot = expected.iter().position(|p| *p == iterated[0]).unwrap();
                        expected.rotate_left(pivot);
                        assert_eq!(iterated, expected);
                    }
                }
            }
        }
    }

    #[test]
    fn test_iter_source_ports_for_shard() {
        setup_tracing();

        fn test_helper<F, I>(nr_shards: u16, port_range: ShardAwarePortRange, get_iter: F)
        where
            F: Fn(&Sharder, Shard) -> I,
            I: Iterator<Item = u16>,
        {
            let max_port_num = port_range.0.end();
            let min_port_num = port_range.0.start();

            let sharder = Sharder::new(ShardCount::new(nr_shards).unwrap(), 12).unwrap();

            // Test for each shard
            for shard in 0..nr_shards {
                // Find lowest port for this shard
                let mut lowest_port = *min_port_num;
                while lowest_port % nr_shards != shard {
                    lowest_port += 1;
                }

                // Find total number of ports the iterator should return
                let possible_ports_number: usize =
                    ((max_port_num - lowest_port) / nr_shards + 1).into();

                let port_iter = get_iter(&sharder, shard.into());

                let mut returned_ports: HashSet<u16> = HashSet::new();
                for port in port_iter {
                    assert!(!returned_ports.contains(&port)); // No port occurs two times
                    assert!(port % nr_shards == shard); // Each port maps to this shard

                    returned_ports.insert(port);
                }

                // Numbers of ports returned matches the expected value
                assert_eq!(returned_ports.len(), possible_ports_number);
            }
        }

        // Test of public method (with default range)
        {
            test_helper(
                4,
                ShardAwarePortRange::EPHEMERAL_PORT_RANGE,
                |sharder, shard| sharder.iter_source_ports_for_shard(shard),
            );
        }

        // Test of private method with some custom port range.
        {
            let port_range = ShardAwarePortRange::new(21371..=42424).unwrap();
            test_helper(4, port_range.clone(), |sharder, shard| {
                sharder.iter_source_ports_for_shard_from_range(shard, &port_range)
            });
        }
    }

    #[test]
    fn test_iter_source_ports_for_shard_from_too_small_range_is_empty() {
        let sharder = Sharder::new(ShardCount::new(4).unwrap(), 12).unwrap();
        let port_range = ShardAwarePortRange::new(49152..=49152).unwrap();

        let ports: Vec<u16> = sharder
            .iter_source_ports_for_shard_from_range(1, &port_range)
            .collect();

        assert!(ports.is_empty());
    }

    #[test]
    fn invalid_or_unreachable_shard_has_no_source_ports() {
        let sharder = Sharder::new(ShardCount::new(40000).unwrap(), 12).unwrap();
        for shard in [30000, 40000, 65536, Shard::MAX] {
            assert_eq!(sharder.draw_source_port_for_shard(shard), None);
            assert_eq!(sharder.iter_source_ports_for_shard(shard).next(), None);
        }
    }

    #[test]
    fn rejects_out_of_range_shifts_from_callers_and_server() {
        let count = ShardCount::new(4).unwrap();
        assert_eq!(Sharder::new(count, 63).unwrap().msb_ignore(), 63);
        for shift in 64..=u8::MAX {
            assert!(Sharder::new(count, shift).is_none());
            let mut options = sharding_options(1, 4);
            options.insert(MSB_IGNORE_ENTRY.to_owned(), vec![shift.to_string()]);
            assert!(matches!(
                ShardInfo::try_from(&options),
                Err(ShardingError::InvalidMsbIgnore(bits)) if bits == shift
            ));
        }
    }
}
