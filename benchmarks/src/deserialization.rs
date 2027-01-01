//! Building blocks for the CQL value deserialization benchmarks.
//!
//! Unlike the request scenarios, these do not talk to a cluster: a value is
//! serialized into its wire form once during setup, and the measured loop only
//! deserializes it. The request path allocates hundreds of times per request,
//! which would drown out the deserialization path's own cost.

use std::hint::black_box;

use scylla::deserialize::FrameSlice;
use scylla::deserialize::value::DeserializeValue;
use scylla::frame::response::result::ColumnType;
use scylla::serialize::value::SerializeValue;
use scylla::serialize::writers::CellWriter;

use crate::value::TypedValue;

/// A CQL value in its serialized wire form together with the CQL type it was
/// serialized against - exactly the pair that
/// [`DeserializeValue::deserialize`] consumes.
pub struct SerializedValue {
    typ: ColumnType<'static>,
    bytes: Vec<u8>,
}

impl SerializedValue {
    /// Serializes `value` into its wire form.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new<V: SerializeValue>(value: TypedValue<V>) -> anyhow::Result<Self> {
        // `new_without_size` because `deserialize` is given the cell contents,
        // without the length prefix that precedes them in a frame.
        let mut bytes = Vec::new();
        value
            .value
            .serialize(&value.typ, CellWriter::new_without_size(&mut bytes))?;
        Ok(Self {
            typ: value.typ,
            bytes,
        })
    }

    /// Deserializes the value into `T` `n` times.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn deserialize_n<T>(&self, n: usize) -> anyhow::Result<()>
    where
        T: for<'a> DeserializeValue<'a, 'a>,
    {
        for _ in 0..n {
            let value = T::deserialize(&self.typ, Some(FrameSlice::new_borrowed(&self.bytes)))?;
            black_box(value);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scylla::frame::response::result::NativeType;

    #[test]
    fn decodes_an_unprefixed_int_and_reports_truncation() {
        let mut cell = SerializedValue::new(TypedValue {
            typ: ColumnType::Native(NativeType::Int),
            value: 0x1234_5678_i32,
        })
        .unwrap();
        assert_eq!(cell.bytes, [0x12, 0x34, 0x56, 0x78]);
        cell.deserialize_n::<i32>(2).unwrap();
        cell.bytes.pop();
        cell.deserialize_n::<i32>(0).unwrap();
        assert!(cell.deserialize_n::<i32>(1).is_err());
    }
}
