//! Contains types and traits used for safe serialization of values for a CQL statement.

// Note: When editing above doc-comment edit the corresponding comment on
// re-export module in scylla crate too.

use thiserror::Error;

use super::row::SerializedValues;
use crate::frame::types::unsigned_vint_encode;

/// An interface that facilitates writing values for a CQL query.
pub struct RowWriter<'buf> {
    // Buffer that this value should be serialized to.
    buf: &'buf mut Vec<u8>,

    // Number of values written so far.
    value_count: usize,
}

impl<'buf> RowWriter<'buf> {
    /// Creates a new row writer based on an existing Vec.
    ///
    /// The newly created row writer will append data to the end of the vec.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(buf: &'buf mut Vec<u8>) -> Self {
        Self {
            buf,
            value_count: 0,
        }
    }

    /// Returns the number of values that were written so far.
    ///
    /// Note that the protocol allows at most u16::MAX to be written into a query,
    /// but the writer's interface allows more to be written.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == self.value_count))]
    pub fn value_count(&self) -> usize {
        self.value_count
    }

    /// Appends a new value to the sequence and returns an object that allows
    /// to fill it in.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn make_cell_writer(&mut self) -> CellWriter<'_> {
        self.value_count = self.value_count.saturating_add(1);
        CellWriter::new(self.buf)
    }

    /// Appends the values from an existing [`SerializedValues`] object to the
    /// current `RowWriter`.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn append_serialize_row(&mut self, sv: &SerializedValues) {
        self.value_count = self.value_count.saturating_add(sv.element_count() as usize);
        self.buf.extend_from_slice(sv.get_contents())
    }
}

/// Represents a handle to a CQL value that needs to be written into.
///
/// The writer can either be transformed into a ready value right away
/// (via [`set_null`](CellWriter::set_null),
/// [`set_unset`](CellWriter::set_unset)
/// or [`set_value`](CellWriter::set_value) or transformed into
/// the [`CellValueBuilder`] in order to gradually initialize
/// the value when the contents are not available straight away.
///
/// After the value is fully initialized, the handle is consumed and
/// a [`WrittenCellProof`] object is returned
/// in its stead. This is a type-level proof that the value was fully initialized
/// and is used in [`SerializeValue::serialize`](`super::value::SerializeValue::serialize`)
/// in order to enforce the implementer to fully initialize the provided handle
/// to CQL value.
///
/// Dropping this type without calling any of its methods will result
/// in nothing being written.
pub struct CellWriter<'buf> {
    buf: &'buf mut Vec<u8>,
    size_prefix: SizePrefix,
}

/// How the size of a value is written before its contents.
#[derive(Clone, Copy)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
enum SizePrefix {
    /// An `[int]`, as for values of a row or elements of a collection.
    Int,
    /// An `[unsigned vint]`, as for variable-length elements of a vector.
    UnsignedVint,
    /// No size, as for fixed-length elements of a vector.
    Omitted,
}

impl<'buf> CellWriter<'buf> {
    /// Creates a new cell writer based on an existing Vec.
    ///
    /// The newly created row writer will append data to the end of the vec.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new(buf: &'buf mut Vec<u8>) -> Self {
        Self {
            buf,
            size_prefix: SizePrefix::Int,
        }
    }

    // Creates a new cell writer based on an existing Vec, without writing size.
    ///
    /// The newly created row writer will append data to the end of the vec.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new_without_size(buf: &'buf mut Vec<u8>) -> Self {
        Self {
            buf,
            size_prefix: SizePrefix::Omitted,
        }
    }

    // Not public: a value with a vint size is only ever an element of a vector,
    // written with `CellValueBuilder::make_sub_writer_with_vint_size`.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn new_with_vint_size(buf: &'buf mut Vec<u8>) -> Self {
        Self {
            buf,
            size_prefix: SizePrefix::UnsignedVint,
        }
    }

    /// Sets this value to be null, consuming this object.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_null(self) -> WrittenCellProof<'buf> {
        self.buf.extend_from_slice(&(-1i32).to_be_bytes());
        WrittenCellProof::new()
    }

    /// Sets this value to represent an unset value, consuming this object.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_unset(self) -> WrittenCellProof<'buf> {
        self.buf.extend_from_slice(&(-2i32).to_be_bytes());
        WrittenCellProof::new()
    }

    /// Sets this value to a non-zero, non-unset value with given contents.
    ///
    /// Prefer this to [`into_value_builder`](CellWriter::into_value_builder)
    /// if you have all of the contents of the value ready up front (e.g. for
    /// fixed size types).
    ///
    /// Fails if the contents size overflows the maximum allowed CQL cell size
    /// (which is i32::MAX).
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn set_value(self, contents: &[u8]) -> Result<WrittenCellProof<'buf>, CellOverflowError> {
        let value_len: i32 = contents.len().try_into().map_err(|_| CellOverflowError)?;
        match self.size_prefix {
            SizePrefix::Int => self.buf.extend_from_slice(&value_len.to_be_bytes()),
            SizePrefix::UnsignedVint => unsigned_vint_encode(contents.len() as u64, self.buf),
            SizePrefix::Omitted => {}
        }
        self.buf.extend_from_slice(contents);
        Ok(WrittenCellProof::new())
    }

    /// Turns this writter into a [`CellValueBuilder`] which can be used
    /// to gradually initialize the CQL value.
    ///
    /// This method should be used if you don't have all of the data
    /// up front, e.g. when serializing compound types such as collections
    /// or UDTs.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn into_value_builder(self) -> CellValueBuilder<'buf> {
        CellValueBuilder::new(self.buf, self.size_prefix)
    }
}

/// Allows appending bytes to a non-null, non-unset cell.
///
/// This object needs to be dropped in order for the value to be correctly
/// serialized. Failing to drop this value will result in a payload that will
/// not be parsed by the database correctly, but otherwise should not cause
/// data to be misinterpreted.
pub struct CellValueBuilder<'buf> {
    // Buffer that this value should be serialized to.
    buf: &'buf mut Vec<u8>,

    // Starting position of the value in the buffer.
    starting_pos: usize,

    // How the size of the value is written.
    size_prefix: SizePrefix,
}

impl<'buf> CellValueBuilder<'buf> {
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn new(buf: &'buf mut Vec<u8>, size_prefix: SizePrefix) -> Self {
        let starting_pos = buf.len();
        match size_prefix {
            // "Length" of a [bytes] frame can either be a non-negative i32,
            // -1 (null) or -2 (not set). Push an invalid value here. It will be
            // overwritten eventually either by set_null, set_unset or Drop.
            // If the CellSerializer is not dropped as it should, this will trigger
            // an error on the DB side and the serialized data
            // won't be misinterpreted.
            SizePrefix::Int => buf.extend_from_slice(&(-3i32).to_be_bytes()),
            // The size is only known once the value is written. A byte is set
            // aside for it, as most values are shorter than 128 bytes and so
            // have a one-byte size; `finish` moves longer values to make room.
            // Not `push`: see `write_vint_size`.
            SizePrefix::UnsignedVint => buf.extend_from_slice(&[0]),
            SizePrefix::Omitted => {}
        }
        Self {
            buf,
            starting_pos,
            size_prefix,
        }
    }

    /// Appends raw bytes to this cell.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn append_bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Appends a sub-value to the end of the current contents of the cell
    /// and returns an object that allows to fill it in.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn make_sub_writer(&mut self) -> CellWriter<'_> {
        CellWriter::new(self.buf)
    }

    /// Appends a sub-value to the end of the current contents of the cell
    /// and returns an object that allows to fill it in, without writing size.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn make_sub_writer_without_size(&mut self) -> CellWriter<'_> {
        CellWriter::new_without_size(self.buf)
    }

    /// Appends a sub-value to the end of the current contents of the cell
    /// and returns an object that allows to fill it in, with its size written
    /// as an [unsigned vint] (not the CQL `varint` type). This is how vectors
    /// encode elements of variable-length types.
    ///
    /// [unsigned vint]: https://github.com/scylladb/scylladb/blob/master/vint-serialization.hh
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn make_sub_writer_with_vint_size(&mut self) -> CellWriter<'_> {
        CellWriter::new_with_vint_size(self.buf)
    }

    /// Finishes serializing the value.
    ///
    /// Fails if the constructed cell size overflows the maximum allowed
    /// CQL cell size (which is i32::MAX).
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn finish(self) -> Result<WrittenCellProof<'buf>, CellOverflowError> {
        match self.size_prefix {
            SizePrefix::Int => {
                let value_len: i32 = self
                    .buf
                    .len()
                    .saturating_sub(self.starting_pos)
                    .saturating_sub(4)
                    .try_into()
                    .map_err(|_| CellOverflowError)?;
                if let Some(hdr) = self
                    .starting_pos
                    .checked_add(4)
                    .and_then(|end| self.buf.get_mut(self.starting_pos..end))
                {
                    hdr.copy_from_slice(&value_len.to_be_bytes());
                }
            }
            SizePrefix::UnsignedVint => Self::write_vint_size(self.buf, self.starting_pos)?,
            SizePrefix::Omitted => {}
        }
        Ok(WrittenCellProof::new())
    }

    // `#[cold]` keeps this function out of `finish`, so that `finish` stays
    // small enough to be inlined into serializers.
    //
    // `#[inline]` isn't for inlining here: it compiles a copy of this function
    // into every crate and codegen unit that calls it. This helps in two ways:
    // - The vint encoder is inlined into that copy, which makes vector
    //   elements that use this function faster.
    // - With several codegen units per crate, callers see the body, so they
    //   know it doesn't keep a pointer to the buffer. Otherwise serializers
    //   would reload the buffer's length after every write, as they do after
    //   passing the buffer to `Vec::push`'s growth path in the standard library.
    #[cold]
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn write_vint_size(buf: &mut Vec<u8>, starting_pos: usize) -> Result<(), CellOverflowError> {
        // `new` set aside one byte at `starting_pos` for the size, and the
        // contents follow it.
        let contents_start = starting_pos.checked_add(1).ok_or(CellOverflowError)?;
        let value_len = buf
            .len()
            .checked_sub(contents_start)
            .ok_or(CellOverflowError)?;
        // A cell can't be longer than i32::MAX, whatever its size prefix.
        i32::try_from(value_len).map_err(|_| CellOverflowError)?;

        // An unsigned vint takes at most 9 bytes.
        let mut size = [0; 9];
        let mut unused = size.as_mut_slice();
        unsigned_vint_encode(value_len as u64, &mut unused);
        let unused_len = unused.len();
        let encoded_len = size.len().saturating_sub(unused_len);
        let Some((&first, rest)) = size.get(..encoded_len).and_then(|s| s.split_first()) else {
            return Err(CellOverflowError);
        };

        // The first byte goes in the reserved slot. For longer sizes,
        // append the remaining prefix bytes and rotate just this cell's
        // payload so the prefix ends up immediately before it.
        *buf.get_mut(starting_pos).ok_or(CellOverflowError)? = first;
        if !rest.is_empty() {
            let width = rest.len();
            buf.extend_from_slice(rest);
            let tail = buf.get_mut(contents_start..).ok_or(CellOverflowError)?;
            if width > tail.len() {
                return Err(CellOverflowError);
            }
            tail.rotate_right(width);
        }
        Ok(())
    }
}

/// An object that indicates a type-level proof that something was written
/// by a [`CellWriter`] or [`CellValueBuilder`] with lifetime parameter `'buf`.
///
/// This type is returned by [`set_null`](CellWriter::set_null),
/// [`set_unset`](CellWriter::set_unset),
/// [`set_value`](CellWriter::set_value)
/// and also [`CellValueBuilder::finish`] - generally speaking, after
/// the value is fully initialized and the `CellWriter` is destroyed.
///
/// The purpose of this type is to enforce the contract of
/// [`SerializeValue::serialize`](super::value::SerializeValue::serialize): either
/// the method succeeds and returns a proof that it serialized itself
/// into the given value, or it fails and returns an error or panics.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct WrittenCellProof<'buf> {
    /// Using *mut &'buf () is deliberate and makes WrittenCellProof invariant
    /// on the 'buf lifetime parameter.
    /// Ref: <https://doc.rust-lang.org/reference/subtyping.html>
    _phantom: std::marker::PhantomData<*mut &'buf ()>,
}

impl WrittenCellProof<'_> {
    /// A shorthand for creating the proof.
    ///
    /// Do not make it public! It's important that only the row writer defined
    /// in this module is able to create a proof.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn new() -> Self {
        WrittenCellProof {
            _phantom: std::marker::PhantomData,
        }
    }
}

/// There was an attempt to produce a CQL value over the maximum size limit (i32::MAX)
#[derive(Debug, Clone, Copy, Error)]
#[error("CQL cell overflowed the maximum allowed size of 2^31 - 1")]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct CellOverflowError;

#[cfg(test)]
mod tests {
    use super::{CellWriter, RowWriter};

    #[test]
    fn test_cell_writer() {
        let mut data = Vec::new();
        let writer = CellWriter::new(&mut data);
        let mut sub_writer = writer.into_value_builder();
        sub_writer.make_sub_writer().set_null();
        sub_writer
            .make_sub_writer()
            .set_value(&[1, 2, 3, 4])
            .unwrap();
        sub_writer.make_sub_writer().set_unset();
        sub_writer.finish().unwrap();

        assert_eq!(
            data,
            [
                0, 0, 0, 16, // Length of inner data is 16
                255, 255, 255, 255, // Null (encoded as -1)
                0, 0, 0, 4, 1, 2, 3, 4, // Four byte value
                255, 255, 255, 254, // Unset (encoded as -2)
            ]
        );
    }

    #[test]
    fn test_poisoned_appender() {
        let mut data = Vec::new();
        let writer = CellWriter::new(&mut data);
        let _ = writer.into_value_builder();

        assert_eq!(
            data,
            [
                255, 255, 255, 253, // Invalid value
            ]
        );
    }

    #[test]
    fn test_sub_writer_with_vint_size() {
        let mut data = Vec::new();
        let mut builder = CellWriter::new(&mut data).into_value_builder();
        builder
            .make_sub_writer_with_vint_size()
            .set_value(&[1, 2, 3])
            .unwrap();
        builder
            .make_sub_writer_with_vint_size()
            .set_value(&[4; 200])
            .unwrap();
        let mut sub_builder = builder
            .make_sub_writer_with_vint_size()
            .into_value_builder();
        sub_builder.append_bytes(&[5, 6]);
        sub_builder.finish().unwrap();
        // The size of a value of at least 128 bytes doesn't fit in the byte
        // set aside for it.
        let mut sub_builder = builder
            .make_sub_writer_with_vint_size()
            .into_value_builder();
        sub_builder.append_bytes(&[7; 200]);
        sub_builder.finish().unwrap();
        builder.finish().unwrap();

        let mut expected = 411i32.to_be_bytes().to_vec(); // Length of inner data
        expected.extend_from_slice(&[3, 1, 2, 3]);
        expected.extend_from_slice(&[128, 200]);
        expected.extend_from_slice(&[4; 200]);
        expected.extend_from_slice(&[2, 5, 6]);
        expected.extend_from_slice(&[128, 200]);
        expected.extend_from_slice(&[7; 200]);
        assert_eq!(data, expected);
    }

    #[test]
    fn vint_prefix_matches_the_direct_writer_at_width_changes() {
        for len in [0, 1, 127, 128, 129, 16383, 16384, 16385] {
            let payload: Vec<_> = (0..len).map(|n| n as u8).collect();
            let mut expected = vec![3, 1, 2, 3];
            let mut actual = expected.clone();
            CellWriter::new_with_vint_size(&mut expected)
                .set_value(&payload)
                .unwrap();
            let mut cell = CellWriter::new_with_vint_size(&mut actual).into_value_builder();
            cell.append_bytes(&payload);
            cell.finish().unwrap();
            assert_eq!(actual, expected, "cell length {len}");
        }
    }

    #[test]
    fn test_row_writer() {
        let mut data = Vec::new();
        let mut writer = RowWriter::new(&mut data);
        writer.make_cell_writer().set_null();
        writer.make_cell_writer().set_value(&[1, 2, 3, 4]).unwrap();
        writer.make_cell_writer().set_unset();

        assert_eq!(
            data,
            [
                255, 255, 255, 255, // Null (encoded as -1)
                0, 0, 0, 4, 1, 2, 3, 4, // Four byte value
                255, 255, 255, 254, // Unset (encoded as -2)
            ]
        )
    }
}
