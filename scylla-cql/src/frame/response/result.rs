//! CQL protocol-level representation of a `RESULT` response.

use crate::deserialize::result::{RawRowIterator, TypedRowIterator};
use crate::deserialize::row::DeserializeRow;
use crate::deserialize::{FrameSlice, TypeCheckError};
use crate::frame::frame_errors::CustomTypeParseError;
use crate::frame::frame_errors::{
    ColumnSpecParseError, ColumnSpecParseErrorKind, CqlResultParseError, CqlTypeParseError,
    LowLevelDeserializationError, PreparedMetadataParseError, PreparedParseError,
    ResultMetadataAndRowsCountParseError, ResultMetadataParseError, SchemaChangeEventParseError,
    SetKeyspaceParseError, TableSpecParseError,
};
use crate::frame::protocol_features::ProtocolFeatures;
use crate::frame::request::query::PagingStateResponse;
use crate::frame::response::event::SchemaChangeEvent;
use crate::frame::types;
use bytes::Bytes;
use std::borrow::Cow;
use std::sync::{Arc, LazyLock};
use std::{result::Result as StdResult, str};

/// Represents a CQL `RESULT::SetKeyspace` response.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct SetKeyspace {
    /// The name of the keyspace that was set as an effect
    /// of the executed request.
    pub keyspace_name: String,
}

/// Represents a CQL `RESULT::Prepared` response,
/// which is sent in response to a `PREPARE` request.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct Prepared {
    /// ID of the prepared statement.
    pub id: Bytes,
    /// Metadata about the bound values which need to be provided
    /// by the driver when the prepared statement is executed.
    pub prepared_metadata: PreparedMetadata,
    /// Metadata about the result set which will be returned
    /// by the server when the prepared statement is executed.
    pub result_metadata: ResultMetadata<'static>,
}

/// Represents a CQL `RESULT::SchemaChange` response,
/// which indicates that a schema changed as an effect
/// of the executed request.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct SchemaChange {
    /// Event that describes the schema change.
    pub event: SchemaChangeEvent,
}

pub use scylla_cql_core::frame::response::result::{
    CollectionType, ColumnSpec, ColumnType, NativeType, PartitionKeyIndex, PreparedMetadata,
    TableSpec, UserDefinedType,
};

pub mod cow_bytes {
    use bytes::Bytes;

    /// Represents a byte slice that can be either borrowed or owned.
    /// We can't use FrameSlice, because it doesn't have owned variant,
    /// and also `types::` functions operate on raw slices.
    //TODO: Consider using FrameSlice here (requires significant refactor).
    #[derive(Debug, Clone, Eq)]
    #[non_exhaustive]
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    pub enum CowBytes<'a> {
        Borrowed(&'a [u8]),
        Owned(Bytes),
    }

    impl PartialEq<CowBytes<'_>> for CowBytes<'_> {
        #[cpp_contracts_macros::contract(ensures(true))]
        fn eq(&self, other: &CowBytes<'_>) -> bool {
            self.as_ref() == other.as_ref()
        }
    }

    impl<'a> From<&'a [u8]> for CowBytes<'a> {
        #[cpp_contracts_macros::contract(ensures(true))]
        fn from(bytes: &'a [u8]) -> Self {
            CowBytes::Borrowed(bytes)
        }
    }

    impl CowBytes<'_> {
        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn into_owned(self) -> CowBytes<'static> {
            match self {
                CowBytes::Borrowed(bytes) => CowBytes::Owned(Bytes::copy_from_slice(bytes)),
                CowBytes::Owned(bytes) => CowBytes::Owned(bytes),
            }
        }
    }

    impl AsRef<[u8]> for CowBytes<'_> {
        #[cpp_contracts_macros::contract(ensures(true))]
        fn as_ref(&self) -> &[u8] {
            match self {
                CowBytes::Borrowed(bytes) => bytes,
                CowBytes::Owned(bytes) => bytes,
            }
        }
    }
}

/// Metadata of a result set.
///
/// Includes the number of columns and their specifications.
#[derive(Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct ResultMetadata<'a> {
    id: Option<cow_bytes::CowBytes<'a>>,
    col_count: usize,
    // A boxed slice is smaller than a `Vec`, and the specs never change after
    // parsing. The parsed `Vec`s have exact capacity, so converting doesn't
    // reallocate.
    col_specs: Box<[ColumnSpec<'a>]>,
}

impl<'a> ResultMetadata<'a> {
    /// Retrieves the ID of the result set.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn id(&self) -> Option<&[u8]> {
        self.id.as_ref().map(|id| id.as_ref())
    }

    /// Retrieves the number of columns in the result set.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == self.col_count))]
    pub fn col_count(&self) -> usize {
        self.col_count
    }

    /// Retrieves the specifications of the columns in the result set.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn col_specs(&self) -> &[ColumnSpec<'a>] {
        &self.col_specs
    }

    /// Creates a new mock empty [ResultMetadata] with 0 columns.
    /// Used only for testing purposes.
    // Preferred to implementing Default, because users shouldn't be encouraged to create
    // empty ResultMetadata.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn mock_empty() -> Self {
        Self {
            id: None,
            col_count: 0,
            col_specs: Box::default(),
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn into_owned(self) -> ResultMetadata<'static> {
        ResultMetadata {
            id: self.id.map(|id| id.into_owned()),
            col_count: self.col_count,
            col_specs: self
                .col_specs
                .into_iter()
                .map(|spec| spec.into_owned())
                .collect(),
        }
    }
}

/// Versatile container for [ResultMetadata]. Allows 2 types of ownership
/// of `ResultMetadata`:
/// 1. owning it in a borrowed form, self-borrowed from the RESULT:Rows frame;
/// 2. sharing ownership of metadata cached in PreparedStatement.
#[derive(Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) enum ResultMetadataHolder {
    /// [ResultMetadata] that is self-borrowed from the RESULT:Rows frame.
    ///
    /// Boxed, because the container is several times larger than the other
    /// variant, and every RESULT:Rows response holds a [ResultMetadataHolder].
    /// The box allocates only for responses that carry metadata, which already
    /// allocate its column specs. Responses to prepared statements usually don't
    /// carry it, if the server supports ScyllaDB's metadata id extension or cached
    /// result metadata is enabled.
    SelfBorrowed(Box<SelfBorrowedMetadataContainer>),
    /// [ResultMetadata] that is shared and cached in PreparedStatement.
    SharedCached(Arc<ResultMetadata<'static>>),
}

impl ResultMetadataHolder {
    /// Returns reference to the stored [ResultMetadata].
    ///
    /// Note that [ResultMetadataHolder] cannot implement [Deref](std::ops::Deref),
    /// because `Deref` does not permit that `Deref::Target`'s lifetime depend on
    /// lifetime of `&self`.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn inner(&self) -> &ResultMetadata<'_> {
        match self {
            ResultMetadataHolder::SelfBorrowed(c) => c.metadata(),
            ResultMetadataHolder::SharedCached(s) => s,
        }
    }

    /// Creates an empty [ResultMetadataHolder].
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn mock_empty() -> Self {
        #[cpp_contracts_macros::contract(ensures(true))]
        fn empty_metadata() -> Arc<ResultMetadata<'static>> {
            Arc::new(ResultMetadata::mock_empty())
        }

        // Shared, so only the first call allocates.
        static EMPTY: LazyLock<Arc<ResultMetadata<'static>>> = LazyLock::new(empty_metadata);
        Self::SharedCached(Arc::clone(&EMPTY))
    }
}

#[derive(Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
enum MetadataPresence {
    NoMetadata,
    JustMetadata,
    MetadataWithNewId,
}

mod self_borrowed_metadata {
    use std::ops::Deref;

    use bytes::Bytes;
    use yoke::{Yoke, Yokeable};

    use super::ResultMetadata;

    // A trivial wrapper over Bytes, introduced to circumvent the orphan rule.
    // (neither `bytes` nor `stable_deref_trait` crate wants to implement
    //  `StableDeref` for `Bytes`, so we need a wrapper for that)
    #[derive(Debug, Clone)]
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    struct BytesWrapper {
        inner: Bytes,
    }

    impl Deref for BytesWrapper {
        type Target = [u8];

        #[cpp_contracts_macros::contract(ensures(true))]
        fn deref(&self) -> &Self::Target {
            &self.inner
        }
    }

    // SAFETY:
    // StableDeref requires that a type dereferences to a stable address, even when moved.
    // `Bytes` satisfy this requirement, because they dereference to their heap allocation.
    unsafe impl stable_deref_trait::StableDeref for BytesWrapper {}

    // SAFETY:
    // Citing `CloneableCart`'s docstring:
    // > Safety
    // > This trait is safe to implement on StableDeref types which, once Cloned, point to the same underlying data and retain ownership.
    //
    // `Bytes` satisfy this requirement.
    unsafe impl yoke::CloneableCart for BytesWrapper {}

    // A trivial wrapper over [ResultMetadata], introduced to keep ResultMetadata free of Yoke.
    // This way Yoke does not appear in any public types/APIs.
    #[derive(Debug, Clone, Yokeable)]
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    struct ResultMetadataWrapper<'frame>(ResultMetadata<'frame>);

    /// A container that can be considered an `Arc<ResultMetadata>` with an additional capability
    /// of containing metadata in a borrowed form.
    ///
    /// The borrow comes from the `Bytes` that this container holds internally. Therefore,
    /// the held `ResultMetadata`'s lifetime is covariant with the lifetime of this container
    /// itself.
    #[derive(Debug, Clone)]
    #[cpp_contracts_macros::contract_derives(ensures(true))]
    pub(crate) struct SelfBorrowedMetadataContainer {
        metadata_and_raw_rows: Yoke<ResultMetadataWrapper<'static>, BytesWrapper>,
    }

    impl SelfBorrowedMetadataContainer {
        /// Returns a reference to the contained [ResultMetadata].
        #[cpp_contracts_macros::contract(ensures(true))]
        pub(crate) fn metadata(&self) -> &ResultMetadata<'_> {
            &self.metadata_and_raw_rows.get().0
        }

        // Returns Self (deserialized metadata) and the rest of the bytes,
        // which contain rows count and then rows themselves.
        #[cpp_contracts_macros::contract(ensures(true))]
        pub(super) fn make_deserialized_metadata<F, ErrorT>(
            frame: Bytes,
            deserializer: F,
        ) -> Result<(Self, Bytes), ErrorT>
        where
            // This constraint is modelled after `Yoke::try_attach_to_cart`.
            F: for<'frame> FnOnce(&mut &'frame [u8]) -> Result<ResultMetadata<'frame>, ErrorT>,
        {
            let deserialized_metadata_and_raw_rows: Yoke<
                (ResultMetadataWrapper<'static>, &'static [u8]),
                BytesWrapper,
            > = Yoke::try_attach_to_cart(BytesWrapper { inner: frame }, |mut slice| {
                let metadata = deserializer(&mut slice)?;
                let row_count_and_raw_rows = slice;
                Ok((ResultMetadataWrapper(metadata), row_count_and_raw_rows))
            })?;

            let (_metadata, raw_rows) = deserialized_metadata_and_raw_rows.get();
            let raw_rows_with_count = deserialized_metadata_and_raw_rows
                .backing_cart()
                .inner
                .slice_ref(raw_rows);

            Ok((
                Self {
                    metadata_and_raw_rows: deserialized_metadata_and_raw_rows
                        .map_project(|(metadata, _), _| metadata),
                },
                raw_rows_with_count,
            ))
        }
    }
}
use self_borrowed_metadata::SelfBorrowedMetadataContainer;

use super::custom_type_parser::CustomTypeParser;

/// RESULT:Rows response, in partially serialized form.
///
/// Paging state and metadata are deserialized, rows remain serialized.
#[derive(Debug, Clone)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct DeserializedMetadataAndRawRows {
    metadata: ResultMetadataHolder,
    rows_count: usize,
    raw_rows: Bytes,
    raw_metadata_and_rows_bytes_size: usize,
}

impl DeserializedMetadataAndRawRows {
    /// Returns the metadata associated with this response
    /// (table and column specifications).
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn metadata(&self) -> &ResultMetadata<'_> {
        self.metadata.inner()
    }

    /// Returns the number of rows that the RESULT:Rows contain.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == self.rows_count))]
    pub fn rows_count(&self) -> usize {
        self.rows_count
    }

    /// Returns the serialized size of the raw rows.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn rows_bytes_size(&self) -> usize {
        self.raw_rows.len()
    }

    /// Returns the serialized size of the raw metadata and raw rows.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(result == self.raw_metadata_and_rows_bytes_size))]
    pub fn metadata_and_rows_bytes_size(&self) -> usize {
        self.raw_metadata_and_rows_bytes_size
    }

    /// Creates an empty [DeserializedMetadataAndRawRows].
    // Preferred to implementing Default, because users shouldn't be encouraged to create
    // empty DeserializedMetadataAndRawRows.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn mock_empty() -> Self {
        Self {
            metadata: ResultMetadataHolder::mock_empty(),
            rows_count: 0,
            raw_rows: Bytes::new(),
            raw_metadata_and_rows_bytes_size: 0,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn into_inner(self) -> (ResultMetadataHolder, usize, Bytes) {
        (self.metadata, self.rows_count, self.raw_rows)
    }

    /// Creates a typed iterator over the rows that lazily deserializes
    /// rows in the result.
    ///
    /// Returns Err if the schema of returned result doesn't match R.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn rows_iter<'frame, 'metadata, R: DeserializeRow<'frame, 'metadata>>(
        &'frame self,
    ) -> StdResult<TypedRowIterator<'frame, 'metadata, R>, TypeCheckError>
    where
        'frame: 'metadata,
    {
        let frame_slice = FrameSlice::new(&self.raw_rows);
        let raw = RawRowIterator::new(
            self.rows_count,
            self.metadata.inner().col_specs(),
            frame_slice,
        );
        TypedRowIterator::new(raw)
    }

    /// Allows to retrieve raw rows, without the need for deserialization.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn raw_rows(&self) -> &Bytes {
        &self.raw_rows
    }
}

/// Represents the result of a CQL `RESULT` response.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub enum Result {
    /// A result with no associated data.
    Void,
    /// A result with metadata and rows.
    Rows((DeserializedMetadataAndRawRows, PagingStateResponse)),
    /// A result indicating that a keyspace was set as an effect
    /// of the executed request.
    SetKeyspace(SetKeyspace),
    /// A result indicating that a statement was prepared
    /// as an effect of the `PREPARE` request.
    Prepared(Prepared),
    /// A result indicating that a schema change occurred
    /// as an effect of the executed request.
    SchemaChange(SchemaChange),
}

#[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
fn deser_type_generic<'frame, 'result, StrT: Into<Cow<'result, str>>>(
    buf: &mut &'frame [u8],
    read_string: fn(&mut &'frame [u8]) -> StdResult<StrT, LowLevelDeserializationError>,
    read_custom_type: fn(&'frame str) -> StdResult<ColumnType<'result>, CustomTypeParseError>,
) -> StdResult<ColumnType<'result>, CqlTypeParseError> {
    use ColumnType::*;
    use NativeType::*;
    let id =
        types::read_short(buf).map_err(|err| CqlTypeParseError::TypeIdParseError(err.into()))?;
    Ok(match id {
        0x0000 => {
            let type_str: &'frame str =
                types::read_string(buf).map_err(CqlTypeParseError::CustomTypeNameParseError)?;
            read_custom_type(type_str).map_err(CqlTypeParseError::CustomTypeParseError)?
        }
        0x0001 => Native(Ascii),
        0x0002 => Native(BigInt),
        0x0003 => Native(Blob),
        0x0004 => Native(Boolean),
        0x0005 => Native(Counter),
        0x0006 => Native(Decimal),
        0x0007 => Native(Double),
        0x0008 => Native(Float),
        0x0009 => Native(Int),
        0x000B => Native(Timestamp),
        0x000C => Native(Uuid),
        0x000D => Native(Text),
        0x000E => Native(Varint),
        0x000F => Native(Timeuuid),
        0x0010 => Native(Inet),
        0x0011 => Native(Date),
        0x0012 => Native(Time),
        0x0013 => Native(SmallInt),
        0x0014 => Native(TinyInt),
        0x0015 => Native(Duration),
        0x0020 => Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(deser_type_generic(
                buf,
                read_string,
                read_custom_type,
            )?)),
        },
        0x0021 => Collection {
            frozen: false,
            typ: CollectionType::Map(
                Box::new(deser_type_generic(buf, read_string, read_custom_type)?),
                Box::new(deser_type_generic(buf, read_string, read_custom_type)?),
            ),
        },
        0x0022 => Collection {
            frozen: false,
            typ: CollectionType::Set(Box::new(deser_type_generic(
                buf,
                read_string,
                read_custom_type,
            )?)),
        },
        0x0030 => {
            let keyspace_name =
                read_string(buf).map_err(CqlTypeParseError::UdtKeyspaceNameParseError)?;
            let type_name = read_string(buf).map_err(CqlTypeParseError::UdtNameParseError)?;
            let fields_size: usize = types::read_short(buf)
                .map_err(|err| CqlTypeParseError::UdtFieldsCountParseError(err.into()))?
                .into();

            let mut field_types: Vec<(Cow<'result, str>, ColumnType)> =
                Vec::with_capacity(fields_size);

            for _ in 0..fields_size {
                let field_name =
                    read_string(buf).map_err(CqlTypeParseError::UdtFieldNameParseError)?;
                let field_type = deser_type_generic(buf, read_string, read_custom_type)?;

                field_types.push((field_name.into(), field_type));
            }

            UserDefinedType {
                frozen: false,
                definition: Arc::new(self::UserDefinedType {
                    name: type_name.into(),
                    keyspace: keyspace_name.into(),
                    field_types,
                }),
            }
        }
        0x0031 => {
            let len: usize = types::read_short(buf)
                .map_err(|err| CqlTypeParseError::TupleLengthParseError(err.into()))?
                .into();
            let mut types = Vec::with_capacity(len);
            for _ in 0..len {
                types.push(deser_type_generic(buf, read_string, read_custom_type)?);
            }
            Tuple(types)
        }
        id => {
            return Err(CqlTypeParseError::TypeNotImplemented(id));
        }
    })
}

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_type_borrowed<'frame>(
    buf: &mut &'frame [u8],
) -> StdResult<ColumnType<'frame>, CqlTypeParseError> {
    deser_type_generic(buf, |buf| types::read_string(buf), CustomTypeParser::parse)
}

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_type_owned(buf: &mut &[u8]) -> StdResult<ColumnType<'static>, CqlTypeParseError> {
    deser_type_generic(
        buf,
        |buf| types::read_string(buf).map(ToOwned::to_owned),
        |type_str| CustomTypeParser::parse(type_str).map(|t| t.into_owned()),
    )
}

/// Deserializes a table spec, be it per-column one or a global one,
/// in the borrowed form.
///
/// This function does not allocate.
/// To obtain TableSpec<'static>, use `.into_owned()` on its result.
#[cpp_contracts_macros::contract(ensures(true))]
fn deser_table_spec<'frame>(
    buf: &mut &'frame [u8],
) -> StdResult<TableSpec<'frame>, TableSpecParseError> {
    let ks_name = types::read_string(buf).map_err(TableSpecParseError::MalformedKeyspaceName)?;
    let table_name = types::read_string(buf).map_err(TableSpecParseError::MalformedTableName)?;
    Ok(TableSpec::borrowed(ks_name, table_name))
}

#[cpp_contracts_macros::contract(ensures(true))]
fn mk_col_spec_parse_error(
    col_idx: usize,
    err: impl Into<ColumnSpecParseErrorKind>,
) -> ColumnSpecParseError {
    ColumnSpecParseError::new(col_idx, err.into())
}

#[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
fn deser_col_specs_generic<'frame, 'result>(
    buf: &mut &'frame [u8],
    global_table_spec: Option<TableSpec<'frame>>,
    col_count: usize,
    make_col_spec: fn(&'frame str, ColumnType<'result>, TableSpec<'frame>) -> ColumnSpec<'result>,
    deser_type: fn(&mut &'frame [u8]) -> StdResult<ColumnType<'result>, CqlTypeParseError>,
) -> StdResult<Vec<ColumnSpec<'result>>, ColumnSpecParseError> {
    let mut col_specs = Vec::with_capacity(col_count);
    for col_idx in 0..col_count {
        let table_spec = match global_table_spec {
            // If global table spec was provided, we simply clone it to each column spec.
            Some(ref known_spec) => known_spec.clone(),

            // Else, we deserialize the table spec for a column.
            None => deser_table_spec(buf).map_err(|err| mk_col_spec_parse_error(col_idx, err))?,
        };

        let name = types::read_string(buf).map_err(|err| mk_col_spec_parse_error(col_idx, err))?;
        let typ = deser_type(buf).map_err(|err| mk_col_spec_parse_error(col_idx, err))?;
        let col_spec = make_col_spec(name, typ, table_spec);
        col_specs.push(col_spec);
    }
    Ok(col_specs)
}

/// Deserializes col specs (part of ResultMetadata or PreparedMetadata)
/// in the borrowed form.
///
/// To avoid needless allocations, it is advised to pass `global_table_spec`
/// in the borrowed form, so that cloning it is cheap.
#[cpp_contracts_macros::contract(ensures(true))]
fn deser_col_specs_borrowed<'frame>(
    buf: &mut &'frame [u8],
    global_table_spec: Option<TableSpec<'frame>>,
    col_count: usize,
) -> StdResult<Vec<ColumnSpec<'frame>>, ColumnSpecParseError> {
    deser_col_specs_generic(
        buf,
        global_table_spec,
        col_count,
        ColumnSpec::borrowed,
        deser_type_borrowed,
    )
}

/// Deserializes col specs (part of ResultMetadata or PreparedMetadata)
/// in the owned form.
///
/// To avoid needless allocations, it is advised to pass `global_table_spec`
/// in the borrowed form, so that cloning it is cheap.
#[cpp_contracts_macros::contract(ensures(true))]
fn deser_col_specs_owned<'frame>(
    buf: &mut &'frame [u8],
    global_table_spec: Option<TableSpec<'frame>>,
    col_count: usize,
) -> StdResult<Vec<ColumnSpec<'static>>, ColumnSpecParseError> {
    let result: StdResult<Vec<ColumnSpec<'static>>, ColumnSpecParseError> = deser_col_specs_generic(
        buf,
        global_table_spec,
        col_count,
        |name: &str, typ, table_spec: TableSpec| {
            ColumnSpec::owned(name.to_owned(), typ, table_spec.into_owned())
        },
        deser_type_owned,
    );

    result
}

/// The flags, column count and paging state, which start result metadata.
struct ResultMetadataHeader {
    col_count: usize,
    global_tables_spec: bool,
    metadata_presence: MetadataPresence,
    paging_state: PagingStateResponse,
}

impl ResultMetadataHeader {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn deserialize(
        buf: &mut &[u8],
        features: &ProtocolFeatures,
    ) -> StdResult<Self, ResultMetadataParseError> {
        let flags = types::read_int(buf)
            .map_err(|err| ResultMetadataParseError::FlagsParseError(err.into()))?;
        let global_tables_spec = flags & 0x0001 != 0;
        let has_more_pages = flags & 0x0002 != 0;
        let no_metadata = flags & 0x0004 != 0;
        let metadata_changed = features.scylla_metadata_id_supported && (flags & 0x0008 != 0);

        let metadata_presence = match (no_metadata, metadata_changed) {
            (true, true) => {
                return Err(ResultMetadataParseError::IdPresentForEmptyMetadata);
            }
            (true, false) => MetadataPresence::NoMetadata,
            (false, true) => MetadataPresence::MetadataWithNewId,
            (false, false) => MetadataPresence::JustMetadata,
        };

        let col_count =
            types::read_int_length(buf).map_err(ResultMetadataParseError::ColumnCountParseError)?;

        let raw_paging_state = has_more_pages
            .then(|| {
                types::read_bytes(buf).map_err(ResultMetadataParseError::PagingStateParseError)
            })
            .transpose()?;

        let paging_state = PagingStateResponse::new_from_raw_bytes(raw_paging_state);

        Ok(Self {
            col_count,
            global_tables_spec,
            metadata_presence,
            paging_state,
        })
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_result_metadata(
    buf: &mut &[u8],
    features: &ProtocolFeatures,
) -> StdResult<(ResultMetadata<'static>, PagingStateResponse), ResultMetadataParseError> {
    let ResultMetadataHeader {
        col_count,
        global_tables_spec,
        metadata_presence,
        paging_state,
    } = ResultMetadataHeader::deserialize(buf, features)?;

    let metadata_changed = matches!(metadata_presence, MetadataPresence::MetadataWithNewId);
    let metadata = if matches!(metadata_presence, MetadataPresence::NoMetadata) {
        // The header rules out a new metadata id without metadata.
        ResultMetadata {
            id: None,
            col_count,
            col_specs: Box::default(),
        }
    } else {
        deser_result_metadata_body_owned(buf, col_count, global_tables_spec, metadata_changed)?
    };
    Ok((metadata, paging_state))
}

impl DeserializedMetadataAndRawRows {
    /// Deserializes RESULT:Rows: its metadata and rows count. Keeps rows in the serialized form.
    ///
    /// If metadata is cached (in the PreparedStatement), it is reused (shared) from cache
    /// instead of deserializing.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn deserialize(
        mut frame: Bytes,
        cached_metadata: Option<&Arc<ResultMetadata<'static>>>,
        features: &ProtocolFeatures,
    ) -> StdResult<(Self, PagingStateResponse), ResultMetadataAndRowsCountParseError> {
        let ResultMetadataHeader {
            col_count,
            global_tables_spec,
            metadata_presence,
            paging_state,
        } = types::parse_prefix(&mut frame, |buf| {
            ResultMetadataHeader::deserialize(buf, features)
        })?;
        let no_metadata = matches!(metadata_presence, MetadataPresence::NoMetadata);

        let raw_metadata_and_rows_bytes_size = frame.len();
        let (metadata_deserialized, row_count_and_raw_rows) = match cached_metadata {
            Some(cached) if no_metadata => {
                // Server sent no metadata, but we have metadata cached. This means that we asked the server
                // not to send metadata in the response as an optimization. We use cached metadata instead.
                (
                    ResultMetadataHolder::SharedCached(Arc::clone(cached)),
                    frame,
                )
            }
            None if no_metadata => {
                // Server sent no metadata and we have no metadata cached. Having no metadata cached,
                // we wouldn't have asked the server for skipping metadata. Therefore, this is most probably
                // not a SELECT, because in such case the server would send empty metadata both in Prepared
                // and in Result responses.
                (ResultMetadataHolder::mock_empty(), frame)
            }
            Some(_) | None => {
                // Two possibilities:
                // 1) no cached_metadata provided. Server is supposed to provide the result metadata.
                // 2) cached metadata present (so we should have asked for skipping metadata),
                //    but the server sent result metadata anyway.
                // In case 1 we have to deserialize result metadata. In case 2 we choose to do that,
                // too, because it's suspicious, so we had better use the new metadata just in case.
                // Also, we simply need to advance the buffer pointer past metadata, and this requires
                // parsing metadata.

                let metadata_changed =
                    matches!(metadata_presence, MetadataPresence::MetadataWithNewId);
                let (metadata_container, raw_rows_with_count) =
                    self_borrowed_metadata::SelfBorrowedMetadataContainer::make_deserialized_metadata(
                        frame,
                        |buf| {
                            deser_result_metadata_body_borrowed(
                                buf,
                                col_count,
                                global_tables_spec,
                                metadata_changed,
                            )
                        },
                    )?;
                (
                    ResultMetadataHolder::SelfBorrowed(Box::new(metadata_container)),
                    raw_rows_with_count,
                )
            }
        };

        let mut raw_rows = row_count_and_raw_rows;
        let rows_count = types::parse_prefix(&mut raw_rows, types::read_int_length)
            .map_err(ResultMetadataAndRowsCountParseError::RowsCountParseError)?;

        let rows = Self {
            metadata: metadata_deserialized,
            rows_count,
            raw_rows,
            raw_metadata_and_rows_bytes_size,
        };

        Ok((rows, paging_state))
    }
}

/// [`deser_col_specs_borrowed`] or [`deser_col_specs_owned`].
type DeserColSpecs<'frame, 'result> =
    fn(
        &mut &'frame [u8],
        Option<TableSpec<'frame>>,
        usize,
    ) -> StdResult<Vec<ColumnSpec<'result>>, ColumnSpecParseError>;

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_result_metadata_body_generic<'frame, 'result>(
    buf: &mut &'frame [u8],
    col_count: usize,
    global_tables_spec: bool,
    metadata_changed: bool,
    make_id: fn(&'frame [u8]) -> cow_bytes::CowBytes<'result>,
    deser_col_specs: DeserColSpecs<'frame, 'result>,
) -> StdResult<ResultMetadata<'result>, ResultMetadataParseError> {
    let new_metadata_id = metadata_changed
        .then(|| {
            types::read_short_bytes(buf).map_err(ResultMetadataParseError::NewMetadataIdParseError)
        })
        .transpose()?
        .map(make_id);
    let global_table_spec = global_tables_spec
        .then(|| deser_table_spec(buf))
        .transpose()?;

    let col_specs = deser_col_specs(buf, global_table_spec, col_count)?;

    Ok(ResultMetadata {
        id: new_metadata_id,
        col_count,
        col_specs: col_specs.into_boxed_slice(),
    })
}

/// Deserializes the result metadata that follows its header, in the borrowed form.
#[cpp_contracts_macros::contract(ensures(true))]
fn deser_result_metadata_body_borrowed<'frame>(
    buf: &mut &'frame [u8],
    col_count: usize,
    global_tables_spec: bool,
    metadata_changed: bool,
) -> StdResult<ResultMetadata<'frame>, ResultMetadataParseError> {
    deser_result_metadata_body_generic(
        buf,
        col_count,
        global_tables_spec,
        metadata_changed,
        cow_bytes::CowBytes::Borrowed,
        deser_col_specs_borrowed,
    )
}

/// Deserializes the result metadata that follows its header, in the owned form.
#[cpp_contracts_macros::contract(ensures(true))]
fn deser_result_metadata_body_owned(
    buf: &mut &[u8],
    col_count: usize,
    global_tables_spec: bool,
    metadata_changed: bool,
) -> StdResult<ResultMetadata<'static>, ResultMetadataParseError> {
    deser_result_metadata_body_generic(
        buf,
        col_count,
        global_tables_spec,
        metadata_changed,
        |id| cow_bytes::CowBytes::from(id).into_owned(),
        deser_col_specs_owned,
    )
}

#[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
fn deser_prepared_metadata(
    buf: &mut &[u8],
) -> StdResult<PreparedMetadata, PreparedMetadataParseError> {
    let flags = types::read_int(buf)
        .map_err(|err| PreparedMetadataParseError::FlagsParseError(err.into()))?;
    let global_tables_spec = flags & 0x0001 != 0;

    let col_count =
        types::read_int_length(buf).map_err(PreparedMetadataParseError::ColumnCountParseError)?;

    let pk_count: usize =
        types::read_int_length(buf).map_err(PreparedMetadataParseError::PkCountParseError)?;

    // Bind markers and their positions are represented by u16. Validate
    // before allocating or narrowing, then emit the entries in marker order.
    if pk_count > col_count || pk_count > 1 << 16 {
        return Err(PreparedMetadataParseError::InvalidPartitionKey);
    }
    let slots = if pk_count == 0 {
        0
    } else {
        col_count.min(1 << 16)
    };
    let mut by_marker = vec![None; slots];
    for sequence in 0..pk_count {
        let index = types::read_short(buf)
            .map_err(|err| PreparedMetadataParseError::PkIndexParseError(err.into()))?;
        let slot = by_marker
            .get_mut(usize::from(index))
            .ok_or(PreparedMetadataParseError::InvalidPartitionKey)?;
        if slot.is_some() {
            return Err(PreparedMetadataParseError::InvalidPartitionKey);
        }
        *slot = Some(PartitionKeyIndex {
            index,
            sequence: sequence as u16,
        });
    }
    let pk_indexes = by_marker.into_iter().flatten().collect();

    let global_table_spec = global_tables_spec
        .then(|| deser_table_spec(buf))
        .transpose()?;

    let col_specs = deser_col_specs_owned(buf, global_table_spec, col_count)?;

    Ok(PreparedMetadata {
        flags,
        col_count,
        pk_indexes,
        col_specs,
    })
}

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_set_keyspace(buf: &mut &[u8]) -> StdResult<SetKeyspace, SetKeyspaceParseError> {
    let keyspace_name = types::read_string(buf)?.to_string();

    Ok(SetKeyspace { keyspace_name })
}

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_prepared(
    buf: &mut &[u8],
    features: &ProtocolFeatures,
) -> StdResult<Prepared, PreparedParseError> {
    let id = types::read_short_bytes(buf)
        .map_err(PreparedParseError::IdParseError)?
        .to_owned()
        .into();
    let result_metadata_id = features
        .scylla_metadata_id_supported
        .then(|| {
            let id = types::read_short_bytes(buf)
                .map_err(PreparedParseError::ResultMetadataIdParseError)?;
            Ok(id)
        })
        .transpose()?
        .map(|x| cow_bytes::CowBytes::from(x).into_owned());

    let prepared_metadata =
        deser_prepared_metadata(buf).map_err(PreparedParseError::PreparedMetadataParseError)?;
    let (mut result_metadata, paging_state_response) = deser_result_metadata(buf, features)
        .map_err(PreparedParseError::ResultMetadataParseError)?;
    // It makes more sense to use the field from prepared, rather than from result metadata stored in prepared.
    result_metadata.id = result_metadata_id;
    if let PagingStateResponse::HasMorePages { state } = paging_state_response {
        return Err(PreparedParseError::NonZeroPagingState(
            state
                .as_bytes_slice()
                .cloned()
                .unwrap_or_else(|| Arc::from([])),
        ));
    }

    Ok(Prepared {
        id,
        prepared_metadata,
        result_metadata,
    })
}

#[cpp_contracts_macros::contract(ensures(true))]
fn deser_schema_change(buf: &mut &[u8]) -> StdResult<SchemaChange, SchemaChangeEventParseError> {
    Ok(SchemaChange {
        event: SchemaChangeEvent::deserialize(buf)?,
    })
}

impl Result {
    /// Deserializes a CQL `RESULT` response from the provided buffer.
    ///
    /// Reuses cached metadata if provided, otherwise deserializes it.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn deserialize(
        mut buf_bytes: Bytes,
        cached_metadata: Option<&Arc<ResultMetadata<'static>>>,
        features: &ProtocolFeatures,
    ) -> StdResult<Result, CqlResultParseError> {
        use self::Result::*;
        Ok(
            match types::parse_prefix(&mut buf_bytes, |buf| {
                types::read_int(buf).map_err(LowLevelDeserializationError::from)
            })
            .map_err(CqlResultParseError::ResultIdParseError)?
            {
                0x0001 => Void,
                0x0002 => Rows(DeserializedMetadataAndRawRows::deserialize(
                    buf_bytes,
                    cached_metadata,
                    features,
                )?),
                0x0003 => SetKeyspace(deser_set_keyspace(&mut &*buf_bytes)?),
                0x0004 => Prepared(deser_prepared(&mut &*buf_bytes, features)?),
                0x0005 => SchemaChange(deser_schema_change(&mut &*buf_bytes)?),
                id => return Err(CqlResultParseError::UnknownResultId(id)),
            },
        )
    }
}

/// Failure to serialize metadata into a test response.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[cpp_contracts_macros::contract_derive_from(Length)]
pub enum MetadataSerializationError {
    /// A string, byte sequence or count does not fit its wire field.
    #[error("Metadata field is too long")]
    Length(#[from] std::num::TryFromIntError),
    /// The test response encoder does not support a custom or unknown column type.
    #[error("Unsupported column type in test response metadata")]
    UnsupportedColumnType,
    /// The bind marker or sequence does not describe a valid partition key.
    #[error("Invalid partition key in test response metadata")]
    InvalidPartitionKey,
}

// This is not #[cfg(test)], because it is used by scylla crate.
// Unfortunately, this attribute does not apply recursively to
// child items. Therefore, every test-only `pub` item here must
// have the specifier, too.
#[doc(hidden)]
mod test_utils {
    use std::num::TryFromIntError;

    use bytes::BufMut;

    use super::*;

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn serialize_table_spec(
        table_spec: &TableSpec<'_>,
        buf: &mut impl BufMut,
    ) -> StdResult<(), TryFromIntError> {
        types::write_string(table_spec.ks_name(), buf)?;
        types::write_string(table_spec.table_name(), buf)?;

        Ok(())
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn column_type_id(typ: &ColumnType<'_>) -> StdResult<u16, MetadataSerializationError> {
        use NativeType::*;
        #[deny(clippy::wildcard_enum_match_arm)]
        Ok(match typ {
            ColumnType::Native(Ascii) => 0x0001,
            ColumnType::Native(BigInt) => 0x0002,
            ColumnType::Native(Blob) => 0x0003,
            ColumnType::Native(Boolean) => 0x0004,
            ColumnType::Native(Counter) => 0x0005,
            ColumnType::Native(Decimal) => 0x0006,
            ColumnType::Native(Double) => 0x0007,
            ColumnType::Native(Float) => 0x0008,
            ColumnType::Native(Int) => 0x0009,
            ColumnType::Native(Timestamp) => 0x000B,
            ColumnType::Native(Uuid) => 0x000C,
            ColumnType::Native(Text) => 0x000D,
            ColumnType::Native(Varint) => 0x000E,
            ColumnType::Native(Timeuuid) => 0x000F,
            ColumnType::Native(Inet) => 0x0010,
            ColumnType::Native(Date) => 0x0011,
            ColumnType::Native(Time) => 0x0012,
            ColumnType::Native(SmallInt) => 0x0013,
            ColumnType::Native(TinyInt) => 0x0014,
            ColumnType::Native(Duration) => 0x0015,
            ColumnType::Collection {
                typ: CollectionType::List(_),
                ..
            } => 0x0020,
            ColumnType::Collection {
                typ: CollectionType::Map(_, _),
                ..
            } => 0x0021,
            ColumnType::Collection {
                typ: CollectionType::Set(_),
                ..
            } => 0x0022,
            ColumnType::Vector { .. } => {
                return Err(MetadataSerializationError::UnsupportedColumnType);
            }
            ColumnType::UserDefinedType { .. } => 0x0030,
            ColumnType::Tuple(_) => 0x0031,
            // Catch future variants from #[non_exhaustive] enums.
            ColumnType::Native(_) | ColumnType::Collection { .. } | _ => {
                return Err(MetadataSerializationError::UnsupportedColumnType);
            }
        })
    }

    // Only for use in tests
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub(crate) fn serialize_column_type(
        typ: &ColumnType<'_>,
        buf: &mut impl BufMut,
    ) -> StdResult<(), MetadataSerializationError> {
        let id = column_type_id(typ)?;
        types::write_short(id, buf);

        #[deny(clippy::wildcard_enum_match_arm)]
        match typ {
            // Simple types
            ColumnType::Native(_) => (),

            ColumnType::Collection {
                typ: CollectionType::List(elem_type),
                ..
            }
            | ColumnType::Collection {
                typ: CollectionType::Set(elem_type),
                ..
            } => {
                serialize_column_type(elem_type, buf)?;
            }
            ColumnType::Collection {
                typ: CollectionType::Map(key_type, value_type),
                ..
            } => {
                serialize_column_type(key_type, buf)?;
                serialize_column_type(value_type, buf)?;
            }
            ColumnType::Tuple(types) => {
                types::write_short_length(types.len(), buf)?;
                for typ in types.iter() {
                    serialize_column_type(typ, buf)?;
                }
            }
            ColumnType::Vector { .. } => {
                return Err(MetadataSerializationError::UnsupportedColumnType);
            }
            ColumnType::UserDefinedType {
                definition: udt, ..
            } => {
                types::write_string(&udt.keyspace, buf)?;
                types::write_string(&udt.name, buf)?;
                types::write_short_length(udt.field_types.len(), buf)?;
                for (field_name, field_type) in udt.field_types.iter() {
                    types::write_string(field_name, buf)?;
                    serialize_column_type(field_type, buf)?;
                }
            }
            // Catch future variants from #[non_exhaustive] enums.
            ColumnType::Collection { .. } | _ => {
                return Err(MetadataSerializationError::UnsupportedColumnType);
            }
        }

        Ok(())
    }

    impl<'a> ResultMetadata<'a> {
        #[inline]
        #[doc(hidden)]
        #[cpp_contracts_macros::contract(ensures(true))]
        pub fn new_for_test(col_count: usize, col_specs: Vec<ColumnSpec<'a>>) -> Self {
            Self {
                id: None,
                col_count,
                col_specs: col_specs.into_boxed_slice(),
            }
        }

        /// Serializes the metadata in the CQL wire format.
        ///
        /// Lets test tooling, like `scylla-proxy`, forge `RESULT::Rows` responses.
        /// If `paging_state` is `Some`, the metadata announces more pages.
        #[cpp_contracts_macros::contract(ensures(true))]
        pub fn serialize(
            &self,
            buf: &mut impl BufMut,
            no_metadata: bool,
            global_tables_spec: bool,
            paging_state: Option<&[u8]>,
        ) -> StdResult<(), MetadataSerializationError> {
            let global_table_spec = global_tables_spec
                .then(|| self.col_specs.first().map(|col_spec| col_spec.table_spec()))
                .flatten();

            let mut flags = 0;
            if global_table_spec.is_some() {
                flags |= 0x0001;
            }
            if paging_state.is_some() {
                flags |= 0x0002;
            }
            if no_metadata {
                flags |= 0x0004;
            }
            types::write_int(flags, buf);

            types::write_int_length(self.col_count, buf)?;

            if let Some(paging_state) = paging_state {
                types::write_bytes(paging_state, buf)?;
            }

            if !no_metadata {
                serialize_col_specs(self.col_specs(), global_table_spec, buf)?;
            }

            Ok(())
        }
    }

    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn serialize_col_specs(
        col_specs: &[ColumnSpec<'_>],
        global_table_spec: Option<&TableSpec<'_>>,
        buf: &mut impl BufMut,
    ) -> StdResult<(), MetadataSerializationError> {
        if let Some(spec) = global_table_spec {
            serialize_table_spec(spec, buf)?;
        }

        for col_spec in col_specs {
            if global_table_spec.is_none() {
                serialize_table_spec(col_spec.table_spec(), buf)?;
            }

            types::write_string(col_spec.name(), buf)?;
            serialize_column_type(col_spec.typ(), buf)?;
        }

        Ok(())
    }

    impl Prepared {
        /// Serializes the response body, without the result kind, in the CQL wire format.
        ///
        /// Lets test tooling, like `scylla-proxy`, forge `RESULT::Prepared` responses.
        /// The result metadata ID is written only if `result_metadata` has one, so it
        /// must be set exactly when the ScyllaDB metadata ID extension was negotiated.
        #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
        pub fn serialize(
            &self,
            buf: &mut impl BufMut,
        ) -> StdResult<(), MetadataSerializationError> {
            types::write_short_bytes(&self.id, buf)?;
            if let Some(result_metadata_id) = self.result_metadata.id() {
                types::write_short_bytes(result_metadata_id, buf)?;
            }

            let metadata = &self.prepared_metadata;
            // Table specs are always written per column, so no flag is set.
            types::write_int(0, buf);
            types::write_int_length(metadata.col_count, buf)?;
            types::write_int_length(metadata.pk_indexes.len(), buf)?;
            // `pk_indexes` are sorted by bind marker, but they go on the wire
            // in the partition key order.
            let count = metadata.pk_indexes.len();
            if count > metadata.col_count || count > 1 << 16 {
                return Err(MetadataSerializationError::InvalidPartitionKey);
            }
            let mut by_sequence = vec![None; count];
            let mut previous = None;
            for key in &metadata.pk_indexes {
                if usize::from(key.index) >= metadata.col_count
                    || previous.is_some_and(|i| i >= key.index)
                {
                    return Err(MetadataSerializationError::InvalidPartitionKey);
                }
                previous = Some(key.index);
                let slot = by_sequence
                    .get_mut(usize::from(key.sequence))
                    .ok_or(MetadataSerializationError::InvalidPartitionKey)?;
                if slot.replace(key.index).is_some() {
                    return Err(MetadataSerializationError::InvalidPartitionKey);
                }
            }
            for index in by_sequence {
                types::write_short(
                    index.ok_or(MetadataSerializationError::InvalidPartitionKey)?,
                    buf,
                );
            }
            serialize_col_specs(&metadata.col_specs, None, buf)?;

            self.result_metadata.serialize(buf, false, false, None)
        }
    }

    impl DeserializedMetadataAndRawRows {
        #[doc(hidden)]
        #[inline]
        #[cpp_contracts_macros::contract(ensures(true))]
        pub fn new_for_test(
            metadata: ResultMetadata<'static>,
            rows_count: usize,
            raw_rows: Bytes,
        ) -> Self {
            Self {
                metadata: ResultMetadataHolder::SharedCached(Arc::new(metadata)),
                rows_count,
                raw_rows,
                raw_metadata_and_rows_bytes_size: 0,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::*;

    #[test]
    fn rejects_unrepresentable_or_inconsistent_partition_keys() {
        for (columns, count, indexes) in [
            (1, i32::MAX, &[][..]),
            (70_000, 65_537, &[][..]),
            (2, 1, &[2][..]),
            (2, 2, &[0, 0][..]),
        ] {
            let mut buf = Vec::new();
            types::write_int(0, &mut buf);
            types::write_int(columns, &mut buf);
            types::write_int(count, &mut buf);
            for &index in indexes {
                types::write_short(index, &mut buf);
            }
            assert!(matches!(
                deser_prepared_metadata(&mut buf.as_slice()),
                Err(PreparedMetadataParseError::InvalidPartitionKey)
            ));
        }
    }

    #[test]
    fn unsupported_metadata_returns_an_error() {
        let vector = ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Int)),
            dimensions: 3,
        };
        let mut output = Vec::new();
        assert!(matches!(
            test_utils::serialize_column_type(&vector, &mut output),
            Err(MetadataSerializationError::UnsupportedColumnType)
        ));
        assert!(output.is_empty());
    }

    #[test]
    fn prepared_serialization_roundtrip() {
        let col_spec = |name: &str| {
            ColumnSpec::owned(
                name.to_owned(),
                ColumnType::Native(NativeType::Int),
                TableSpec::owned("ks".to_owned(), "t".to_owned()),
            )
        };
        let mut prepared = Prepared {
            id: Bytes::from_static(b"id"),
            prepared_metadata: PreparedMetadata {
                flags: 0,
                col_count: 3,
                // The partition key is (c, a).
                pk_indexes: vec![
                    PartitionKeyIndex {
                        index: 0,
                        sequence: 1,
                    },
                    PartitionKeyIndex {
                        index: 2,
                        sequence: 0,
                    },
                ],
                col_specs: vec![col_spec("a"), col_spec("b"), col_spec("c")],
            },
            result_metadata: ResultMetadata::new_for_test(1, vec![col_spec("d")]),
        };

        let pk_indexes = |metadata: &PreparedMetadata| {
            metadata
                .pk_indexes
                .iter()
                .map(|pk_index| (pk_index.index, pk_index.sequence))
                .collect::<Vec<_>>()
        };

        let mut invalid = prepared.prepared_metadata.pk_indexes.clone();
        invalid[1].sequence = invalid[0].sequence;
        std::mem::swap(&mut invalid, &mut prepared.prepared_metadata.pk_indexes);
        assert!(matches!(
            prepared.serialize(&mut Vec::new()),
            Err(MetadataSerializationError::InvalidPartitionKey)
        ));
        prepared.prepared_metadata.pk_indexes = invalid;

        // Without and with the ScyllaDB metadata ID extension.
        let mut features = ProtocolFeatures::default();
        for result_metadata_id in [None, Some(Bytes::from_static(b"result_id"))] {
            features.scylla_metadata_id_supported = result_metadata_id.is_some();
            prepared.result_metadata.id = result_metadata_id.map(cow_bytes::CowBytes::Owned);

            let mut buf = BytesMut::new();
            prepared.serialize(&mut buf).unwrap();
            let deserialized = deser_prepared(&mut &buf[..], &features).unwrap();

            assert_eq!(deserialized.id, prepared.id);
            assert_eq!(
                deserialized.result_metadata.id(),
                prepared.result_metadata.id()
            );
            assert_eq!(
                pk_indexes(&deserialized.prepared_metadata),
                pk_indexes(&prepared.prepared_metadata)
            );
            assert_eq!(
                deserialized.prepared_metadata.col_specs,
                prepared.prepared_metadata.col_specs
            );
            assert_eq!(
                deserialized.result_metadata.col_specs(),
                prepared.result_metadata.col_specs()
            );
        }
    }
}
