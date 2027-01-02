//! Exercise the public row derives against a CQL result with nullable duration cells.

use scylla_cql::deserialize::row::{self, BuiltinDeserializationErrorKind as RowError};
use scylla_cql::deserialize::value::{self, BuiltinDeserializationErrorKind as ValueError};
use scylla_cql::frame::frame_errors::LowLevelDeserializationError as WireError;
use scylla_cql::frame::protocol_features::ProtocolFeatures;
use scylla_cql::frame::response::result::{DeserializedMetadataAndRawRows, Result as CqlResult};
use scylla_cql::serialize::RowWriter;
use scylla_cql::serialize::row::{RowSerializationContext, SerializeRow};
use scylla_cql::value::CqlDuration;
use scylla_cql::{DeserializeRow, SerializeRow};

// The two duration columns have the same type and appear in opposite order on the wire.
#[derive(Debug, PartialEq, SerializeRow, DeserializeRow)]
#[scylla(crate = scylla_cql)]
struct Adjustment {
    drift: Option<CqlDuration>,
    id: i32,
    delta: Option<CqlDuration>,
}

// RESULT: Rows, global table ks.t, three columns, two rows.
const HEADER: &[u8] = b"\x00\x00\x00\x02\x00\x00\x00\x01\x00\x00\x00\x03\
                        \x00\x02ks\x00\x01t\
                        \x00\x05delta\x00\x15\x00\x05drift\x00\x15\x00\x02id\x00\x09\
                        \x00\x00\x00\x02";
const NULL: &[u8] = &[0xff; 4];
const DRIFT: &[u8] = &[0, 0, 0, 6, 0x7e, 0x80, 0x80, 0xc3, 0xe8, 0];
const FIRST_ID: &[u8] = &[0, 0, 0, 4, 1, 2, 3, 4];
const SECOND_ROW: &[u8] = &[
    0, 0, 0, 12, 0x7f, 0x80, 0x81, // -64 months, -65 days
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // i64::MIN nanoseconds
    0xff, 0xff, 0xff, 0xff, // null drift
    0, 0, 0, 4, 0xff, 0xff, 0xff, 0xfe, // id -2
];
const FIRST: Adjustment = Adjustment {
    drift: Some(CqlDuration {
        months: 63,
        days: 64,
        nanoseconds: 128_000,
    }),
    id: 0x0102_0304,
    delta: None,
};
const SECOND: Adjustment = Adjustment {
    drift: None,
    id: -2,
    delta: Some(CqlDuration {
        months: -64,
        days: -65,
        nanoseconds: i64::MIN,
    }),
};

fn result_rows(drift: &[u8], second: &[u8]) -> DeserializedMetadataAndRawRows {
    let body = [HEADER, NULL, drift, FIRST_ID, second].concat();
    let result = CqlResult::deserialize(body.into(), None, &ProtocolFeatures::default()).unwrap();
    let CqlResult::Rows((rows, _)) = result else {
        panic!("expected a rows result");
    };
    rows
}

#[test]
fn optional_durations_round_trip_in_metadata_order() {
    let result = result_rows(DRIFT, SECOND_ROW);
    let wire = [NULL, DRIFT, FIRST_ID, SECOND_ROW].concat();
    assert_eq!(result.raw_rows().as_ref(), wire);
    let mut rows = result.rows_iter::<Adjustment>().unwrap();
    let context = RowSerializationContext::from_specs(rows.specs());
    let mut encoded = Vec::new();
    let mut writer = RowWriter::new(&mut encoded);
    for expected in [FIRST, SECOND] {
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row, expected);
        row.serialize(&context, &mut writer).unwrap();
    }
    assert!(rows.next().is_none());
    assert_eq!(writer.value_count(), 6);
    assert_eq!(encoded, wire);
}

fn drift_error(cell: &[u8]) -> ValueError {
    let result = result_rows(cell, SECOND_ROW);
    let mut rows = result.rows_iter::<Adjustment>().unwrap();
    let failure = rows.next().unwrap().unwrap_err();
    assert_eq!(rows.next().unwrap().unwrap(), SECOND);
    assert!(rows.next().is_none());

    let error = failure
        .downcast_ref::<row::BuiltinDeserializationError>()
        .unwrap();
    let RowError::ColumnDeserializationFailed {
        column_index,
        column_name,
        err,
    } = &error.kind
    else {
        panic!("unexpected row error: {failure}");
    };
    assert_eq!((*column_index, column_name.as_str()), (1, "drift"));
    err.downcast_ref::<value::BuiltinDeserializationError>()
        .unwrap()
        .kind
        .clone()
}

#[test]
fn incomplete_vint_cannot_use_bytes_from_the_next_cell() {
    let error = drift_error(&[0, 0, 0, 5, 0x7e, 0x80, 0x80, 0xc3, 0xe8]);
    assert!(matches!(
        error,
        ValueError::BadDate {
            date_field: "nanoseconds",
            err: WireError::IoError(err),
        } if err.kind() == std::io::ErrorKind::UnexpectedEof
    ));
}

#[test]
fn extra_byte_in_duration_fails_only_its_row() {
    let error = drift_error(&[0, 0, 0, 7, 0x7e, 0x80, 0x80, 0xc3, 0xe8, 0, 1]);
    assert!(matches!(
        error,
        ValueError::ByteLengthMismatch {
            expected: 6,
            got: 7
        }
    ));
}

#[test]
fn truncated_last_cell_reports_a_framing_error() {
    let result = result_rows(DRIFT, &SECOND_ROW[..SECOND_ROW.len() - 1]);
    let mut rows = result.rows_iter::<Adjustment>().unwrap();
    assert_eq!(rows.next().unwrap().unwrap(), FIRST);
    let failure = rows.next().unwrap().unwrap_err();
    let error = failure
        .downcast_ref::<row::BuiltinDeserializationError>()
        .unwrap();
    let RowError::RawColumnDeserializationFailed {
        column_index,
        column_name,
        err,
    } = &error.kind
    else {
        panic!("unexpected row error: {failure}");
    };
    assert_eq!((*column_index, column_name.as_str()), (2, "id"));
    assert!(matches!(
        err.downcast_ref::<WireError>(),
        Some(WireError::TooFewBytesReceived {
            expected: 4,
            received: 3
        })
    ));
    assert!(rows.next().is_none());
}
