use extension_consumer::{
    Details, Empty, Flat, Once, Ordered, Position, Record, round_int, round_text,
};
use scylla::deserialize::FrameSlice;
use scylla::deserialize::row::{self, ColumnIterator, DeserializeRow};
use scylla::deserialize::value::DeserializeValue;
use scylla::frame::response::result::{
    ColumnSpec, ColumnType, NativeType, TableSpec, UserDefinedType,
};
use scylla::policies::retry::{RetryDecision, RetryPolicy, RetrySession};
use scylla::serialize::SerializationError;
use scylla::serialize::row::{RowSerializationContext, SerializeRow};
use scylla::serialize::value::SerializeValue;
use scylla::serialize::writers::{CellWriter, RowWriter};

const INT: ColumnType<'static> = ColumnType::Native(NativeType::Int);
const TEXT: ColumnType<'static> = ColumnType::Native(NativeType::Text);

fn udt(fields: Vec<(&'static str, ColumnType<'static>)>) -> ColumnType<'static> {
    ColumnType::UserDefinedType {
        frozen: true,
        definition: UserDefinedType {
            keyspace: "ks".into(),
            name: "details".into(),
            field_types: fields.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        }
        .into(),
    }
}

fn col(name: &str, typ: ColumnType<'static>) -> ColumnSpec<'static> {
    ColumnSpec::owned(
        name.into(),
        typ,
        TableSpec::owned("ks".into(), "tbl".into()),
    )
}

fn encode(row: &impl SerializeRow, specs: &[ColumnSpec]) -> Result<Vec<u8>, SerializationError> {
    let mut buf = Vec::new();
    row.serialize(
        &RowSerializationContext::from_specs(specs),
        &mut RowWriter::new(&mut buf),
    )?;
    Ok(buf)
}

fn words(values: &[i32]) -> Vec<u8> {
    values.iter().flat_map(|n| n.to_be_bytes()).collect()
}

#[test]
fn same_type_names_and_nested_positions_are_observable_on_the_wire() {
    let original = Record {
        key: 11,
        other: 22,
        details: Some(Details {
            value: 33,
            revision: 44,
        }),
        scratch: true,
    };
    let specs = [
        col("other", INT),
        col("details", udt(vec![("revision", INT), ("v", INT)])),
        col("k", INT),
    ];
    assert_eq!(
        encode(&original, &specs).unwrap(),
        words(&[4, 22, 16, 4, 44, 4, 33, 4, 11])
    );
    for [a, b, c] in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let shuffled = [specs[a].clone(), specs[b].clone(), specs[c].clone()];
        let actual = round_int(&original, &shuffled);
        assert_eq!(actual.key, 11);
        assert_eq!(actual.other, 22);
        assert_eq!(actual.details, original.details);
        assert!(!actual.scratch);
    }
    let flat = Flat {
        inner: original,
        extra: 55,
    };
    let expanded = [
        specs[0].clone(),
        col("extra", INT),
        specs[1].clone(),
        specs[2].clone(),
    ];
    assert_eq!(
        encode(&flat, &expanded).unwrap(),
        words(&[4, 22, 4, 55, 16, 4, 44, 4, 33, 4, 11])
    );
    assert!(encode(&flat, &specs).is_err());
}

#[test]
fn optional_cells_missing_metadata_and_null_have_distinct_defaults() {
    let mut text = Record {
        key: "one".to_owned(),
        other: String::new(),
        details: None,
        scratch: false,
    };
    let specs = [
        col("details", udt(vec![("v", TEXT)])),
        col("k", TEXT),
        col("other", TEXT),
    ];
    assert_eq!(&encode(&text, &specs).unwrap()[..4], &(-1i32).to_be_bytes());
    assert_eq!(round_text(&text, &specs), text);
    text.details = Some(Details {
        value: String::new(),
        revision: 99,
    });
    assert_eq!(
        round_text(&text, &specs).details,
        Some(Details {
            value: String::new(),
            revision: 0
        })
    );
    let full = udt(vec![("v", INT), ("revision", INT)]);
    Details::<i32>::type_check(&full).unwrap();
    for bytes in [words(&[4, 8]), words(&[4, 8, -1])] {
        assert_eq!(
            Details::<i32>::deserialize(&full, Some(FrameSlice::new_borrowed(&bytes))).unwrap(),
            Details {
                value: 8,
                revision: 0
            }
        );
    }
    for bytes in [words(&[-1]), words(&[4]), words(&[4, 8, 2])] {
        assert!(
            Details::<i32>::deserialize(&full, Some(FrameSlice::new_borrowed(&bytes))).is_err()
        );
    }
}

#[test]
fn rejected_metadata_and_partial_writes() {
    let row = Record {
        key: 1,
        other: 2,
        details: Some(Details {
            value: 3,
            revision: 4,
        }),
        scratch: false,
    };
    let info = col("details", udt(vec![("v", INT)]));
    let repeated = [
        col("k", INT),
        col("k", INT),
        col("other", INT),
        info.clone(),
    ];
    // Repeated bind markers are legal. Repeated result columns are ambiguous.
    assert_eq!(
        encode(&row, &repeated).unwrap(),
        words(&[4, 1, 4, 1, 4, 2, 8, 4, 3])
    );
    let dup = Record::<i32>::type_check(&repeated).unwrap_err();
    assert!(matches!(
        dup.downcast_ref::<row::BuiltinTypeCheckError>()
            .unwrap()
            .kind,
        row::BuiltinTypeCheckErrorKind::DuplicatedColumn {
            column_index: 1,
            column_name: "k"
        }
    ));
    for specs in [
        vec![col("k", INT), info.clone()],
        vec![col("key", INT), col("other", INT), info.clone()],
        vec![col("k", INT), col("other", TEXT), info.clone()],
        vec![col("k", INT), col("other", INT), col("details", INT)],
    ] {
        assert!(Record::<i32>::type_check(&specs).is_err());
        assert!(encode(&row, &specs).is_err());
    }
    for invalid in [
        INT,
        udt(vec![]),
        udt(vec![("v", TEXT)]),
        udt(vec![("v", INT), ("x", INT)]),
        udt(vec![("v", INT), ("v", INT)]),
    ] {
        assert!(Details::<i32>::type_check(&invalid).is_err());
    }
    let mut buf = vec![9];
    let bad = udt(vec![("v", INT), ("revision", TEXT)]);
    assert!(
        row.details
            .serialize(&bad, CellWriter::new(&mut buf))
            .is_err()
    );
    assert_eq!(&buf[1..], words(&[-3, 4, 3]));
    assert_eq!(buf[0], 9);
}

#[test]
fn order_skip_names_and_empty() {
    let empty = Empty {};
    assert!(empty.is_empty());
    assert_eq!(encode(&empty, &[]).unwrap(), Vec::<u8>::new());
    Empty::type_check(&[]).unwrap();
    assert_eq!(
        Empty::deserialize(ColumnIterator::new(&[], FrameSlice::new_empty())).unwrap(),
        empty
    );
    let ordered = Ordered {
        first: 10,
        second: 20,
    };
    let specs = [col("first", INT), col("second", INT)];
    let reversed = [specs[1].clone(), specs[0].clone()];
    assert!(!ordered.is_empty());
    assert!(encode(&empty, &specs).is_err());
    assert!(Empty::type_check(&specs).is_err());
    assert!(encode(&ordered, &reversed).is_err());
    assert!(Ordered::type_check(&reversed).is_err());
    assert!(Ordered::type_check(&specs[1..]).is_err());
    assert_eq!(encode(&ordered, &specs).unwrap(), words(&[4, 10, 4, 20]));
    Ordered::type_check(&specs).unwrap();
    assert_eq!(
        Ordered::deserialize(ColumnIterator::new(
            &specs,
            FrameSlice::new_borrowed(&words(&[4, 10, -1]))
        ))
        .unwrap()
        .second,
        0
    );
    for (bytes, raw) in [(words(&[4, 10, 4]), true), (words(&[4, 10, 0]), false)] {
        let err = Ordered::deserialize(ColumnIterator::new(
            &specs,
            FrameSlice::new_borrowed(&bytes),
        ))
        .unwrap_err();
        let kind = &err
            .downcast_ref::<row::BuiltinDeserializationError>()
            .unwrap()
            .kind;
        assert!(matches!(
            (kind, raw),
            (
                row::BuiltinDeserializationErrorKind::RawColumnDeserializationFailed {
                    column_index: 1,
                    ..
                },
                true
            ) | (
                row::BuiltinDeserializationErrorKind::ColumnDeserializationFailed {
                    column_index: 1,
                    ..
                },
                false
            )
        ));
    }
    let p = Position {
        first: 10,
        second: 20,
    };
    let ty = udt(vec![("second", INT), ("first", INT), ("extra", INT)]);
    Position::type_check(&ty).unwrap();
    let mut buf = Vec::new();
    p.serialize(&ty, CellWriter::new(&mut buf)).unwrap();
    assert_eq!(buf, words(&[16, 4, 10, 4, 20]));
    assert_eq!(
        Position::deserialize(&ty, Some(FrameSlice::new_borrowed(&buf[4..]))).unwrap(),
        p
    );
    assert!(Position::type_check(&udt(vec![("a", TEXT), ("b", INT)])).is_err());
}

#[test]
fn retry_credit_is_local_and_only_an_explicit_reset_restores_it() {
    let mut session = Once::default();
    let mut independent = Once::default();
    let policy: &dyn RetryPolicy = &session;
    let mut new_session = policy.new_session();
    new_session.reset();
    for _ in 0..2 {
        assert_eq!(session.decide(false), RetryDecision::DontRetry);
        assert_eq!(session.decide(true), RetryDecision::RetrySameTarget(None));
        assert_eq!(session.decide(true), RetryDecision::DontRetry);
        session.reset();
    }
    assert_eq!(
        independent.decide(true),
        RetryDecision::RetrySameTarget(None)
    );
}
