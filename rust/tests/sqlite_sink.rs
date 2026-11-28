use arrow::{
    array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array},
    datatypes::{DataType, Field, Schema},
};
use fsspec_data::sink::{DataSink, DataWriter, WriteMode};
use fsspec_db::{Database, SqliteDatabase, SqliteSinkOptions, SqliteTableSink};
use fsspec_rs::ErrorKind;
use std::{sync::Arc, time::Duration};

fn batch() -> RecordBatch {
    RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])
        .unwrap()
}
fn count(path: &std::path::Path) -> i64 {
    let db = SqliteDatabase::connect(path.to_str().unwrap()).unwrap();
    let b = db
        .query("SELECT count(*) FROM events", &[])
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    b.column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}
#[test]
fn commit_retry_reopen_finish_and_recover() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.db");
    let sink = SqliteTableSink::new(&path, "events").unwrap();
    let b = batch();
    let mut writer = sink
        .open_writer(b.schema(), WriteMode::Create, Default::default())
        .unwrap();
    let token = writer.recovery_token();
    let first = writer.write_batch(0, "first", &b).unwrap();
    assert_eq!(writer.write_batch(0, "first", &b).unwrap(), first);
    assert_eq!(
        writer.write_batch(3, "gap", &b).unwrap_err().kind(),
        ErrorKind::Gap
    );
    assert_eq!(
        writer.write_batch(0, "conflict", &b).unwrap_err().kind(),
        ErrorKind::Conflict
    );
    assert_eq!(
        writer.write_batch(2, "first", &b).unwrap_err().kind(),
        ErrorKind::Conflict
    );
    let committed = writer.commit().unwrap();
    assert_eq!(committed.progress, 2);
    assert!(!committed.complete);
    assert_ne!(writer.recovery_token(), token);
    assert_eq!(sink.resolve(&token).unwrap(), committed);
    writer.write_batch(2, "pending", &b).unwrap();
    writer.abort().unwrap();
    assert_eq!(count(&path), 2);
    drop(writer);
    let mut writer = sink
        .open_writer(b.schema(), WriteMode::Append, Default::default())
        .unwrap();
    assert_eq!(writer.write_batch(0, "first", &b).unwrap(), first);
    assert_eq!(writer.position(), 2);
    writer.write_batch(2, "last", &b).unwrap();
    assert!(writer.finish().unwrap().complete);
    assert_eq!(count(&path), 4);
    assert_eq!(
        sink.open_writer(b.schema(), WriteMode::Append, Default::default())
            .err()
            .unwrap()
            .kind(),
        ErrorKind::Conflict
    );
    let mut wrong = token.clone();
    wrong.table = "other".into();
    assert_eq!(sink.resolve(&wrong).unwrap_err().kind(), ErrorKind::Invalid);
}
#[test]
fn abort_drop_and_replace_are_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.db");
    let sink = SqliteTableSink::new(&path, "events").unwrap();
    let b = batch();
    let token;
    {
        let mut w = sink
            .open_writer(b.schema(), WriteMode::Create, Default::default())
            .unwrap();
        token = w.recovery_token();
        w.write_batch(0, "a", &b).unwrap();
    }
    assert_eq!(
        sink.resolve(&token).unwrap_err().kind(),
        ErrorKind::UnknownOutcome
    );
    let mut w = sink
        .open_writer(b.schema(), WriteMode::Create, Default::default())
        .unwrap();
    w.write_batch(0, "a", &b).unwrap();
    w.commit().unwrap();
    w.close().unwrap();
    let mut replacement = sink
        .open_writer(b.schema(), WriteMode::Replace, Default::default())
        .unwrap();
    replacement.write_batch(0, "a", &b).unwrap();
    assert_eq!(count(&path), 2);
    replacement.abort().unwrap();
    assert_eq!(count(&path), 2);
    let mut replacement = sink
        .open_writer(b.schema(), WriteMode::Replace, Default::default())
        .unwrap();
    let small = b.slice(0, 1);
    replacement.write_batch(0, "a", &small).unwrap();
    replacement.finish().unwrap();
    assert_eq!(count(&path), 1);
}
#[test]
fn competing_writers_get_busy_then_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.db");
    let sink = SqliteTableSink::new(&path, "events").unwrap();
    let b = batch();
    let mut initial = sink
        .open_writer(b.schema(), WriteMode::Create, Default::default())
        .unwrap();
    initial.commit().unwrap();
    initial.close().unwrap();
    let options = SqliteSinkOptions {
        busy_timeout: Duration::ZERO,
        ..Default::default()
    };
    let mut a = sink
        .open_writer(b.schema(), WriteMode::Append, options.clone())
        .unwrap();
    let mut b_writer = sink
        .open_writer(b.schema(), WriteMode::Append, options)
        .unwrap();
    a.write_batch(0, "a", &b).unwrap();
    let error = b_writer.write_batch(0, "b", &b).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unavailable);
    assert!(error.retry_safe());
    a.commit().unwrap();
    assert_eq!(
        b_writer.write_batch(0, "b", &b).unwrap_err().kind(),
        ErrorKind::Conflict
    );
    assert_eq!(count(&path), 2);
}
#[test]
fn validates_schema_values_and_buffer_limits_before_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let sink = SqliteTableSink::new(dir.path().join("data.db"), "events").unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::UInt64,
        true,
    )]));
    let mut w = sink
        .open_writer(schema.clone(), WriteMode::Create, Default::default())
        .unwrap();
    let invalid = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(UInt64Array::from(vec![0, u64::MAX]))],
    )
    .unwrap();
    assert_eq!(
        w.write_batch(0, "a", &invalid).unwrap_err().kind(),
        ErrorKind::Invalid
    );
    assert_eq!(w.position(), 0);
    let good = RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![3]))]).unwrap();
    w.write_batch(0, "a", &good).unwrap();
    w.commit().unwrap();
    w.close().unwrap();
    let tiny = SqliteSinkOptions {
        max_batch_bytes: 1,
        ..Default::default()
    };
    let mut w = sink
        .open_writer(good.schema(), WriteMode::Append, tiny)
        .unwrap();
    assert_eq!(
        w.write_batch(1, "b", &good).unwrap_err().kind(),
        ErrorKind::Invalid
    );
}
#[test]
fn retry_fingerprint_ignores_array_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let sink = SqliteTableSink::new(dir.path().join("data.db"), "events").unwrap();
    let original = RecordBatch::try_from_iter([(
        "text",
        Arc::new(StringArray::from(vec!["ignored", "a", "b", "ignored"])) as ArrayRef,
    )])
    .unwrap()
    .slice(1, 2);
    let copy = RecordBatch::try_from_iter([(
        "text",
        Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
    )])
    .unwrap();
    let mut w = sink
        .open_writer(original.schema(), WriteMode::Create, Default::default())
        .unwrap();
    let receipt = w.write_batch(0, "key", &original).unwrap();
    w.commit().unwrap();
    assert_eq!(w.write_batch(0, "key", &copy).unwrap(), receipt);
}

#[test]
fn literal_database_paths_and_reordered_schema_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data#literal%.db");
    let sink = SqliteTableSink::new(&path, "events").unwrap();
    let b = batch();
    let mut metadata = std::collections::HashMap::<String, String>::new();
    metadata.insert("z".into(), "last".into());
    metadata.insert("a".into(), "first".into());
    let schema = Arc::new(Schema::new_with_metadata(
        b.schema().fields().clone(),
        metadata,
    ));
    let b = RecordBatch::try_new(schema, b.columns().to_vec()).unwrap();
    let mut w = sink
        .open_writer(b.schema(), WriteMode::Create, Default::default())
        .unwrap();
    let original = w.write_batch(0, "key", &b).unwrap();
    let token = w.recovery_token();
    w.commit().unwrap();
    w.close().unwrap();
    assert!(path.is_file());
    assert_eq!(sink.resolve(&token).unwrap().progress, 2);
    let metadata: std::collections::HashMap<String, String> =
        [("a".into(), "first".into()), ("z".into(), "last".into())]
            .into_iter()
            .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        b.schema().fields().clone(),
        metadata,
    ));
    let b = RecordBatch::try_new(schema, b.columns().to_vec()).unwrap();
    let mut w = sink
        .open_writer(b.schema(), WriteMode::Append, Default::default())
        .unwrap();
    assert_eq!(w.write_batch(0, "key", &b).unwrap(), original);
}

#[test]
fn database_rollback_errors_close_the_writer() {
    for action in ["ABORT", "ROLLBACK"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.db");
        let sink = SqliteTableSink::new(&path, "events").unwrap();
        let b = batch();
        let mut w = sink
            .open_writer(b.schema(), WriteMode::Create, Default::default())
            .unwrap();
        w.write_batch(0, "committed", &b.slice(0, 1)).unwrap();
        w.commit().unwrap();
        w.close().unwrap();
        let db = SqliteDatabase::connect(path.to_str().unwrap()).unwrap();
        db.execute(&format!("CREATE TRIGGER reject_two BEFORE INSERT ON events WHEN NEW.id = 2 BEGIN SELECT RAISE({action}, 'reject'); END"), &[]).unwrap();
        let mut w = sink
            .open_writer(b.schema(), WriteMode::Append, Default::default())
            .unwrap();
        assert!(w.write_batch(1, "failed", &b).is_err());
        assert_eq!(w.commit().unwrap_err().kind(), ErrorKind::Invalid);
        assert_eq!(
            w.write_batch(1, "retry", &b.slice(0, 1))
                .unwrap_err()
                .kind(),
            ErrorKind::Invalid
        );
        assert_eq!(count(&path), 1);
        w.close().unwrap();
    }
}
