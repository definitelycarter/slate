//! Deeply nested data can't overflow the stack, which would abort the whole
//! process: a document or value nested beyond `MAX_DATA_DEPTH` is a normal
//! error wherever it enters, and one an older version stored stays readable as
//! raw BSON.
//!
//! Each test runs on a thread with a 2 MB stack, the default for Rust threads
//! and tokio's blocking pool. A regression aborts the test process instead of
//! failing one test.

use std::mem::ManuallyDrop;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bson::raw::{CString, RawArrayBuf};
use bson::{Bson, Document, RawBson, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::{IndexOptions, TriggerFunction, UdfFunction, ValidatorFunction};
use slate_db::{
    Database, DatabaseBuilder, DbError, ExportOptions, ImportOptions, MAX_DATA_DEPTH, OnCollision,
    TriggerCtx, ValidatorCtx, Value, Verdict,
};
use slate_store::{MemoryStore, RedbStore, Store, Transaction};

/// Deep enough to overflow a 2 MB stack in any walk that recurses per level.
const DEEP: usize = 20_000;

/// Depths that must be refused.
const TOO_DEEP: [usize; 3] = [MAX_DATA_DEPTH + 1, 1_000, DEEP];

fn on_stack(bytes: usize, test: impl FnOnce() + Send + 'static) {
    let run = std::thread::Builder::new()
        .stack_size(bytes)
        .spawn(test)
        .unwrap()
        .join();
    if let Err(panic) = run {
        std::panic::resume_unwind(panic);
    }
}

fn on_small_stack(test: impl FnOnce() + Send + 'static) {
    on_stack(2 << 20, test);
}

/// A document nested `levels` levels, built without recursion or copying every
/// level at every step.
fn nested(levels: usize) -> RawDocumentBuf {
    // Lengths from the inside out: 4 bytes, `\x03a\0`, the inner one, a nul.
    let lens: Vec<i32> = (0..levels as i32).map(|i| 5 + 8 * i).collect();
    let mut bytes = Vec::new();
    for (i, len) in lens.iter().enumerate().rev() {
        bytes.extend(len.to_le_bytes());
        if i > 0 {
            bytes.extend(*b"\x03a\0");
        }
    }
    bytes.extend(vec![0; levels]);
    RawDocumentBuf::from_bytes(bytes).unwrap()
}

/// `{<key>: <value>}` after an optional `_id`.
fn field(id: Option<i32>, key: &str, value: impl Into<RawBson>) -> RawDocumentBuf {
    let mut doc = id.map_or_else(RawDocumentBuf::new, |id| rawdoc! { "_id": id });
    doc.append(CString::try_from(key).unwrap(), value.into());
    doc
}

/// A document `{_id, v: …}` nested exactly `levels` levels.
fn document(id: i32, levels: usize) -> RawDocumentBuf {
    field(Some(id), "v", nested(levels - 1))
}

/// The owned form of [`document`]. Never dropped: in a debug build, dropping an
/// owned document this deep overflows the stack inside `bson` itself.
fn owned(id: i32, levels: usize) -> ManuallyDrop<Document> {
    let inner = (2..levels).fold(doc! {}, |inner, _| doc! { "a": inner });
    ManuallyDrop::new(doc! { "_id": id, "v": inner })
}

fn open() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    for name in ["t", "audit"] {
        db.collections().create(name).execute(&txn).unwrap();
    }
    db.collection("t")
        .insert_one(doc! { "_id": 1, "n": 1, "x": { "y": 1 }, "list": [] })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn assert_bad_document<T: std::fmt::Debug>(result: Result<T, DbError>, what: &str) {
    match result {
        Err(DbError::InvalidDocument(message)) => {
            assert!(message.contains("levels deep"), "{what}: {message}")
        }
        other => panic!("{what}: expected a nesting error, got {other:?}"),
    }
}

fn assert_bad_query<T: std::fmt::Debug>(result: Result<T, DbError>, what: &str) {
    match result {
        Err(DbError::InvalidQuery(message)) => {
            assert!(message.contains("levels deep"), "{what}: {message}")
        }
        other => panic!("{what}: expected a nesting error, got {other:?}"),
    }
}

// ── Writes ──────────────────────────────────────────────────────

/// Every write that takes a document, raw or owned.
fn write_all<D: serde::Serialize>(doc: &D) -> Vec<(&'static str, Result<u64, DbError>)> {
    let db = open();
    let txn = db.begin(false).unwrap();
    let t = db.collection("t");
    let audit = db.collection("audit");
    let one = || t.find(doc! { "_id": 1 });
    // The documents have `_id: 1`: new to `audit`, and stored in `t`.
    let results = vec![
        ("upsert new", audit.upsert_many([doc]).execute(&txn)),
        ("upsert existing", t.upsert_many([doc]).execute(&txn)),
        ("merge existing", t.merge_many([doc]).execute(&txn)),
        ("replace", one().replace(doc).execute(&txn)),
        ("delete", one().delete().execute(&txn)),
        ("insert", t.insert_many([doc]).execute(&txn)),
    ];
    let mut out: Vec<_> = results
        .into_iter()
        .map(|(what, r)| (what, r.map(|w| w.affected)))
        .collect();
    let merged = db.collection("audit").find(doc! {}).delete().execute(&txn);
    assert!(merged.is_ok());
    let merge_new = audit.merge_many([doc]).execute(&txn);
    out.push(("merge new", merge_new.map(|w| w.affected)));
    out
}

#[test]
fn written_documents_are_limited() {
    on_small_stack(|| {
        for (what, result) in write_all(&document(1, MAX_DATA_DEPTH)) {
            result.unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        for (what, result) in write_all(&*owned(1, MAX_DATA_DEPTH)) {
            result.unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        for levels in TOO_DEEP {
            let raw = write_all(&document(1, levels));
            for (what, result) in raw.into_iter().chain(write_all(&*owned(1, levels))) {
                if what != "delete" {
                    assert_bad_document(result, &format!("{what} at {levels}"));
                }
            }
        }
    });
}

#[test]
fn arrays_and_scopes_count_as_levels() {
    on_small_stack(|| {
        let db = open();
        let txn = db.begin(false).unwrap();
        let array =
            |n: usize| (1..n).fold(Bson::Array(vec![]), |inner, _| Bson::Array(vec![inner]));
        let scope = |n: usize| {
            (0..n).fold(Bson::Null, |inner, _| {
                Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                    code: "f".into(),
                    scope: doc! { "a": inner },
                })
            })
        };
        let t = db.collection("t");
        for (id, make) in [(10, &array as &dyn Fn(usize) -> Bson), (20, &scope)] {
            // The document around the value is a level of its own.
            let at = doc! { "_id": id, "v": make(MAX_DATA_DEPTH - 1) };
            t.insert_one(at).execute(&txn).unwrap();
            for levels in [MAX_DATA_DEPTH, 1_000] {
                let over = ManuallyDrop::new(doc! { "_id": id + 1, "v": make(levels) });
                assert_bad_document(t.insert_one(&*over).execute(&txn), "owned");
            }
            // Above the limit but within what the serializer allows.
            let over = RawDocumentBuf::try_from(&doc! { "v": make(MAX_DATA_DEPTH) }).unwrap();
            assert_bad_document(t.insert_one(over).execute(&txn), "raw");
        }
    });
}

#[test]
fn update_values_and_results_are_limited() {
    on_small_stack(|| {
        // (operator, path, levels around the value in the updated document)
        let updates = [
            ("$set", "v", 1),
            ("$set", "x.v", 2),
            ("$set", "p.q.r", 3),
            ("$push", "list", 2),
            ("$lpush", "list", 2),
            ("$push", "x.new", 3),
        ];
        for (op, path, around) in updates {
            let run = |levels: usize| {
                let db = open();
                let txn = db.begin(false).unwrap();
                let update = field(None, op, field(None, path, nested(levels)));
                let t = db.collection("t");
                let builder = t.find(doc! {}).update(update);
                builder.explain(&txn)?;
                builder.execute(&txn)
            };
            let fits = MAX_DATA_DEPTH - around;
            assert_eq!(run(fits).unwrap().affected, 1, "{op} {path}");
            // The value alone is within the limit; the document it makes isn't.
            for levels in [fits + 1, MAX_DATA_DEPTH] {
                assert_bad_document(run(levels), op);
            }
            for levels in TOO_DEEP {
                assert_bad_query(run(levels), op);
            }
        }

        let db = open();
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        let bare = |levels| t.find(doc! {}).update(field(None, "v", nested(levels)));
        assert_eq!(bare(99).execute(&txn).unwrap().affected, 1);
        assert_bad_query(bare(DEEP).execute(&txn), "bare field");
        let deep = owned(1, DEEP);
        let set =
            ManuallyDrop::new(doc! { "$set": Bson::Document(ManuallyDrop::into_inner(deep)) });
        assert_bad_query(t.find(doc! {}).update(&*set).execute(&txn), "owned update");
    });
}

#[test]
fn trigger_writes_are_limited() {
    on_small_stack(|| {
        for merge in [false, true] {
            let run = |levels: usize| {
                let db = open();
                let txn = db.begin(false).unwrap();
                let triggers = db.collection("t");
                triggers
                    .triggers()
                    .register("f", move |ctx: &TriggerCtx<'_>| {
                        let doc = document(1, levels);
                        if merge {
                            ctx.merge("audit", &doc)
                        } else {
                            ctx.put("audit", &doc)
                        }
                    });
                let bind = triggers.triggers();
                bind.create("f", TriggerFunction::from_name("f"))
                    .execute(&txn)
                    .unwrap();
                txn.commit().unwrap();
                let txn = db.begin(false).unwrap();
                triggers.insert_one(doc! { "_id": 2 }).execute(&txn)
            };
            run(MAX_DATA_DEPTH).unwrap();
            for levels in TOO_DEEP {
                assert_bad_document(run(levels), "trigger");
            }
        }
    });
}

/// Hooks run before the engine sees a document, and may decode it.
#[test]
fn hooks_never_see_a_document_too_deep_to_store() {
    on_small_stack(|| {
        for validator in [false, true] {
            let db = open();
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = Arc::clone(&calls);
            let txn = db.begin(false).unwrap();
            let t = db.collection("t");
            if validator {
                t.validators().register("f", move |_: &ValidatorCtx<'_>| {
                    seen.fetch_add(1, Ordering::Relaxed);
                    Ok(Verdict::Accept)
                });
                let func = ValidatorFunction::from_name("f");
                t.validators().create("f", func).execute(&txn).unwrap();
            } else {
                t.triggers().register("f", move |_: &TriggerCtx<'_>| {
                    seen.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                });
                let func = TriggerFunction::from_name("f");
                t.triggers().create("f", func).execute(&txn).unwrap();
            }
            txn.commit().unwrap();

            let txn = db.begin(false).unwrap();
            let deep = document(2, DEEP);
            assert_bad_document(t.insert_one(&deep).execute(&txn), "insert");
            assert_bad_document(t.upsert_many([&deep]).execute(&txn), "upsert");
            let replace = t.find(doc! {}).replace(&deep);
            assert_bad_document(replace.execute(&txn), "replace");
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            t.insert_one(document(2, MAX_DATA_DEPTH))
                .execute(&txn)
                .unwrap();
            assert!(calls.load(Ordering::Relaxed) > 0);
        }
    });
}

#[test]
fn imported_data_is_limited() {
    on_small_stack(|| {
        let dir = tempfile::tempdir().unwrap();
        let import = |mode| {
            let options = ImportOptions {
                on_collision: mode,
                ..Default::default()
            };
            let target = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
            target.import(dir.path(), options)
        };
        open().export(dir.path(), ExportOptions::default()).unwrap();
        let streams: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| !path.ends_with("manifest.bson"))
            .collect();
        for (levels, fits) in [(MAX_DATA_DEPTH, true)]
            .into_iter()
            .chain(TOO_DEEP.map(|levels| (levels, false)))
        {
            for path in &streams {
                std::fs::write(path, document(1, levels).as_bytes()).unwrap();
            }
            for mode in [
                OnCollision::Error,
                OnCollision::Overwrite,
                OnCollision::Skip,
            ] {
                if fits {
                    assert_eq!(import(mode).unwrap().total_documents(), 2);
                } else {
                    assert_bad_document(import(mode), "stream");
                }
            }
        }

        // A field the manifest doesn't know is skipped, which recurses as well.
        std::fs::write(dir.path().join("manifest.bson"), nested(DEEP).as_bytes()).unwrap();
        assert_bad_document(import(OnCollision::Error), "manifest");
    });
}

// ── Queries ─────────────────────────────────────────────────────

fn sql<S: Store>(
    db: &Database<S>,
    query: &str,
    params: RawDocumentBuf,
) -> Result<Vec<RawBson>, DbError> {
    let txn = db.begin(true)?;
    let t = db.collection("t");
    t.query(query).params(params).iter_raw(&txn)?.collect()
}

#[test]
fn sql_parameters_are_limited() {
    on_small_stack(|| {
        let db = open();
        for query in [
            "SELECT VALUE @p FROM c",
            "SELECT VALUE 1 FROM c WHERE @p = @p",
            "SELECT VALUE ToString(@p) FROM c",
            "SELECT VALUE 1 FROM c WHERE IS_OBJECT(@p) GROUP BY @p",
        ] {
            let run = |levels| sql(&db, query, field(None, "p", nested(levels)));
            if !query.contains("GROUP BY") {
                assert_eq!(run(MAX_DATA_DEPTH).unwrap().len(), 1, "{query}");
            }
            for levels in TOO_DEEP {
                assert_bad_query(run(levels), query);
            }
        }
        let txn = db.begin(true).unwrap();
        let deep = owned(1, DEEP);
        let t = db.collection("t");
        let query = t.query("SELECT VALUE 1 FROM c").params(&*deep);
        assert_bad_query(query.explain(&txn), "owned parameters");
        assert_bad_query(query.analyze(&txn), "owned parameters");
        assert_bad_query(query.iter_raw(&txn).map(drop), "owned parameters");
    });
}

#[test]
fn owned_filters_are_limited() {
    on_small_stack(|| {
        let db = open();
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        let deep = owned(1, DEEP);
        let find = || t.find(&*deep);
        assert_bad_query(find().iter_raw(&txn).map(drop), "find");
        assert_bad_query(find().explain(&txn), "explain");
        assert_bad_query(find().distinct("n").iter_raw(&txn).map(drop), "distinct");
        assert_bad_query(find().delete().execute(&txn), "delete");
        assert_bad_query(find().replace(doc! {}).execute(&txn), "replace");
        let update = find().update(doc! { "$set": { "n": 2 } });
        assert_bad_query(update.execute(&txn), "update");
        assert_bad_query(find().watch(|_| {}).map(drop), "watch");
        assert_bad_query(find().stream().map(drop), "stream");

        // Raw or owned, a filter as deep as the query limit allows still runs.
        let logical = (0..60).fold(doc! { "n": { "$in": [1] } }, |inner, i| {
            let op = if i % 2 == 0 { "$and" } else { "$or" };
            doc! { op: [inner] }
        });
        let raw = RawDocumentBuf::try_from(&logical).unwrap();
        assert_eq!(t.find(raw).iter_raw(&txn).unwrap().count(), 1);
        assert_eq!(t.find(logical).iter_raw(&txn).unwrap().count(), 1);

        // A scope is the one nested value a filter can compare with.
        let scope = |levels: usize| {
            let code = bson::RawJavaScriptCodeWithScope {
                code: "f".into(),
                scope: nested(levels),
            };
            let filter = field(None, "n", RawBson::JavaScriptCodeWithScope(code));
            t.find(filter).iter_raw(&txn).map(Iterator::count)
        };
        assert_eq!(scope(MAX_DATA_DEPTH).unwrap(), 0);
        assert_bad_query(scope(DEEP), "scope");
    });
}

/// A query can wrap a value of the full depth in more levels of its own.
#[test]
fn values_a_query_builds_may_pass_the_limit() {
    on_small_stack(|| {
        let db = open();
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        t.find(doc! {})
            .replace(document(1, MAX_DATA_DEPTH))
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        let nest = |n: usize, open: &str, close: &str| {
            let value = format!("{}c{}", open.repeat(n), close.repeat(n));
            sql(&db, &format!("SELECT VALUE {value} FROM c"), rawdoc! {})
        };
        // 1 row each: raw construction, and functions over owned values.
        assert_eq!(nest(50, "{\"a\": ", "}").unwrap().len(), 1);
        for (open, close) in [("SetUnion([", "], [])"), ("ARRAY_CONCAT([", "], [])")] {
            // The inner literal is built raw, then decoded as an argument.
            assert_bad_query(nest(1, open, close), open);
        }
        let grouped = "SELECT c.v FROM c GROUP BY c.v";
        assert_eq!(sql(&db, grouped, rawdoc! {}).unwrap().len(), 1);
    });
}

#[test]
fn udf_results_are_limited() {
    on_small_stack(|| {
        let db = open();
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        t.functions().register("nest", |args: &[Value]| {
            let levels = match args {
                [Value::Defined(Bson::Int64(n))] => *n as usize,
                _ => 0,
            };
            Ok(Value::defined(
                (1..levels).fold(doc! {}, |inner, _| doc! { "a": inner }),
            ))
        });
        let func = UdfFunction::from_name("nest");
        t.functions().create("nest", func).execute(&txn).unwrap();
        txn.commit().unwrap();
        let run = |n: usize| {
            let query = format!("SELECT VALUE udf.nest({n}) FROM c");
            sql(&db, &query, rawdoc! {})
        };
        assert_eq!(
            run(MAX_DATA_DEPTH).unwrap(),
            [nested(MAX_DATA_DEPTH).into()]
        );
        // Dropping a much deeper owned value overflows inside `bson`.
        for levels in [MAX_DATA_DEPTH + 1, 2_000] {
            assert_bad_query(run(levels), "udf");
        }
    });
}

// ── Reads ───────────────────────────────────────────────────────

/// Decoding a document at the limit into `Document` takes about 26 KB of stack
/// per level in an unoptimized build (in `bson`'s deserializer), so it needs
/// more than 2 MB there. An optimized build takes about 2.5 KB.
#[test]
fn typed_reads_at_the_limit() {
    let stack = if cfg!(debug_assertions) { 8 } else { 2 };
    on_stack(stack << 20, || {
        let db = open();
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        let want = document(1, MAX_DATA_DEPTH);
        t.upsert_many([&want]).execute(&txn).unwrap();
        let want = Document::try_from(&want).unwrap();
        let mut found = t.find(doc! {}).iter::<Document>(&txn).unwrap();
        assert_eq!(found.next().unwrap().unwrap(), want);
        let query = t.query("SELECT VALUE c FROM c");
        let mut found = query.iter::<Document>(&txn).unwrap();
        assert_eq!(found.next().unwrap().unwrap(), want);
    });
}

/// A database holding two documents nested `levels` levels, as a version of
/// Slate without the limit would have stored them.
fn stored_before_the_limit(levels: usize, dir: &std::path::Path) -> Database<RedbStore> {
    let path = dir.join(format!("{levels}.redb"));
    let placeholders = [1, 2].map(|id| rawdoc! { "_id": id, "placeholder": true });
    {
        let db = DatabaseBuilder::new()
            .open(RedbStore::open(&path).unwrap())
            .unwrap();
        let txn = db.begin(false).unwrap();
        let t = db.collections().create("t").execute(&txn).unwrap();
        t.insert_many(&placeholders).execute(&txn).unwrap();
        txn.commit().unwrap();
    }
    // A record is a header and then the document: swap the document.
    let store = RedbStore::open(&path).unwrap();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(slate_db::DEFAULT_CF).unwrap();
    let records: Vec<_> = txn
        .scan_prefix(&cf, b"")
        .unwrap()
        .map(|entry| entry.map(|(k, v)| (k.to_vec(), v.to_vec())).unwrap())
        .collect();
    let mut swapped = 0;
    for (key, value) in records {
        for (id, placeholder) in [1, 2].into_iter().zip(&placeholders) {
            if let Some(header) = value.strip_suffix(placeholder.as_bytes()) {
                let record = [header, document(id, levels).as_bytes()].concat();
                txn.put(&cf, &key, &record).unwrap();
                swapped += 1;
            }
        }
    }
    assert_eq!(swapped, 2);
    txn.commit().unwrap();
    drop(store);
    DatabaseBuilder::new()
        .open(RedbStore::open(&path).unwrap())
        .unwrap()
}

#[derive(Debug, serde::Deserialize)]
struct IdOnly {
    #[serde(rename = "_id")]
    _id: i32,
}

#[test]
fn stored_documents_that_are_too_deep_stay_reachable() {
    on_small_stack(|| {
        let dir = tempfile::tempdir().unwrap();
        // One more than the limit for the field too, not just its document.
        for levels in [MAX_DATA_DEPTH + 2, 1_000, DEEP] {
            let db = stored_before_the_limit(levels, dir.path());
            let txn = db.begin(false).unwrap();
            let t = db.collection("t");
            let all = || t.find(doc! {});
            let query = |q: &str| -> Result<Vec<RawBson>, DbError> {
                t.query(&format!("SELECT {q}")).iter_raw(&txn)?.collect()
            };

            // Raw reads, and queries that don't go into the deep value.
            let raw: Vec<_> = all().iter_raw(&txn).unwrap().map(Result::unwrap).collect();
            assert_eq!(raw, [document(1, levels), document(2, levels)]);
            assert_eq!(query("* FROM c WHERE c._id < 2").unwrap().len(), 1);
            assert_eq!(query("VALUE c.v.a.a FROM c").unwrap().len(), 2);
            assert_eq!(query("VALUE [c.v] FROM c ORDER BY c._id").unwrap().len(), 2);
            for path in ["v", "v.a", "v.[]"] {
                let create = t.indexes().create(path, IndexOptions::default());
                create.execute(&txn).unwrap();
            }

            // Anything that decodes, compares or hashes it.
            let typed = all().iter::<IdOnly>(&txn).unwrap().next();
            assert_bad_document(typed.unwrap(), "struct");
            let typed = all().iter::<Document>(&txn).unwrap().next();
            assert_bad_document(typed.unwrap(), "document");
            let star = t.query("SELECT * FROM c");
            let typed = star.iter::<Bson>(&txn).unwrap().next();
            assert_bad_document(typed.unwrap(), "sql value");
            let distinct = all().distinct("v").iter_raw(&txn).unwrap();
            assert_bad_query(distinct.collect::<Result<Vec<_>, _>>(), "distinct");
            for q in [
                "DISTINCT VALUE c FROM c",
                "c.v FROM c GROUP BY c.v",
                "VALUE COUNT(1) FROM c GROUP BY c",
                "VALUE c._id FROM c ORDER BY c.v",
                "VALUE c._id FROM c WHERE c.v = c.v",
                "VALUE c._id FROM c WHERE c = c",
                "VALUE ToString(c) FROM c",
                "VALUE ARRAY_CONTAINS([c.v], c.v) FROM c",
                "VALUE MAX(c) FROM c",
            ] {
                assert_bad_query(query(q), q);
            }

            // An update must leave a document that is within the limit.
            let update = |u: Document| all().update(u).one().execute(&txn);
            assert_bad_document(update(doc! { "$set": { "n": 1 } }), "in-place update");
            assert_bad_query(update(doc! { "$set": { "n.m": 1 } }), "dotted update");
            let merge = t.merge_many([doc! { "_id": 1, "n": 1 }]);
            assert_bad_document(merge.execute(&txn), "merge");
            assert_eq!(update(doc! { "$unset": { "v": 1 } }).unwrap().affected, 1);
            let two = || t.find(doc! { "_id": 2 });
            let replaced = two().replace(doc! { "v": 1 }).execute(&txn).unwrap();
            assert_eq!(replaced.affected, 1);
            assert_eq!(all().iter::<IdOnly>(&txn).unwrap().flatten().count(), 2);
            txn.rollback().unwrap();

            let txn = db.begin(false).unwrap();
            assert_eq!(all().delete().execute(&txn).unwrap().affected, 2);
            txn.commit().unwrap();
        }
    });
}

#[test]
fn deep_arrays_group_and_compare_at_the_limit() {
    on_small_stack(|| {
        let db = open();
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        for id in [1, 2] {
            let mut array = RawArrayBuf::new();
            array.push(nested(MAX_DATA_DEPTH - 2));
            t.upsert_many([field(Some(id), "v", RawBson::Array(array))])
                .execute(&txn)
                .unwrap();
        }
        let values = t.find(doc! {}).distinct("v").iter_raw(&txn).unwrap();
        assert_eq!(values.map(Result::unwrap).count(), 1);
        txn.commit().unwrap();
        for (q, rows) in [
            ("SELECT DISTINCT VALUE c.v FROM c", 1),
            ("SELECT VALUE COUNT(1) FROM c GROUP BY c.v", 1),
            ("SELECT VALUE 1 FROM c WHERE c.v = c.v", 2),
            ("SELECT VALUE c._id FROM c ORDER BY c.v", 2),
            ("SELECT VALUE ToString(c) FROM c", 2),
        ] {
            assert_eq!(sql(&db, q, rawdoc! {}).unwrap().len(), rows, "{q}");
        }
    });
}
