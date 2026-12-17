use bson::raw::RawBsonRef;
use bson::{doc, rawdoc};
use slate_db::v2::{ValidatorFunction, WriteResult};
use slate_db::{DatabaseBuilder, DbError, ValidatorCtx, ValidatorError, Verdict};
use slate_store::MemoryStore;

fn main() -> Result<(), DbError> {
    // ── Open an in-memory database with native validators ──────
    // A validator is a native Rust function that inspects the candidate
    // document and returns `Verdict::Accept` to pass, or
    // `Verdict::reject(reason)` to reject the write. They are registered in a
    // database-scoped bag (here, before open via `with_validator`) and bound
    // per-collection below.
    let db = DatabaseBuilder::new()
        // 1) "name" must be a non-empty string.
        .with_validator("require_name", |ctx: &ValidatorCtx<'_>| {
            match ctx.doc().get_str("name") {
                Ok(name) if !name.is_empty() => Ok(Verdict::Accept),
                _ => Ok(Verdict::reject(
                    "name is required and must be a non-empty string",
                )),
            }
        })
        // 2) "age", if present, must be a non-negative number. Match every numeric
        //    type: an update such as `$inc` can store a different one.
        .with_validator("valid_age", |ctx: &ValidatorCtx<'_>| {
            let valid = match ctx.doc().get("age") {
                Ok(None) => true, // age is optional
                Ok(Some(RawBsonRef::Int32(age))) => age >= 0,
                Ok(Some(RawBsonRef::Int64(age))) => age >= 0,
                Ok(Some(RawBsonRef::Double(age))) => age >= 0.0,
                Ok(Some(_)) => false,
                Err(e) => return Err(ValidatorError::Body(e.to_string())),
            };
            Ok(if valid {
                Verdict::Accept
            } else {
                Verdict::reject("age must be a non-negative number")
            })
        })
        .open(MemoryStore::new())?;

    // ── Create a "users" collection ─────────────────────────────
    // "legacy" is stored before any validator is bound, so its negative age
    // gets in. Binding a validator does not check existing documents.
    let txn = db.begin(false)?;
    db.cf("app").collections().create("users").execute(&txn)?;
    db.cf("app")
        .collection("users")
        .insert_one(doc! { "_id": "legacy", "name": "Dana", "age": -1 })
        .execute(&txn)?;
    txn.commit()?;

    // ── Bind the validators to the collection ───────────────────
    // The binding is durable and per-collection: it maps the validator name to
    // a native function in the bag. (The name and the bag function happen to
    // match here, but they need not.)
    let txn = db.begin(false)?;
    db.cf("app")
        .collection("users")
        .validators()
        .create("require_name", ValidatorFunction::from_name("require_name"))
        .execute(&txn)?;
    db.cf("app")
        .collection("users")
        .validators()
        .create("valid_age", ValidatorFunction::from_name("valid_age"))
        .execute(&txn)?;
    txn.commit()?;

    // ── Successful insert ───────────────────────────────────────
    println!("--- insert valid document ---");
    let txn = db.begin(false)?;
    db.cf("app")
        .collection("users")
        .insert_one(doc! { "_id": "u1", "name": "Alice", "age": 30 })
        .execute(&txn)?;
    txn.commit()?;
    println!("  OK: inserted Alice\n");

    // ── Another successful insert (age is optional) ─────────────
    println!("--- insert valid document (no age) ---");
    let txn = db.begin(false)?;
    db.cf("app")
        .collection("users")
        .insert_one(doc! { "_id": "u2", "name": "Bob" })
        .execute(&txn)?;
    txn.commit()?;
    println!("  OK: inserted Bob\n");

    // ── Failed insert: missing name ─────────────────────────────
    // Each failure case uses a block so the transaction is dropped
    // (releasing the write lock) before we begin the next one.
    println!("--- insert document with missing name ---");
    {
        let txn = db.begin(false)?;
        let result = db
            .cf("app")
            .collection("users")
            .insert_one(doc! { "_id": "u3", "age": 25 })
            .execute(&txn);
        match result {
            Ok(_) => println!("  BUG: should have been rejected"),
            Err(e) => println!("  REJECTED: {e}\n"),
        }
    }

    // ── Failed insert: negative age ─────────────────────────────
    println!("--- insert document with negative age ---");
    {
        let txn = db.begin(false)?;
        let result = db
            .cf("app")
            .collection("users")
            .insert_one(doc! { "_id": "u4", "name": "Charlie", "age": -5 })
            .execute(&txn);
        match result {
            Ok(_) => println!("  BUG: should have been rejected"),
            Err(e) => println!("  REJECTED: {e}\n"),
        }
    }

    // ── Failed insert: empty name ───────────────────────────────
    println!("--- insert document with empty name ---");
    {
        let txn = db.begin(false)?;
        let result = db
            .cf("app")
            .collection("users")
            .insert_one(doc! { "_id": "u5", "name": "", "age": 20 })
            .execute(&txn);
        match result {
            Ok(_) => println!("  BUG: should have been rejected"),
            Err(e) => println!("  REJECTED: {e}\n"),
        }
    }

    // ── Every other write is checked too ────────────────────────
    // The validator sees the final document: after the update or merge is
    // applied, and before it is stored.
    let users = db.cf("app").collection("users");
    let txn = db.begin(false)?;
    println!("--- make Alice's age negative ---");
    report(
        "update",
        users
            .find(rawdoc! { "_id": "u1" })
            .update(rawdoc! { "$set": { "age": -1 } })
            .execute(&txn),
    );
    report(
        "$inc",
        users
            .find(rawdoc! { "_id": "u1" })
            .update(rawdoc! { "$inc": { "age": -100 } })
            .execute(&txn),
    );
    report(
        "replace",
        users
            .find(rawdoc! { "_id": "u1" })
            .replace(doc! { "name": "Alice", "age": -1 })
            .execute(&txn),
    );
    report(
        "upsert",
        users
            .upsert_many(vec![doc! { "_id": "u1", "name": "Alice", "age": -1 }])
            .execute(&txn),
    );
    report(
        "merge",
        users
            .merge_many(vec![doc! { "_id": "u1", "age": -1 }])
            .execute(&txn),
    );
    txn.rollback()?;

    // ── Repair a document that is already invalid ───────────────
    // Only the new state counts, so fixing the bad age is allowed. A change that
    // leaves it bad is not.
    println!("\n--- repair the legacy document ---");
    let txn = db.begin(false)?;
    report(
        "rename only",
        users
            .find(rawdoc! { "_id": "legacy" })
            .update(rawdoc! { "$set": { "name": "Dan" } })
            .execute(&txn),
    );
    report(
        "fix the age",
        users
            .find(rawdoc! { "_id": "legacy" })
            .update(rawdoc! { "$set": { "age": 41 } })
            .execute(&txn),
    );
    txn.commit()?;

    // ── A rejected insert_many is not undone ────────────────────
    // Documents are written one at a time, so the ones before the rejected one
    // are still in the transaction. Roll back unless you want to keep them.
    println!("\n--- insert_many with a bad second document ---");
    let txn = db.begin(false)?;
    report(
        "insert_many",
        users
            .insert_many(vec![
                doc! { "_id": "u6", "name": "Eve", "age": 22 },
                doc! { "_id": "u7", "name": "Frank", "age": -1 },
            ])
            .execute(&txn),
    );
    let kept = users.find(rawdoc! { "_id": "u6" }).iter_raw(&txn)?.count();
    println!("  still in the transaction: {kept} (expected 1)");
    txn.rollback()?;
    println!("  rolled back\n");

    // ── Verify only valid documents were persisted ──────────────
    println!("--- final users ---");
    let txn = db.begin(true)?;
    let users: Vec<_> = db
        .cf("app")
        .collection("users")
        .find(rawdoc! {})
        .iter_raw(&txn)?
        .collect::<Result<Vec<_>, _>>()?;

    for u in &users {
        print!("  {} — {}", u.get_str("_id")?, u.get_str("name")?);
        if let Ok(age) = u.get_i32("age") {
            print!(", age {age}");
        }
        println!();
    }
    println!("Total users: {} (expected 3)\n", users.len());
    drop(txn);

    println!("Done!");
    Ok(())
}

/// Print whether a write was accepted or rejected.
fn report(label: &str, result: Result<WriteResult, DbError>) {
    match result {
        Ok(r) => println!("  OK: {label} ({} written)", r.affected),
        Err(e) => println!("  REJECTED: {label}: {e}"),
    }
}
