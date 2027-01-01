# Triggers & Validators

Collections can attach **validators** (constraints) and **triggers** (side effects) that run during writes.

Both are **native Rust functions** — registered in a database-scoped bag and bound per collection (the [native-functions](./rfcs/native-functions.md) model, shared with UDFs), never code stored in the database. A validator is `Fn(&ValidatorCtx) -> Result<Verdict, ValidatorError>`; a trigger is `Fn(&TriggerCtx) -> Result<(), TriggerError>`. There is no embedded VM. See [Architecture](./architecture.md) for how each is wired.

Either way the *shape* is the same: mutations (insert, update, replace, delete, upsert, merge) have their hooks **resolved at plan time** from a `HookSnapshot` — a frozen view captured when the transaction begins — and the planner attaches them to the mutation plan the executor runs.

### What a validator checks

A validator sees the **final document, exactly as it will be stored**: after the update or merge is applied, with the original primary key kept, and with a generated `_id` filled in. It runs just before the write, for every verb that stores a document:

| Write | Document validated |
|-------|--------------------|
| `insert_one`, `insert_many` | The new document |
| `update` | The document after the update is applied |
| `replace` | The replacement, with the original primary key |
| `upsert_many`, `merge_many` | The new document, or the replaced/merged result if one exists |

Some consequences:

- A document that is already invalid, such as one stored before the validator was bound, can be repaired: only the new state counts. A change that leaves it invalid is rejected, even if it touches other fields.
- A write that stores nothing is not validated: a delete, or an update or merge that changes nothing.
- Binding a validator does not check documents already in the collection.
- Writes made by triggers are validated too: see below.

### Writes made by triggers

`ctx.put` and `ctx.merge` run the **target** collection's validators before storing anything, whether the target is another collection or the trigger's own. They check the document as it will be stored: for a merge into an existing row, the merged result. A merge that changes nothing is not validated, and `ctx.delete` never is, as for user writes.

If a validator rejects the document, or the target has a dangling validator binding, the document is not stored, the call returns `TriggerError::Invalid`, and the **user write that fired the trigger fails** with a validation error naming the trigger, the target collection and the reason:

```text
invalid document: trigger 'audit' wrote a document to 'audit_log' that was refused: valid_age: age must not be negative
```

The user write fails even if the trigger ignores the error, so a trigger cannot store around a validator or hide a rejection. Roll the transaction back afterwards, as for any failed write (see below).

**Equal numeric ids are one id.** `ctx.put` and `ctx.merge` update the document whose `_id` is the same number in another type, and it keeps its stored `_id`. `ctx.get` and `ctx.delete` find it too. See [Equal numeric ids](./querying.md#equal-numeric-ids).

**Trigger writes do not fire triggers.** A `ctx.put` into a collection with triggers of its own does not fire them: triggers are side effects of the user's write, not of each other's. This keeps the order of side effects simple, and a trigger that writes into its own collection cannot recurse, so there is no depth limit to hit. A trigger that needs another collection's side effect must do that work itself.

### A failed statement is not undone

Documents are validated and written one at a time, and a transaction has no per-statement rollback. If `insert_many` rejects its third document, the first two **stay in the transaction**, and so do any writes their triggers made. The same goes for every multi-document write (`update`, `delete`, `upsert_many`, `merge_many`) and every kind of failure, such as a duplicate key or a trigger error. Whether a failed statement should undo its own earlier writes is an open decision ([#54](https://github.com/definitelycarter/slate/issues/54)).

The transaction itself is still all-or-nothing, so after a failed write, roll back unless you want to keep the part that succeeded:

```rust
let txn = db.begin(false)?;
match users.insert_many(docs).execute(&txn) {
    Ok(_) => txn.commit()?,
    Err(e) => {
        txn.rollback()?; // committing here would keep the earlier documents
        return Err(e);
    }
}
```

### Node Types

**`WriteHooks`** — the validators and before-triggers carried by `Plan::Insert`, `Plan::Update`, `Plan::Replace`, and `Plan::Upsert`. Only the write node knows the final document, so it runs these hooks itself: build the document, validate it, fire the before-triggers, store it. A rejected document fires no triggers of its own.

A validator is `Fn(&ValidatorCtx) -> Result<Verdict, ValidatorError>`; if any returns `Verdict::Reject(reason)` — or errors, or panics — the document is not written and the statement fails. Validators are `Pure`: `ValidatorCtx` exposes only the candidate document (`ctx.doc()`), so a validator structurally cannot touch the database. Hooks are `(hook_name, native_function)` bindings; the executor resolves each against its live bag once per statement — a dangling binding (bound but unregistered) aborts the statement up front.

**`Node::Trigger`** — a tap, used before a delete. Fires each bound native trigger as a side effect, passing the document through unchanged. A trigger is `Fn(&TriggerCtx) -> Result<(), TriggerError>`: `ctx.action()` is the firing event, `ctx.doc()` the candidate document, and it has read-write access to *other* documents via `ctx.get`/`ctx.put`/`ctx.delete`/`ctx.merge` (the last a field-merge upsert: overlay a document's fields onto the row with the same pk, inserting it if absent). That access is **confined to the firing column family** — the context names a collection, never a cf, so cross-cf access is structurally impossible. An error or panic aborts the write (fail-safe). Like validators, the node carries `(trigger_name, native_function)` bindings, resolved against the live trigger bag once per statement — a dangling binding aborts the write up front.

**`Plan::Trigger`** — identical behavior to `Node::Trigger`, but wraps an entire `Plan` instead of a `Node`. Used for after-mutation triggers that need to see the result of the mutation.

### Lifecycle Events

Each mutation type fires before/after trigger pairs:

| Mutation | Before | After |
|----------|--------|-------|
| Insert | `inserting` | `inserted` |
| Update | `updating` | `updated` |
| Replace | `updating` | `updated` |
| Delete | `deleting` | `deleted` |

Upsert and merge fire the insert or update pair, depending on whether the document exists.

An update or merge that leaves the document unchanged stores nothing: it fires the before-trigger (`updating`) but not the after-trigger (`updated`), so a trigger that expects pairs will see an unmatched `updating`.

Before-triggers see the **source** document (old state for updates, new doc for inserts, including a generated `_id`). After-triggers see the **result** document (the doc as written to storage).

### Plan Trees

**Insert with validators and triggers:**

```
Plan::Trigger { action: "inserted", triggers }
  └── Plan::Insert { collection, hooks: { validators, triggers } }
        └── Node::Values([...docs])
```

**Update with validators and triggers** (replace has the same shape):

```
Plan::Trigger { action: "updated", triggers }
  └── Plan::Update { collection, assignments, hooks: { validators, triggers } }
        └── Filter → KeyLookup → IndexScan   (or Filter → Scan)
```

`EXPLAIN` lists the hooks on the write's line: `Update default_cf.users SET age = 5 validators=[valid_age] triggers=[audit]`.

**Delete (no validation — nothing being written):**

```
Plan::Trigger { action: "deleted", triggers }
  └── Plan::Delete { collection }
        └── Node::Trigger { action: "deleting", triggers }
              └── Filter → Scan
```

The delete node yields full documents (not `None`) so the after-trigger can see what was deleted.

**Upsert — special case:**

Upsert's trigger actions are runtime-conditional: `inserting`/`inserted` for new docs, `updating`/`updated` for existing docs. Because the action depends on whether the document already exists, the after-triggers are fired by the upsert node too, rather than by a `Plan::Trigger` wrapper.

### Hook Resolution

Hooks are not discovered at execution time. They come from the `HookSnapshot`:

1. `HookSnapshot` is captured at `begin()` time via `ArcSwap` (lock-free load).
2. slate-db's write builders read `snapshot.validators_for(cf, collection)` and `snapshot.triggers_for(cf, collection)` and pass the bindings to the planner in its `PlanContext`. Each binding is a `(name, native_function)` pair — the code resolves from the live bag at exec time.
3. The planner puts the validators and before-triggers in the write's `WriteHooks`, and wraps the plan for after-triggers.
4. If no hooks exist, `WriteHooks` is empty and no wrapper is added.

When a transaction commits after changing hook bindings (`triggers().create`, `validators().create`, `triggers().remove`, etc.), the `HookRegistry` is swapped with a fresh snapshot so subsequent transactions see the updated bindings. `register`/`unregister` are different: they change the live native-function bag immediately, with no transaction, so a binding resolves to the new code on its next execution.

