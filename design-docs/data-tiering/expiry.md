# Expiry for keys on flash

Covers #56 (passive expiry), #57 (active expiry) and #58 (replicas).

## Problem in plain steps

Before this change a key with a TTL was never spilled. `isSpillCandidate()`
refused it, because expiry deletes keys without looking at where the value is.
Two things go wrong if that refusal is just lifted:

1. The active expiry cycle (background, no client) picks a key whose TTL has
   passed and frees it. If that key's spill or fetch is in flight, the storage
   engine still holds a pointer to the entry, so the completion touches freed
   memory.
2. A key on flash that expires is never fetched back, so nothing deletes its
   flash record. The record stays on flash until the storage engine evicts it.

The goal: a key with a TTL can be spilled, and it expires while it is on flash
or in flight, without reading its value back.

## What the code already gives us

- A spilled key keeps its entry in memory. The entry holds the key name and the
  TTL (`objectGetExpire()` reads the entry header, not the value). Only the
  value is freed. So the valkey server always knows when a flash key expires.
- The entry stays in `db->expires`, so the active expiry scan already visits
  flash keys.
- Lazy expiry (`expireIfNeeded`) and the active cycle
  (`activeExpireCycleTryExpire`) both end in
  `deleteExpiredKeyAndPropagateWithDictIndex()`.
- A fetch (`get_async`) consumes the flash record. So a key in memory has no
  record on flash.
- The command entry guard (`extStorageBlockClientIfRequired`) blocks any
  command whose key is not `ONLY_MEMORY`, and starts the fetch.

## Design

Expiry stays in the valkey server. The storage engine never sees a TTL.

### 1. The PENDING_DELETION state

`STORAGE_STATE_PENDING_DELETION` (4) means the key is logically gone, its flash
record is being deleted, and no command may read or write it until the delete
completes. The 3-bit `storage_state` field has room for it.

Transitions:

| From | To | When |
|---|---|---|
| `ONLY_FLASH` | `PENDING_DELETION` | an expired key's `del_async` was accepted |
| `PENDING_DELETION` | gone | the delete completed, with `STORAGE_OK` or with an error, and expiry may delete keys |
| `PENDING_DELETION` | stays, on the deferred list | the delete completed while expiry may not delete keys (CLIENT PAUSE WRITE, failover, import mode, loading) |
| deferred | gone | expiry may delete keys again, or a flush or SWAPDB drains |

A key never goes from `PENDING_DELETION` back to `ONLY_FLASH`, since its record
may already be gone.

A key in `PENDING_DELETION` acts as already expired. The entry guard blocks
commands on it, the same way it blocks on the transit states, so they wait for
the delete and then see a missing key. Lookups that have no guard
(`RANDOMKEY`, `SCAN`) get `KEY_EXPIRED` and skip it. RDB save and full sync
should treat it as logically deleted, which is TODO(#64) since a value off
memory can't be saved yet.

Expiry is the only user for now. DEL and UNLINK specific behaviour, for example
keeping the entry for a command that runs again, is TODO(#48). The completion
does not decide between expiry and DEL by checking the TTL.

### 2. One hook, `extStorageTryExpire()`

`expireIfNeededWithDictIndex()` and `activeExpireCycleTryExpire()` call
`extStorageTryExpire(db, key, entry)` once they have decided an expired key
should be deleted. It returns `EXT_STORAGE_EXPIRE_NOW` (delete it now),
`EXT_STORAGE_EXPIRE_DELETING` (the delete of its flash record is in flight) or
`EXT_STORAGE_EXPIRE_LATER` (nothing was started). Built out, it is an inline
that returns `NOW`.

- `ONLY_MEMORY`, or data tiering off: `NOW`, the key is deleted as usual.
- `ONLY_FLASH`: submit `del_async` with a request that holds the entry and the
  db id. On `STORAGE_OK` the request takes an entry reference and the entry
  becomes `PENDING_DELETION`. On `STORAGE_WOULDBLOCK` nothing changes and
  `total_num_expiry_skipped_queue_full` goes up. Any other answer changes
  nothing and counts in `total_num_deletes_refused`. Returns `DELETING` when
  the delete was accepted, `LATER` otherwise.
- `PENDING_DELETION`: `DELETING`, the delete is already in flight.
- `COPYING_TO_FLASH` or `COPYING_TO_MEMORY`: `LATER`, and
  `total_num_expiry_skipped_in_transit` goes up.

Anything but `NOW` means "expired, not deleted yet", so lookups return
`KEY_EXPIRED`. The hook never polls, waits or panics. Unlike `fetchItem()` it does not
wait for room in a full queue.

This is the hook form rule A.1.1 allows: core calls one tiering function and
gets an answer. It does not read the storage state itself.

### 3. Passive expiry (#56)

The entry guard calls `expireIfNeeded()` (exported from `db.c` for this) on an
`ONLY_FLASH` key before it decides to block or fetch. For an expired key on a
primary that submits the delete, so the guard blocks the command on a
`PENDING_DELETION` key without a fetch. When the key is removed the command
runs and sees a missing key.

When a normal lookup would not delete the key (replicas, import mode, paused
expiry, lazy expiry disabled), or the storage engine can't take the delete,
the key stays `ONLY_FLASH` and the guard fetches it as before.

### 4. Active expiry (#57)

`activeExpireCycleTryExpire()` returns 1 for `DELETING`, so the key counts as
expired and the cycle keeps going through a db full of expired keys on flash,
the same as for keys in memory. It returns 0 for `LATER`, and a later cycle
tries the key again.

### 5. The delete completion

`handleDeleteCompletion()` decrements `num_items_deleting_from_storage` and
counts the result. An error counts in `total_num_delete_errors`. The key is
still removed, since it is logically gone, and its record stays on flash until
the storage engine evicts it or a put of the same key replaces it.

Then `finishPendingDeletion()` runs. If the entry is still in its db and still
`PENDING_DELETION`:

- On a primary where `getExpirationPolicyWithFlags(0)` is
  `POLICY_DELETE_EXPIRED`, it calls `deleteExpiredKeyAndPropagateWithDictIndex()`
  inside an execution unit. The DEL or UNLINK is propagated, the `expired`
  keyspace event fires and `expired_keys` goes up.
- On a replica (a primary demoted while the delete was in flight), it deletes
  the key locally and does not propagate. The primary sends its own DEL.
- Otherwise the request goes on the deferred list, the entry stays
  `PENDING_DELETION`, and `extStorageBeforeSleep()` finishes the list in order
  once the policy allows. `num_keys_deletion_deferred` reports its length.

When it finishes, it always unblocks the clients waiting on the key name,
whether or not it found the entry, then drops the request's reference.

The value of an entry in `PENDING_DELETION` is NULL. `dbGenericDeleteWithDictIndex()`
frees such an entry with `decrRefCount()` and never hands it to lazy free,
which would try to size the value (`lazyfree-lazy-expire` is yes by default).

### 6. Flush and SWAPDB

The completion finds its key by db id. `extStorageDrain()` waits until no spill
and no delete is in flight, then finishes every deferred delete whatever the
policy, since the caller is about to move or free the keys. `emptyData()` and
`dbSwapDatabases()` call it first. A DEBUG pause is lifted so the wait ends.

### 7. Same-key ordering

The storage engine contract does not promise that requests for the same key
take effect in submission order, and this design does not add that promise. A
key's record is deleted only from `ONLY_FLASH`, after its put completed. While
the key is `PENDING_DELETION`, commands that name it block, and flush and
SWAPDB wait for the delete. So on those paths no SET or new spill of that key
name can start until the delete finished. Writes in MULTI or a script to a key
they don't declare can still remove or recreate it, which is TODO(#45).

### 8. Lift the TTL gate on primaries

`isSpillCandidate()` no longer refuses keys with a TTL on a primary. A replica
still refuses them, with TODO(#74): the primary's DEL for a key on flash would
make the entry guard fetch and block the primary's client, which
`blockClient()` does not allow. Hashes with field expirations stay refused, see
below.

### 9. Reading an in-transit entry's header

Rule A.4.2 says the main thread does not touch an entry handed to a storage
engine. `AGENTS.md` now records the exception this design needs: expiry reads
the entry's header (`storage_state`, the expire time and the key name) while
the entry is in transit. The storage engine only reads the entry, to serialize
the value, and never writes these fields.

## Hashes with field expirations

Kept out of this change. `isSpillCandidate()` still refuses a hash with field
expirations, with TODO(hash field TTL spill issue not filed yet).

Field expiry data (the volatile set) lives inside the hash value, so it is
freed on spill. Letting such a hash spill needs three more changes:

- `keys_with_volatile_items` holds a pointer to the hash entry. The scan
  callback asserts `hashTypeHasVolatileFields()`, which is false off memory. It
  must skip, or the entry must be untracked at spill completion and tracked
  again at fetch completion.
- `dbGenericDelete` untracks a hash only if `hashTypeHasVolatileFields()`, which
  is false off memory, so deleting a flash hash would leave a dangling pointer.
- Active field expiry cannot run on a hash on flash, because the next field
  deadline is inside the value.

| Option | What happens | Cost |
|---|---|---|
| A. Keep refusing them | Hashes with field TTLs stay in memory. | They never tier. |
| B. Lazy only | They spill. Expired fields are removed when the hash is next read (the guard fetches it first). | Expired fields sit on flash until the next access. |
| C. Track the next deadline in memory | Active cycle fetches the hash when a field is due. | New per-hash state and a fetch started with no client. |

A is built. B is the next step if hash field TTLs matter for the benchmarks.

## Replicas (#58)

Expiring a flash key on a primary goes through
`deleteExpiredKeyAndPropagateWithDictIndex()`, so replicas and the AOF receive
one ordinary DEL or UNLINK. A test checks the replication stream.

A replica does not spill keys with a TTL (section 8), so a replicated DEL for
an expiring key always finds it in memory there. This means a replica keeps
keys with a TTL in memory while its primary spills them, so with mostly TTL
keys the replica can need much more memory than the primary, until TODO(#74)
lets replicas spill them.

## Behaviour changes

- RANDOMKEY on a primary returns nil after its tries when every key is volatile
  and expired but can't be deleted yet (on flash with a delete in flight, or in
  transit), although such keys still exist. Upstream deletes expired keys as
  it meets them, so it returns nil only once the db is empty. This is option
  A1 in "RANDOMKEY: open decision" below.
- A command on an expired key on flash waits for the delete before it replies.
  If the delete finishes during CLIENT PAUSE WRITE, the command waits until the
  pause ends.
- `expired` events, `expired_keys` and the propagated DEL for a key on flash
  come when the delete completes, not when the key is first found expired.

## RANDOMKEY: open decision

Problem: an expired key on flash can't leave the db until its delete
completes, and completions are handled only between commands. Upstream
`dbRandomKey()` on a primary deletes each expired key it picks and picks
again. If every key is expired and on flash, that loop never ends.

**Option A, submit and move on.** This is the current code. An expired key
on flash gets its delete sent and the loop picks again. Keys already pending
deletion or in transit are skipped. When every key in the db has a TTL, the
loop gives up after 100 such tries. On give-up it can:

- A1: return nil. This is what the code does today. Nil can come back while
  expired keys still exist, which breaks the "nil only when the db is empty"
  contract.
- A2: return the last key name picked, as upstream does on replicas. A GET on
  that name then waits for the delete and gets nil.

Cost: no waiting on flash, and no completions run inside a command.

**Option B, wait for completions inside the loop.** This is what ElastiCache
does. It handles finished storage requests after each expired pick, so
pending keys really leave the db. Handling only what has already finished
still needs a try limit. Waiting for the deletes stalls the valkey server for
the flash latency. Either way, completion code (spills, fetches, propagated
DELs, the pause hold, waking clients) runs inside a command, and every
completion path would need a review for that.

Decision: open. The current code is A1.

## Metrics

In `INFO ext_storage`:

- `ext_storage_num_items_deleting_from_storage`: deletes in flight.
- `ext_storage_total_num_delete_errors`: deletes that completed with an error.
  The key is still removed, so its record may stay on flash.
- `ext_storage_total_num_deletes_refused`: deletes the storage engine refused
  for a reason other than a full queue.
- `ext_storage_num_keys_deletion_deferred`: finished deletes whose keys expiry
  may not remove yet.
- `ext_storage_total_num_keys_expired_on_storage`: expired keys on flash
  removed without a fetch.
- `ext_storage_total_num_expiry_skipped_in_transit`: expiries put off because
  the key was being spilled or fetched.
- `ext_storage_total_num_expiry_skipped_queue_full`: expiries put off because
  the storage engine's queue was full.

`total_num_items_deleted_from_storage` counts deletes that completed with
`STORAGE_OK`.

## Tests

Tcl in `tests/unit/ext-storage.tcl`, each on the mock and FlashCache:

1. A command on an expired list on flash, with default lazy free settings, sees
   no key and nothing is fetched.
2. Active expiry deletes strings and lists on flash without a fetch and keeps a
   live key.
3. A SET on a key pending deletion (held with PAUSE-BACKGROUND) blocks, then
   runs on a missing key. The new value spills and reads back. Looped.
4. A key set again right after it expires on flash keeps the new value. Looped,
   without pauses.
5. A fetch in flight for a key that expires returns no key.
6. RANDOMKEY returns nothing and SCAN skips a key pending deletion and an
   expired key in transit, without hanging.
7. Expiring a key on flash puts one UNLINK in the replication stream.
8. SWAPDB with a delete in flight (PAUSE-BACKGROUND) waits for it and wakes a
   client blocked on the key.
9. FLUSHALL with a delete in flight and a blocked client does the same.
10. A client blocked on a key pending deletion wakes when a script deletes the
    key it doesn't declare, so the completion no longer finds the entry.
11. A delete that completes during CLIENT PAUSE WRITE is deferred, the key
    stays until the pause ends, then one UNLINK is propagated.
12. A replica keeps keys with a TTL in memory (the throttle test).
13. Active expiry removes 3000 cold expired keys on flash within 8 s, with no
    fetch.

Tcl in `tests/unit/moduleapi/storage_engine.tcl`: with the `hellostorage`
module loaded with `faildeletes`, a GET on an expired key on flash replies
within a deadline, the key is removed and the failed delete is counted, and
active expiry does the same. With the `hooks` module loaded, which subscribes
to key events, an expired key in memory gets one key event and an expired key
on flash gets none.

gtest in `src/unit/test_ext_storage.cpp`: a primary spills keys with a TTL and a
replica does not, the guard puts an expired key on flash in `PENDING_DELETION`
and the completion removes it, and a full queue makes the guard fetch instead.

## Not covered

- DEL and UNLINK of a flash key without a fetch: TODO(#48).
- TYPE, TTL, EXISTS and OBJECT without a fetch: #53.
- Making KEYS, SCAN, RANDOMKEY and DBSIZE fetch-free: #52.
- Flush deleting flash records, and fetches in flight during an async flush:
  TODO(#51).
- RDB save and full sync of keys off memory, including `PENDING_DELETION`:
  TODO(#64).
- A cap on deletes in flight from the active cycle: TODO(#136).
- A completion handled while `fetchItem()` waits for room can leave a
  multi-key command blocked: TODO(#136). It predates this change.
- MOVE and COPY into another db where the destination is an expired key on
  flash: TODO, issue not filed yet.
- Writes in MULTI or a script to an undeclared key pending deletion: TODO(#45).
- Modules get no unlink key event for a key on flash, since its value is not
  in memory: TODO(#81) at `moduleNotifyKeyUnlink`.
- AOF rewrite without the RDB preamble and atomic slot migration assert that
  every value is in memory: TODO(#64) in `rewriteObjectRio()`.
