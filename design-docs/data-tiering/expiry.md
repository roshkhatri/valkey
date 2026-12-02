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
`EXT_STORAGE_EXPIRE_DELETING` (this call started the delete of its flash
record) or `EXT_STORAGE_EXPIRE_LATER` (nothing was started). Built out, it is
an inline that returns `NOW`.

- `ONLY_MEMORY`, or data tiering off: `NOW`, the key is deleted as usual.
- `ONLY_FLASH`: submit `del_async` with a request that holds the entry and the
  db id. On `STORAGE_OK` the request takes an entry reference and the entry
  becomes `PENDING_DELETION`. On `STORAGE_WOULDBLOCK` nothing changes and
  `total_num_expiry_skipped_queue_full` goes up. Any other answer changes
  nothing and counts in `total_num_deletes_refused`. Returns `DELETING` when
  the delete was accepted, `LATER` otherwise.
- `PENDING_DELETION`: `LATER`. The delete is already in flight, so nothing new
  starts and nothing is counted.
- `COPYING_TO_FLASH` or `COPYING_TO_MEMORY`: `LATER`, and
  `total_num_expiry_skipped_in_transit` goes up.

Anything but `NOW` means "expired, not deleted yet", so lookups return
`KEY_EXPIRED`. The hook never polls, waits or panics.

This is the hook form rule A.1.1 allows: core calls one tiering function and
gets an answer. It does not read the storage state itself.

### 3. Passive expiry (#56)

The entry guard calls `expireIfNeeded()` (exported from `db.c` for this) on an
`ONLY_FLASH` key before it decides to block or fetch. For an expired key on a
primary that submits the delete, so the guard blocks the command on a
`PENDING_DELETION` key without a fetch. When the key is removed the command
runs and sees a missing key.

A read-only command that upstream expiry gives `POLICY_KEEP_EXPIRED` (on a
replica, or while expiry is paused) sees an expired key as missing without
deleting it. So the guard neither blocks nor fetches it when the key is
`ONLY_FLASH` or `PENDING_DELETION`. The command's lookup then reports the key
missing and never reads its NULL value. Import mode keeps the fetch. MEMORY
USAGE is left out, since it reads the value without upstream expiry. A module
keyspace callback runs with lazy expiry off, so a keymiss callback that opens
the missed key would read its NULL value: TODO, issue not filed yet.

Otherwise, when a normal lookup would not delete the key (writes on a
replica, import mode, lazy expiry disabled), or the storage engine can't take
the delete, the key stays `ONLY_FLASH` and the guard fetches it as before. With
a full queue that fetch waits on the deferred fetch list for a free slot.

### 4. Active expiry (#57)

`activeExpireCycleTryExpire()` returns 1 for `DELETING`, so the key counts as
expired and the cycle keeps going through a db full of expired keys on flash,
the same as for keys in memory. It returns 0 for `LATER`, so a key already
pending deletion is not counted again, and a later cycle tries the key again.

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
  once the policy allows. `num_deletes_deferred` reports its length. The
  clients blocked on the key run again at once. A read then sees the key as
  missing, and anything else blocks again until the key is removed.

When it finishes, it always unblocks the clients waiting on the key name,
whether or not it found the entry, then drops the request's reference.

The `expired` event fires inside the poll of completions. A module that
flushes or swaps dbs from that event would wait in the drain for completions
the poll has not handled yet: TODO, issue not filed yet.

The value of an entry in `PENDING_DELETION` is NULL. `dbGenericDeleteWithDictIndex()`
frees such an entry with `decrRefCount()` and never hands it to lazy free,
which would try to size the value (`lazyfree-lazy-expire` is yes by default).

### 6. Flush and SWAPDB

The completion finds its key by db id. `extStorageDrain()` waits until no spill
and no delete is in flight, then finishes every deferred delete whatever the
policy, since the caller is about to move or free the keys. `emptyData()`,
`dbSwapDatabases()` and `swapMainDbWithTempDb()` (a diskless load with
swapdb on a replica) call it first. A DEBUG pause is lifted so the wait ends.
SWAPDB still moves keys on flash to another db id, whose records the storage
engine keys by the old one. That is #50.

### 7. Same-key ordering

The storage engine contract does not promise that requests for the same key
take effect in submission order, and this design does not add that promise. A
key's record is deleted only from `ONLY_FLASH`, after its put completed. While
the key is `PENDING_DELETION`, commands that name it block, and flush and
SWAPDB wait for the delete. So on those paths no SET or new spill of that key
name can start until the delete finished. Writes in MULTI or a script to a key
they don't declare can still remove or recreate it, which is TODO(#45).

### 8. Lift the TTL gate on primaries

`isSpillCandidate()` no longer refuses keys with a TTL on a primary. It refuses
a key whose TTL has already passed, since expiry frees it in memory, and a put
then a delete would cost flash IO for nothing. A replica still refuses every
key with a TTL, with TODO(#74): the primary's DEL for a key on flash would make
the entry guard fetch and block the primary's client, which `blockClient()`
does not allow. A primary demoted by failover keeps its keys with a TTL on
flash, so that DEL crashes it, also TODO(#74). Hashes with field expirations
stay refused, see below.

Keys with a TTL on flash also reach RDB save, full sync and AOF rewrite, which
assert every value is in memory. A dataset of only keys with a TTL now hits
that: TODO(#64).

### 9. Reading an in-transit entry's header

Rule A.4.2 says the main thread does not touch an entry handed to a storage
engine. `AGENTS.md` now records the exception this design needs: expiry reads
the entry's header (`storage_state`, the expire time and the key name) while
the entry is in transit. The storage engine only reads the entry, to serialize
the value, and never writes these fields.

## Hashes with field expirations

Kept out of this change. `isSpillCandidate()` still refuses a hash with field
expirations, with TODO(hash field TTL spill issue not filed yet). Field expiry
data lives inside the hash value, so it would be freed on spill.

## Replicas (#58)

Expiring a flash key on a primary goes through
`deleteExpiredKeyAndPropagateWithDictIndex()`, so replicas and the AOF receive
one ordinary DEL or UNLINK. A test checks the replication stream.

A replica does not spill keys with a TTL (section 8), so a replicated DEL for
an expiring key finds it in memory there, unless the replica was a primary
that spilled the key before a failover demoted it. That case is TODO(#74). It also
means a replica keeps keys with a TTL in memory while its primary spills them, so with mostly TTL
keys the replica can need much more memory than the primary, until TODO(#74)
lets replicas spill them.

## Behaviour changes

- RANDOMKEY on a primary returns nil after 100 picks of expired keys that
  can't be deleted yet (on flash with a delete in flight, or in transit),
  although keys still exist. Upstream deletes expired keys as it meets them, so
  it returns nil only once the db is empty. See "RANDOMKEY" below.
- A command on an expired key on flash waits for the delete before it replies.
  A read-only command on a replica or during a pause does not wait, and sees no
  key.
- `expired` events, `expired_keys` and the propagated DEL for a key on flash
  come when the delete completes, not when the key is first found expired.

## RANDOMKEY

An expired key on flash can't leave the db until its delete completes, and
completions are handled only between commands. So `dbRandomKey()` sends the
delete and picks again, and skips keys already pending deletion or in transit.
Each such pick counts against its 100 tries, and after them it returns nil.
Decision: keep the 100-try limit for now and revisit later, TODO(RANDOMKEY on
flash issue not filed yet).

## Metrics

In `INFO ext_storage`:

- `ext_storage_num_items_deleting_from_storage`: deletes in flight.
- `ext_storage_total_num_delete_errors`: deletes that completed with an error.
  The key is still removed, so its record may stay on flash.
- `ext_storage_total_num_deletes_refused`: deletes the storage engine refused
  for a reason other than a full queue.
- `ext_storage_num_deletes_deferred`: finished deletes whose keys expiry may
  not remove yet.
- `ext_storage_total_num_keys_expired_on_storage`: expired keys on flash
  removed without a fetch.
- `ext_storage_total_num_expiry_skipped_in_transit`: expiry attempts skipped
  because the key was being spilled or fetched.
- `ext_storage_total_num_expiry_skipped_queue_full`: expiry attempts skipped
  because the storage engine's queue was full.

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
14. During CLIENT PAUSE WRITE a read of a key pending deletion sees no key at
    once, MEMORY USAGE waits, a postponed SET waits, and after the pause the
    UNLINKs come before the SET.
15. A read blocked on a key pending deletion sees no key once its delete
    finishes during CLIENT PAUSE WRITE.
16. SWAPDB, FLUSHALL (sync and async) and FLUSHDB remove a key whose finished
    delete is held, in import mode.
17. Active expiry leaves a key in transit and deletes it once it is on flash.
18. RANDOMKEY finds a live key among many expired keys on flash.
19. In import mode a read of an expired key on flash still fetches it.
20. A replica read of an expired key on flash sees no key and fetches
    nothing.
21. A writable replica's write to an expired key on flash replaces it.
22. A primary demoted with a delete in flight removes the key without
    propagating it.
23. A diskless load with swapdb waits for a delete in flight first.

Tcl in `tests/unit/moduleapi/storage_engine.tcl`, on the mock and the
`hellostorage` module: a command on a key pending deletion waits then sees no
key, SWAPDB waits for a delete in flight, and with the `hooks` module loaded an
expired key in memory gets one key event and an expired key on flash gets
none. With `hellostorage` loaded with `faildeletes`, a GET on an expired key on
flash replies within a deadline, the key is removed and the failed delete is
counted, and active expiry does the same.

gtest in `src/unit/test_ext_storage.cpp`: a primary spills keys with a TTL but
not expired ones and a replica does not, the expiry hook result and counters
for every storage state and a refused delete, the guard puts an expired key on
flash in `PENDING_DELETION` and the completion removes it, a full queue makes
the guard fetch instead, and a deferred fetch whose key's delete starts is
dropped.

## Not covered

- DEL and UNLINK of a flash key without a fetch: TODO(#48).
- TYPE, TTL, EXISTS and OBJECT without a fetch: #53.
- Making KEYS, SCAN, RANDOMKEY and DBSIZE fetch-free: #52.
- Flush deleting flash records, and fetches in flight during an async flush:
  TODO(#51).
- RDB save and full sync of keys off memory, including `PENDING_DELETION`:
  TODO(#64).
- A cap on deletes in flight from the active cycle: TODO(#136).
- MOVE and COPY into another db where the destination is an expired key on
  flash: TODO, issue not filed yet.
- SWAPDB with keys on flash, whose records stay under the old db id: #50.
- A primary demoted by failover with keys with a TTL on flash, which the new
  primary's DEL crashes: TODO(#74).
- Writes in MULTI or a script to an undeclared key pending deletion, and an
  overwrite of a key on flash that way, which can crash: TODO(#45).
- Modules get no unlink key event for a key on flash, since its value is not
  in memory: TODO(#81) at `moduleNotifyKeyUnlink`.
- AOF rewrite without the RDB preamble and atomic slot migration assert that
  every value is in memory: TODO(#64) in `rewriteObjectRio()`.
