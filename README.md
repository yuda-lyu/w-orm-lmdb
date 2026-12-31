# w-orm-lmdb
An operator for lmdb in nodejs.

![language](https://img.shields.io/badge/language-JavaScript-orange.svg) 
[![npm version](http://img.shields.io/npm/v/w-orm-lmdb.svg?style=flat)](https://npmjs.org/package/w-orm-lmdb) 
[![license](https://img.shields.io/npm/l/w-orm-lmdb.svg?style=flat)](https://npmjs.org/package/w-orm-lmdb) 
[![npm download](https://img.shields.io/npm/dt/w-orm-lmdb.svg)](https://npmjs.org/package/w-orm-lmdb) 
[![npm download](https://img.shields.io/npm/dm/w-orm-lmdb.svg)](https://npmjs.org/package/w-orm-lmdb) 
[![jsdelivr download](https://img.shields.io/jsdelivr/npm/hm/w-orm-lmdb.svg)](https://www.jsdelivr.com/package/npm/w-orm-lmdb)

## 定位
以LMDB為後端之w-orm系列資料庫操作套件

## 何時用 / 不適用
- 適用:本機內嵌、免架設資料庫伺服器,由單一程序寫入、其他程序需讀到最新數據
- 適用:服務運行中須產生一致性備份(專屬函數 `backup`)
- 不適用:多個程序同時寫入同一資料表(僅保證單一程序內之寫入原子性),請改用 w-orm-mongodb、w-orm-postgresql 或 w-orm-reladb
- 適用:以主鍵取列(`selectByPk`,或條件以字串限定 `id` 之 `select`、`delAll`),只讀取該些列,耗時不隨整表列數增加
- 不適用:大量數據之頻繁非主鍵條件查詢(條件未以字串限定 `id` 者,讀出全表於記憶體過濾,無索引,期間佔用主執行緒),請改用 w-orm-reladb、w-orm-postgresql 或 w-orm-mongodb

## API 一覽
<!-- wpt:api:start -->

| 名稱 | 參數 | 說明 |
| --- | --- | --- |
| WOrmLmdb | [opt], [opt.url], [opt.db], [opt.cl], [opt.useCache], [opt.autoGenPk], [opt.logDetail], [opt.funLog] | 操作資料庫(LMDB) |

<!-- wpt:api:end -->

## Keypoint

注意: 因lmdb-js綁定層限制, 跨程序同時寫入無法保證原子性, 寫入須由單一程序進行, 或自行以跨程序鎖序列化. 讀取則可見呼叫前已提交之資料, 含其他程序與同一程序其他實例之提交(select開啟useCache時, 不反映其他程序之提交).

注意: 主鍵id經LMDB鍵編碼後不可超過1978位元組(UTF-8, 首字元碼小於28者另計1位元組), 超過者insert與insertBulk整批reject而不寫入任何一筆, save該筆ok為0, selectByPk與del視為未命中. insert、insertBulk與save之數據元素須為物件, 否則整批reject(`invalid data[<k>]: must be an object`).

### Use a single process for writing

`w-orm-lmdb` guarantees write atomicity **within a single process only**. Do not have two or more processes writing to the same collection concurrently.

Within one process, `insert`, `insertBulk`, `save`, `del` and `delAll` are safe under any amount of concurrency, whether the calls come from one instance or from several instances opened on the same path:

- `insert` uses LMDB's conditional write (`ifNoExists`), so the "check the key is absent" and "write" steps happen inside one write transaction. Concurrent `insert` calls on the same id produce exactly one `nInserted: 1`; the rest report `nInserted: 0`. All rows of one call are committed in the same transaction: either all of its new rows are written or none is, and a reader never sees only some of them. If the process ends after that commit but before the call returns, calling again is safe for rows that carry their own `id` (they already exist and are skipped); rows whose `id` was generated (`autoGenPk`) would be inserted a second time under another `id`, so give the rows an `id` yourself when a call may have to be repeated.
- `insertBulk` checks and writes all rows of one call inside one write transaction. If any `id` already exists, or appears twice in the call, the call rejects and nothing is written.
- `save` wraps its read and write inside an LMDB write transaction, so concurrent `save` calls on the same id never lose an update. The rows of one call are committed one by one.
- `del` deletes a row only if it still exists at that moment. When several calls delete the same row at the same time, exactly one of them reports `nDeleted: 1` and the others report `{ n: 0, nDeleted: 0, ok: 1 }` (as long as nobody inserts that `id` again in between). The rows of one call are deleted one by one, so when the call rejects halfway (for example because of `close()`), the rows before that point are already deleted.
- `delAll` looks up the matching rows, then checks each of them again and deletes it inside one write transaction. A row that another call has changed so that it no longer matches is kept, `nDeleted` counts only the rows this call deleted, and if the call rejects, nothing was deleted. **Limitation**: rows that are added, or changed so that they match, after the call has started are not guaranteed to be deleted. Call `delAll` again after those writes have finished if they must go too.

Across processes these guarantees do not hold, and the limitation comes from the underlying `lmdb-js` binding rather than from this package or from LMDB itself. LMDB's own multi-process design is sound — one writer at a time, serialized through a lock file — and `lmdb-js` documents its conditional writes as resolving `true` only "if the put was successful" and `false` "if the put did not occur due to the ifVersion not matching at the time of the commit". In practice that contract was observed to break when two processes contend for the same key at the same instant.

Measured on Windows 11 with `lmdb-js` 3.5.6, under CPU load, using plain `lmdb-js` with no part of this package involved:

- 4 processes racing to create the same key, 30 attempts each, 40 rounds — a few percent of rounds ended with **two** processes both resolving `true`, where exactly one should have.
- 4 processes running an optimistic `ifVersion` increment loop, 20 attempts each, 40 rounds — reported successes exceeded the actual number of increments in 12 rounds, i.e. two increments collapsed into one.
- The same tests inside a **single process** never produced an anomaly, across every configuration tried.
- `ifNoExists`, `transaction` and `transactionSync` all showed it, and it was independent of the `compression` option, so switching API does not avoid it.

Notably, the failure needs an actual race. With the key already present before the processes start — 4 processes, 30 attempts each, 40 rounds, 4800 conditional writes in total — there was **not one** false success and **not one** overwrite. A record that already exists is never clobbered; only writes landing in the same instant can interfere.

What that means in practice when two processes write concurrently:

- `nInserted`, `nModified` and `nDeleted` can be over-reported, and what is said above about `del` and `delAll` is not guaranteed. Code that treats `nInserted === 1` as "this record is new" — to trigger a notification, an AI call, or any other expensive downstream action — may fire more than once for the same record.
- When two processes create the same id at the same instant, both may report success and only one of the two payloads is kept.
- `save` may lose an update, keeping only one side of two concurrent updates.
- Key uniqueness and record count stay correct, and records that already exist are never overwritten. The database is not left structurally inconsistent.

If your deployment needs more than one process, serialize writes yourself: keep a single writer process, or guard writes with a cross-process lock (a lock file, or a queue).

### Reads see every commit made before the call

Every read — `select`, `selectByPk`, and the reads inside `save`, `del` and `delAll` — sees all data committed before the call started by any writer other than this instance: other processes, and other instances opened on the same path in the same process. Reads are safe from any number of processes, and the write serialization above relies on this: a process that takes its turn after another process has committed sees that commit.

The one exception is `select` with `useCache: true`, which returns its cache. Every write to the collection made in the same process drops the cache, no matter which instance made it and how the path of the folder was written. Writes made by other processes do not, so turn it on only when no other process writes to the collection. `delAll` always reads the database and never uses the cache.

`lmdb-js` keeps one read snapshot per opened database instance and refreshes it on the next timers phase, or right after a commit made through that same instance. A read issued just after someone else commits, such as inside the callback that receives another process's "done" message, would otherwise still see the snapshot from before that commit. `w-orm-lmdb` therefore resets the read snapshot before every read outside a write transaction, which is the `resetReadTxn()` call that `lmdb-js` documents for multi-process use.

Measured on Windows 11 with `lmdb-js` 3.5.6, 100 runs per case: without the reset, 14 of 25 combinations of an operation and an earlier write by a second process returned results based on the old snapshot in 77–96% of runs. `select` and `selectByPk` missed the new data, `save` skipped a write because it compared against the old value, `del` reported a miss, and `delAll` deleted a row that the other process had just changed so that it no longer matched the filter. Two instances in one process failed the same way; `save` lost a later update in 64–97% of runs. With the reset, every combination was correct in every run. The reset costs about 0.4 µs per `selectByPk`.

### Rows that cannot be written are rejected before anything is written

A primary key (`id`) may take at most 1978 bytes once encoded as an LMDB key: its UTF-8 bytes, plus one byte when the first character code is below 28. `insert` and `insertBulk` check every row before writing anything. If any row has a longer key, a value that cannot be serialized (such as a `Symbol`, a `BigInt` beyond 64 bits, or a circular reference), a `Blob` at any depth, or is not an object (such as `null`, a number, an array, `Date`, `Map` or `Set`), the whole call rejects and nothing is written. The message names the row, for example `can not insert by data[1], Key size is larger than the maximum key size (1978)`, or `invalid data[1]: must be an object` for a row that is not an object.

`save` handles a row whose key is too long, or whose value cannot be serialized, as a failure of that row only: that row gets `ok: 0` with `err`, and the other rows are saved. A row that is not an object, or that holds a `Blob`, rejects the whole call of `save` too. `selectByPk`, `del` and the lookups inside `save` treat a key that is too long as not found, because such a key cannot exist.

An `id` that has 64 or more characters and contains one of the control characters U+0001 to U+0004 is refused: `insert` and `insertBulk` reject the whole call, `save` gives `ok: 0` for that row, with `invalid id: string of 64 or more characters contains U+0001 to U+0004 at [data[1].id]`. `lmdb-js` can encode such an `id` to the same key as a different, shorter one, and saving one would replace the row of the other. `selectByPk`, `select`, `del` and `delAll({ id })` still accept such an `id`, so rows of earlier versions can be read and removed.

The stored row must keep the `id` it is stored under. Where a `toJSON` decides what is stored (see "Binary values" and "Conditions that name the `id` read only those rows"), a result without that `id` is refused: `can not insert by data[1] whose toJSON does not keep the id`; in `save` only that row fails. `insert` and `insertBulk` run such a function once for each row. `save` runs it twice: once before anything is written, to look for a `Blob`, and once for the content that is compared with the stored row and then written.

### Consistent backup: `backup(fpTar, { compact })` (一致性備份)

Copying or compressing `data.mdb` while the table is being written can read pages in the middle of a write and give an inconsistent backup. `backup` uses the LMDB environment copy (`mdb_env_copy`, `lmdb-js` `backup(path, compact)`), which runs inside a read transaction: the result is a complete snapshot of one commit point, whether the writes come from this process or from another one, and writers are not blocked. It is an extension of `w-orm-lmdb`; the other `w-orm-*` backends have no counterpart (so it is an instance method, not part of the shared series functions; a separate exported function would also change the export shape of the UMD build).

```alias
let wo = WOrmLmdb({ url: './_db', db: 'worm', cl: 'users' })
let r = await wo.backup('./backup/users', { compact: true })
// => { ok: 1, fpData: '<absolute path>/backup/users/data.mdb', size: 61440, compact: true }
```

- **Target** `fpTar` is a folder. A missing folder (and its parents) is created. An existing folder must be empty, otherwise the call rejects (`can not backup by target folder which is not empty`) and nothing is written: it never overwrites or merges. A target that is a file, or the table's own folder or a folder inside it (including a folder inside it whose name begins with `..`, such as `..old`), is rejected too (compared on real paths, so reaching it through a junction (also one that points to a `\\?\Volume{...}` path, or to a folder that does not exist yet), a symbolic link, a `subst` drive, an 8.3 short name or a `\\?\` prefix does not get around the check; see the network-share limitation below). The table's own folder is the one that `url` pointed to when the instance was made, also when `url` is relative and the working folder of the process has changed since; a relative `fpTar` starts from the working folder at the time of the call. When it succeeds the target holds exactly one file, `data.mdb` (no `lock.mdb`).
- **Complete or absent**: the copy is written into a temporary sub-folder of the target and `data.mdb` is moved into place only after the copy has finished, after checking once more that the target still holds nothing but that temporary sub-folder (something created in it by someone else meanwhile makes the call reject and is left untouched), so a `data.mdb` that appears in the target is always complete, even if the process is killed during the backup (only a leftover `.backup-*` sub-folder can remain, and the next backup into the same folder is refused until you remove it). On an error the temporary sub-folder is removed, and the folders this call created are removed only while they are empty (content that someone else put into them in the meantime is never deleted); an existing empty target is left as it was.
- **Snapshot**: it contains every write that had been awaited before the call; a write still in flight when `backup` is called may or may not be included. While the copy runs the environment keeps a read transaction, so pages overwritten in the meantime cannot be reused and the database file may grow temporarily.
- **`compact`** (default `true`): compacts while copying (slower, smaller file). Only a boolean takes effect; any other value means the default.
- **Restore**: put `data.mdb` into the table folder (`<url>/<db>/<cl>/data.mdb`) and open it with `WOrmLmdb`, or open the backup folder directly with `lmdb`.
- **Errors**: a closed instance, an invalid `fpTar`, an unsafe target or a file system error rejects (`can not backup by closed client, ...`, `invalid fpTar: <reason>`, `can not backup by ...`, `can not backup, <original message>`; failing to move `data.mdb` into the target or to remove the temporary sub-folder rejects with the fixed text `can not backup, failed to move data.mdb into the target folder` / `can not backup, failed to remove the temp folder of the backup`, and a `data.mdb` that appeared in the target after the last emptiness check is not overwritten by the move, apart from the very short gap described under "Breaking changes" below), after emitting one `error` event with mode `'backup'` and `data` `null` (the path is not echoed; no `change` event: nothing is modified). `fpTar` must be a non-empty well-formed string (no lone surrogate, no NUL); `<reason>` is `not a string`, `string is empty`, `string contains NUL` or `string contains lone surrogate` (see "Strings must be well-formed").
- **`close()` waits for a running backup**: closing the environment while it is being copied crashes the process (segmentation fault, measured with `lmdb-js` 3.5.6 on Windows). `close()` therefore waits for backups in progress, and from the moment it is called the instance already rejects new operations as closed. Still `await` the backup before closing when you can.
- **Limitation: large database with non-stop writes**: when the database is fairly large and writes arrive without any pause while the backup runs (for example a loop that keeps committing as fast as it can), the backup can stall for a long time. Measured with a database of about 12MB and a continuous write load of over a hundred batches per second, a backup occasionally ran for more than 100 seconds; plain `lmdb-js` `db.backup` shows the same behaviour, so it comes from the LMDB layer and not from `WOrmLmdb`. While the backup is stalled the writes are not blocked, and `close()` keeps waiting for the backup (see above). Let the writes pause now and then during a backup, or back up when fewer writes are coming in.
- **Limitation: network-share paths**: a UNC path that points back to this machine, such as `\\localhost\C$\...`, is not resolved to the local folder. A target given that way is not recognised as being inside the table folder, and the backup is written there. Pass a local path.
- **Backing up from another process** (for example a backup service): construct a `WOrmLmdb` with the same `url`, `db` and `cl` in that process and call `backup`; reading from any number of processes is safe. Constructing an instance for a table that does not exist creates an empty one, so only back up existing tables.

### Breaking changes (破壞性變更: `toJSON` of a row in `save`, and `backup` after a change of the working folder)

Applies to the release after 1.0.131.

- **`save` compares and writes the same result of `toJSON`**
    - Before: for a row that has both its own `toJSON` function and its own field named `constructor`, `save` ran the function up to five times. When it returned something else each time, the content that was compared with the stored row was not the content that was written.
    - Now: the function runs twice, once to look for a `Blob` and once for the content that is compared and written.
    - Not affected: rows without a `toJSON` function of their own. A function that returns the same content each time gives the same result as before.
- **`backup` checks its target against the folder the instance was made for**
    - Before: with a relative `url`, a change of the working folder after the instance was made moved that check to another folder. A target inside the table folder was then accepted, and a folder elsewhere could be refused.
    - Now: the folder is fixed when the instance is made.

### Breaking changes (破壞性變更: built-in values that carry fields, and bytes that cannot be read)

Applies to the release after 1.0.130, in every `w-orm-*` package. There is no transition period and no option for the old behavior.

- **A built-in value is not a row, also when fields were added to it**
    - Before: the added fields of a `Blob`, `File`, `URL`, `Headers`, `AbortSignal` and so on were stored as one row. So were those of an object whose prototype comes from a built-in class, such as `Object.create(Map.prototype)` or an instance of an error class that is written as a function.
    - Now: in an array such an element rejects `insert`, `insertBulk` and `save` with `invalid data[<k>]: must be an object`. On its own it counts as no data. `del` does not delete a row for it. The `arguments` object in an array is refused too.
    - Not affected: classes of your own, also those that extend `EventTarget`.
    - What to do: give the fields as a plain object, for example `insert({ ...v })`.
- **Bytes whose `ArrayBuffer` was resized below them reject the whole call**
    - Before: an empty value was stored.
    - Now: the call rejects with `invalid data: must be a readable value`.
    - What to do: copy the bytes before you shrink the buffer.
- **`save` also looks for a `Blob` in what a `toJSON` function of the row returns**
    - Before: whether it was refused depended on the stored row.
    - Now: the whole call rejects with `can not save by data[<k>] which contains a Blob`. This concerns rows that have `toJSON` as a field of their own, not methods of a class.
    - What to do: return the bytes, `Buffer.from(await blob.arrayBuffer())`, read before the call.
- **A built-in value is not accepted as `opt`**
    - Before: the fields of a `Blob`, `File` or `DOMException` were read as options.
    - Now: the constructor throws `invalid opt: must be an object`.
    - What to do: give a plain object.

### Breaking changes (破壞性變更: elements that are not objects, accessors on the prototype and event listeners)

Applies to the release after 1.0.129. There is no transition period and no option for the old behavior.

- **An element that is not an object has one message, also with `autoGenPk: false`**
    - Before: `insert`, `insertBulk` and `save` rejected with `can not <fn> by data[<k>] which is not an object`, with a message about a missing `id`, or with an error of the engine, depending on the kind of the element.
    - Now: they reject with `invalid data[<k>]: must be an object`. One `error` event is emitted and nothing is written. `[null]` alone still counts as no data.
    - Affected: code that recognizes this case by the text of the message.
    - What to do: compare with the new text, or remove such elements first, for example `rows.filter((v) => v)`.
- **An object with a custom `Symbol.toStringTag` is a row**
    - Before: given on its own, it counted as no data and nothing was written. An object that called itself `Array` was taken apart into its values.
    - Now: its own enumerable fields are stored as one row, and `del` deletes the row with its `id`.
    - What to do: do not pass objects that must not be stored.
- **An accessor on the prototype of a row is not called**
    - Before: an `id` getter on the prototype was read, and its error rejected the whole call. The string that an enumerable accessor returned was checked, although it was not stored.
    - Now: such a row counts as having given no `id`: `insert`, `insertBulk` and `save` generate one (with `autoGenPk: false` the call rejects), and `del` gives `ok: 0`. In the `data` of the events the accessor reads as `undefined`.
    - Affected: instances of a class whose `id` is a getter.
    - What to do: turn the instance into a plain object first, for example `{ id: row.id, ...row }`.
- **Every listener receives the event, also when another one throws**
    - Before: after a listener had thrown, the other listeners of the same event were not called.
    - Now: all of them are called.
    - Affected: code that throws in one listener to keep the next ones from running.
    - What to do: decide inside each listener.
- **A `Date`, `Map`, `Set`, `ArrayBuffer` or `SharedArrayBuffer` made in another context is stored like one made here**
    - Before: a value made in a `vm` context, which includes code that runs under Jest, was stored as an empty object, and a `Date` as a string.
    - Now: its content is stored, and it reads back as the same type as a value made here.
    - Affected: rows stored earlier with such values. They keep what was stored.
    - What to do: save those rows again if you need the content.
- **With `useCache: true`, a write by any instance in the process drops the cache**
    - Before: only writes made through the same instance did.
    - Now: `select` returns what another instance in the process has written.
    - What to do: nothing.

### Breaking changes (破壞性變更: `select` reads a large table in steps)

Applies to the release after 1.0.128. There is no transition period and no option for the old behavior. The rows of a result, their order, the error messages, and the kind and number of events are the same as before.

- **Other code can run while `select` reads a large table**
    - Before: `select` read the whole table before it returned its Promise. Nothing else in the process ran meanwhile, and calls finished in the order in which they were made.
    - Now: a table of 200 rows or more, or one that takes 4 milliseconds or longer to read, is read in steps, see "Reading the whole table in steps". A shorter call made later, for example `selectByPk`, can finish first. When more than four such reads are requested at once, a call that has to wait can include writes made after it.
    - Affected: code that starts several calls without `await` and relies on the order in which they finish.
    - What to do: `await` a call before starting one that depends on it.
- **`close()` waits for a `select` that is still reading**
    - Before: there was nothing to wait for, because the rows had already been read.
    - Now: `close()` finishes after the rows have been read, and the `select` returns them.
    - What to do: nothing.
- **A typed array or `DataView` in the rows given to a `change` listener holds only its own bytes**
    - Before: one that pointed to a part of a buffer kept the whole buffer, its `byteOffset`, and any property that had been set on it.
    - Now: the copy holds only that part, its `byteOffset` is 0, and such properties are left out. What is stored has not changed.
    - Affected: listeners that read `.buffer` or `.byteOffset` of such a value.
    - What to do: read the value through the typed array itself.
- **A `Buffer` whose memory has been transferred away rejects the whole call**
    - Before: it was stored as an empty value without a word. A typed array, a `DataView` and an `ArrayBuffer` in that state were already refused.
    - Now: `insert`, `insertBulk`, `save` and `del` reject with `invalid data: must be a readable value`, one `error` event is emitted, and nothing is written.
    - Affected: code that passes a `Buffer` after its memory was handed over, for example with `postMessage(value, [value.buffer])` or `structuredClone(value, { transfer: [value.buffer] })`.
    - What to do: store the row before you transfer the memory, or transfer a copy.

### Breaking changes (破壞性變更: invalid `opt`, `url`, `db` and `cl`)

Applies to the release after 1.0.127. There is no transition period and no option for the old behavior.

- **An invalid `opt.url`, `opt.db` or `opt.cl` makes the constructor throw**
    - Before: a value that is not a string, or an empty string, was ignored and the default (`./_db`, `worm`, `test`) was used. The rows went to a place nobody had asked for, without any message.
    - Now: the constructor throws `invalid opt.<name>: must be a non-empty string` before any folder is created. `undefined` and `null` still mean "not given" and use the default.
    - Affected: code that passes a number, a `URL` object or an array, or an empty string, for example from an environment variable that is set but empty.
    - What to do: pass a string, or leave the option out to use the default. Rows written before with an invalid value are in the default folder.
- **An `opt` that is not an object makes the constructor throw**
    - Before: it was ignored and every default was used.
    - Now: the constructor throws `invalid opt: must be an object`. `undefined` and `null` still use every default.
    - Affected: calls such as `WOrmLmdb('./_db')`, and an array, a function, a `Map` or a `Date`. Class instances and objects without a prototype are accepted as before.
    - What to do: pass `{ url, db, cl }`.
- **A segment of `opt.url`, `opt.db` or `opt.cl` that ends with a dot makes the constructor throw**
    - Before: such a name (`k.`, `a./b`) was accepted. On Windows it led to the same place as the name without the dot, or LMDB could not open the folder.
    - Now: the constructor throws `invalid opt.<name>: must not end with a dot` on every platform. The segments `.` and `..` are accepted as before.
    - What to do: use a name that does not end with a dot. On Windows, rows written under `k.` are in `k`; if `<url>/<db>/k` is a file and not a folder, move it to `<url>/<db>/<new name>/data.mdb`. On other platforms, rename the folder first.
- **`save` rejects when the value of `option.autoInsert` or `option.merge` cannot be read**
    - Before: such a value, for example a revoked `Proxy`, was treated as not given.
    - Now: the call rejects with `invalid option.<name>: must be a readable value`, one `error` event is emitted, and nothing is written. Other values that are not booleans are still ignored.
    - What to do: nothing, unless your code passes such a value.

### Breaking changes (破壞性變更: rows that do not keep their `id`)

Applies to the release after 1.0.126. There is no transition period and no option for the old behavior.

- **An `id` of 64 or more characters that contains one of U+0001 to U+0004 can no longer be written**
    - Before: it was stored. It could share one key with a shorter `id`, and saving one replaced the row of the other.
    - Now: `insert` and `insertBulk` reject, and `save` gives `ok: 0` for that row.
    - What to do: use another `id`. For an existing row, read it, remove it with `del` or `delAll({ id })`, and insert it under the new `id`.
- **A row object whose `toJSON` does not return its `id` can no longer be written**
    - Before: what `toJSON` returned was stored under the key of the original `id`, so `select({ id })` could not find the row.
    - Now: `insert` and `insertBulk` reject, and `save` gives `ok: 0` for that row.
    - Affected: `insert` and `insertBulk` of an instance of a class that has a `toJSON`, and all three functions for an object that has both its own `toJSON` function and its own field named `constructor`.
    - What to do: include the `id` in what `toJSON` returns, or pass a plain object.
- **`selectByPk` and `del` no longer return or delete the row of another `id` that has the same encoded key**
    - What to do: nothing.

### Breaking changes (破壞性變更: conditions that name the `id`)

Applies to 1.0.126. There is no transition period and no option for the old behavior. The current rules are under "Conditions that name the `id` read only those rows" below.

- **A row whose key differs from its `id` field is no longer found by that `id`**
    - Before: `select({ id })` and `delAll({ id })` read the whole table and compared the `id` field.
    - Now: they look the row up by key, as `selectByPk`, `save` and `del` always did, so such a row is not found.
    - Affected: rows that another program wrote straight into LMDB under another key, and rows that version 1.0.126 or older stored from an object whose `toJSON` returns another `id`. Rows stored from objects without a `toJSON` are not affected.
    - What to do: use a condition on another field, or write the row again under its own `id`.
- **A row that cannot be decoded no longer fails a call that names other rows**
    - Before: one such row anywhere in the table made `select({ id: 'a' })` and `delAll({ id: 'a' })` reject.
    - Now: they reject only when a row they name cannot be decoded. `delAll({ id: 'a' })` deletes the row.
    - What to do: nothing, unless you relied on such a call to notice a damaged table. `select()` still rejects.
- **`delAll({ id })` deletes a row whose `id` has 64 or more characters and contains one of U+0001 to U+0004**
    - Before: it reported `n: 0` and the row stayed, although `select` returned it.
    - Now: the row is deleted. A `delAll` that does not name the `id` still leaves such a row, because `lmdb-js` gives back a wrong key when it lists the table.
    - What to do: nothing.

### Breaking changes (破壞性變更: `save` replaces a given field as a whole, `SharedArrayBuffer` and `Blob`)

Applies to the release after 1.0.124. There is no transition period and no option for the old behavior. The current rules are under "`save` replaces the given fields" and "Binary values" below.

- **`save` replaces every field that the row gives as a whole and no longer merges into objects and arrays** (the same in every `w-orm-*` package)
    - Before: a stored object was merged by key and a stored array by index. With `conf: { theme: 'dark', size: 12 }` stored, `save({ id, conf: { size: 14 } })` kept `theme`. With `tags: ['a', 'b', 'c']` stored, `save({ id, tags: ['a'] })` and `save({ id, tags: [] })` changed nothing and reported `nModified: 0`.
    - Now: `conf` is `{ size: 14 }` and `tags` is `['a']` or `[]`, with `nModified: 1` and without an error. A key inside the given object, or an element of the given array, whose value is `undefined` does not keep the stored one either: the key is not stored and the element is `null`. Fields that the row does not give are kept as before, and `merge: false` is unchanged.
    - Affected: code that gives only some keys of an object field, such as `save({ id, conf: { size: 14 } })`.
    - What to do: read the row and write the whole field back: `let u = (await w.select({ id }))[0]; await w.save({ id, conf: { ...u.conf, size: 14 } })`.
- **A `SharedArrayBuffer` is stored as its bytes and reads back as a `Buffer`**
    - Before: it was stored as `{}`, without its content.
    - Now: the same as an `ArrayBuffer`.
    - What to do: save such rows again from their source.
- **A `Blob` (also a `File`) rejects the whole call**
    - Before: it was stored as `{}`, without its content and without an error.
    - Now: `insert`, `insertBulk` and `save` reject with `can not <insert|insertBulk|save> by data[<k>] which contains a Blob` when a row holds one at any depth. Nothing is written, and one `error` event is emitted before the rejection.
    - What to do: store its bytes, `Buffer.from(await blob.arrayBuffer())`.
- **`save` compares the given row with the stored one by what it reads back as**
    - Before: a row that differed only inside a `Map`, by the order of an array or by the two sides of an entry, counted as unchanged and was not written. A row with a `Set`, a `RegExp`, an `Error`, a class instance or a function was written again each time and reported `nModified: 1`. A row whose stored or given value has an own key named `__wrapped__` failed with `ok: 0`.
    - Now: the first is written with `nModified: 1`, the second reports `nModified: 0`, and the third is saved.
    - What to do: nothing, unless you count `nModified`. A row with a `Map` that was not updated before: save it again.
- **An own key named `__proto__` whose value is an object or an array is stored when `save` updates a row**
    - Before: it was left out, although a new row stored it.
    - Now: the same as for a new row (it reads back as `__proto_`).
    - What to do: nothing, unless you use such a key.

### Breaking changes (破壞性變更: rows and fields that are not given)

Applies to the release after 1.0.123, and is the same in every `w-orm-*` package. There is no transition period and no option for the old behavior. The current rules are under "Rows and fields that are not given" below.

- **A field whose value is `undefined` is not given**
    - Before: `insert`, `insertBulk` and `save` stored the key, and it read back as a key whose value is `undefined` (an `undefined` array element read back as `undefined`). For a stored row without that field, `save` wrote the key and returned `nModified: 1`.
    - Now: the key is not stored, also inside nested objects, and an `undefined` array element is stored as `null`. `save` keeps the stored value and does not count the field as a change; with `merge: false` the field is removed.
    - What to do: `row.field` is still `undefined`. Change code that looks for the key itself (`'field' in row`, `Object.keys(row)`) or for an `undefined` array element. Rows that already hold such a key keep it until `save` next changes the row.
- **The same object several times in one call without an `id`, such as `insert([row, row])`, is that many rows**
    - Before: `insert` wrote one row, `insertBulk` rejected (`can not insertBulk by existed id[...]`), and `save` stored one row.
    - Now: every occurrence gets its own `id` and is written.
    - What to do: remove the duplicates first if you want one row.
- **A row that is also a field value of another row does not change that field**
    - Before: the field value got an `id` as well.
    - Now: the field value is stored as it was given.
    - What to do: nothing, unless you read that `id`.
- **`[{}]` is one row without a primary key**
    - Before: it counted as no data: `{ n: 0, nInserted: 0, ok: 1 }` or `[]`.
    - Now: `insert`, `insertBulk` and `save` write it with a generated `id` (with `autoGenPk: false` the call rejects), and `del` gives `ok: 0` for it. A `{}` that is not in an array is still no data.
    - What to do: filter out empty rows first if you do not want them written.
- **`save` checks `option` even when there is no data**
    - Before: `save([], option)` resolved `[]` although `option`, `option.autoInsert` or `option.merge` throws when it is read.
    - Now: the call rejects with the same message and `error` event as with data.
    - What to do: nothing, unless you pass such an `option`.

### Breaking changes (破壞性變更: binary values, and `save` with a different kind of value)

Applies to the release after 1.0.123. There is no transition period and no option for the old behavior. The current rules are under "Binary values" and "`save` replaces the given fields" below.

- **A typed array or a `DataView` is stored as its bytes and reads back as a `Buffer`**
    - Before: a typed array with elements larger than one byte, and a `DataView`, did not read back with the content that was given. A `BigInt64Array` or `BigUint64Array` was refused.
    - Now: the `Buffer` that reads back holds the same bytes, in the same order. `Buffer` and `Uint8Array` are stored as before.
    - What to do: save such rows again from their source, and build the typed array from the bytes when you read it (see "Binary values").
- **`save` with a value of another kind than the stored one replaces it**
    - Before: the two were mixed, or the stored value was kept. For example a stored array stayed as it was when the new value is an object, and a stored `Date`, `Buffer` or `Map` stayed as it was when the new value is an object. A `Buffer` or a typed array given for a stored `Buffer` was stored as an array of numbers that could still hold elements of the stored one.
    - Now: the new value replaces the stored one. After 1.0.124 this holds for two objects and for two arrays as well (see above).
    - What to do: nothing, unless you relied on the old result.
- **`save` reports `nModified: 0` when a binary value has the same bytes as the stored one**
    - Before: a row with an `ArrayBuffer`, or with a `Uint8Array` or `Buffer` inside an array, was written again each time and reported `nModified: 1`. The same applies to an object with a `toJSON` method, such as a `URL`.
    - Now: nothing is written when the stored content is the same.
    - What to do: nothing, unless you count `nModified`.

### Breaking changes (破壞性變更: `AggregateError` messages and backup folder names)

Applies to the release after 1.0.123, with `wsemi` 1.9.128. There is no transition period.

- **An `AggregateError` with no message of its own gives the messages of its `errors`**
    - Before: the message was `unknown error` in the `error` event, in the per-item `err`, and after the fixed prefix of a rejection.
    - Now: it is the messages of all entries of `errors`, joined with `; `. It is still `unknown error` when no entry has a message.
    - What to do: nothing, unless you compare the text.
- **On Windows, `backup` refuses a target with a folder name that is a reserved device name (such as `CON` or `NUL`) or that ends with a space**
    - Before: the backup was written, to a folder that most programs cannot open or delete.
    - Now: the call rejects with `can not backup, failed to move data.mdb into the target folder`, and the folders that the call created are removed. Any part of the path counts. A name with an extension, such as `con.a`, is still accepted.
    - What to do: choose another folder name.

### Breaking changes (破壞性變更: deleting rows, inherited fields and `autoInsert`)

There is no transition period.

- **`delAll` checks every row again when it deletes, and deletes all or nothing**
    - Before: rows were read first and then deleted one by one. A row that another call had meanwhile changed so that it no longer matched was deleted anyway. A `close()` or an error in between left some rows deleted while the call rejected.
    - Now: the matching rows are checked again and deleted in one write transaction. A row that no longer matches is kept. If the call rejects, nothing was deleted. Rows added or changed to match after the call started may be kept.
    - What to do: nothing in most cases. Call `delAll` again if rows written during the call must go too.
- **`nDeleted` of `del` and `delAll` counts only rows that this call deleted**
    - Before: several calls deleting the same row at the same time all reported it.
    - Now: exactly one call reports `nDeleted: 1`; the others get `{ n: 0, nDeleted: 0, ok: 1 }`.
    - What to do: treat `nDeleted: 0` with `ok: 1` as "already gone". Within one process, `nDeleted === 1` now means "this call deleted it".
- **`save` no longer stores inherited fields**
    - Before: when the row already existed, enumerable fields on the prototype of the given row were merged into the stored row.
    - Now: only own enumerable fields are stored, the same as `insert`. A `toJSON` on the prototype of the given row is not used by `save` either, whether the row is inserted or updated (`insert` and `insertBulk` still store what such a `toJSON` returns).
    - What to do: copy the inherited fields you want to keep onto the row, for example `{ ...proto, ...row }`.
- **`save(data, { merge: false })` with a class instance equal to the stored row reports `nModified: 0`**
    - Before: it was written again and reported `nModified: 1`.
    - Now: nothing is written.
    - What to do: nothing, unless you count writes.
- **`option.autoInsert` of `save` is turned off only by `false`**
    - Before: `null`, `0`, `''` and `NaN` also turned it off; a new row was not written and the call reported `n: 0`, `ok: 1`.
    - Now: every value other than `false` means the default `true`, so the row is inserted.
    - What to do: pass `autoInsert: false` when new rows must not be inserted.
- **`backup` refuses a target that is a dangling link into the table folder with a fixed message**
    - Before: `can not backup, ENOENT: ...` with the full path.
    - Now: `can not backup by target inside the source table folder`.
    - What to do: pass a folder outside the table folder.

### Breaking changes (破壞性變更: backup target)

There is no transition period.

- Changed: `backup(fpTar)` now rejects a target inside the table's own folder when the first folder name below the table folder begins with `..` (for example `<url>/<db>/<cl>/..old`, `<url>/<db>/<cl>/...` or `<url>/<db>/<cl>/..old/day1`), with `can not backup by target inside the source table folder` and one `error` event, like any other target inside the table folder. Such a target used to be taken for a folder outside the table folder, so the backup was written into the table folder. Pass a folder outside the table folder.
- Changed: a target that reaches the table folder, or a folder inside it, through an 8.3 short name, a `subst` drive, a junction that points to a `\\?\Volume{...}` path or a `\\?\` prefix is now rejected in the same way. Before, the backup was written into the table folder (with a `\\?\` prefix the call failed with an LMDB error instead).
- Changed: when a backup to a UNC target (`\\server\share\...`) or to a `\\?\` prefixed target fails, the folders that the call created are removed, as for any other target. Before, they were left behind for a UNC target, and with a `\\?\` prefix an empty folder that existed before the call could be removed.
- Changed: when the real path of the target or of the table folder cannot be resolved (so the two paths are compared as written), a target that is the table folder itself but is written with a `\\?\` (or `\\?\UNC\`) prefix is now rejected as inside the table folder with `can not backup by target inside the source table folder`; before, it was taken for another folder and the call was refused only by the later check that the target folder is empty. Only the same folder written with and without the prefix is affected.
- Unchanged: every other target is judged as before.

### Breaking changes (破壞性變更: error message text)

There is no transition period. The names, parameters and return shapes of the API and the arguments of the `error` event are unchanged.

- Changed: reading the message of a thrown value no longer fails. A value thrown with no prototype (`Object.create(null)`), with a `message` that is not a string or whose getter throws, or a revoked `Proxy`, used to make `select`, `selectByPk` and `delAll` emit no `error` event at all (only `error handler threw` was logged), and made `save`, `del`, `insert` and `insertBulk` reject with a `TypeError` in place of the original error. Now the `error` event is emitted exactly once and the original error is kept. The exception is a value that can not be checked for credentials at all (a revoked `Proxy`): at the three whole-batch read sites (`select`, `selectByPk`, `delAll`) it is replaced, as for any such value, by an `Error` whose message is `***`, and that `Error` is what the call rejects with and what the `error` event reports.
- Changed: when the thrown value is an object that is not an `Error`, the message of the `error` event, the per-item `err` of `save` and `del`, and the text after `can not <insert|insertBulk|save> by data[k], ` is now the object's JSON or ISO text instead of the `String()` result: a plain object `{ a: 1 }` gives `{"a":1}` (was `[object Object]`), an array `[1, 2]` gives `[1,2]` (was `1,2`), a `Date` gives its ISO string (was the local-time string), and an empty array gives `[]` (was an empty string). When no message can be determined at all, the message is the fixed text `unknown error`, so the per-item `err` is never an empty string. This now covers every thrown value that carries no message: an empty string, `null`, `undefined`, `new Error('')`, an `AggregateError` with no message of its own or in its `errors`, an object whose `message` is the empty string, and a revoked `Proxy` (when none of them has a usable `cause`, see the next sentence). Before, `new Error('')`, `null` and `undefined` gave `Error`, `null` and `undefined`, an `AggregateError` without a message gave `AggregateError`, and `{ message: '' }` gave `[object Object]`. An `Error`, or any other object, whose own message is the empty string (or that has no `message`) and that has a `cause` reports the message of the `cause` (it was `Error` for an `Error`, `[object Object]` for a plain object); when the `cause` has no message either, it is `unknown error`. Other messages of `Error` objects (also with a `cause`), non-empty strings and numbers are unchanged. The fixed text `unknown error` is this package's own wording and is never run through the credential masking, so the message of a failed item can not be turned into a different text by a secret that happens to read `error` or `unknown`.
- Changed: `backup` rejects with `can not backup, failed to move data.mdb into the target folder` when `data.mdb` cannot be moved into the target, and with `can not backup, failed to remove the temp folder of the backup` when the temporary sub-folder cannot be removed, instead of the operating system's message. A `data.mdb` that someone else created in the target after the last emptiness check and before the move used to be overwritten silently (Windows) and the backup succeeded; now the call rejects and the file is left untouched (the move is checked for an existing target first and then done as a rename, so a file created in the very short gap between those two steps can still be replaced by the operating system). A temporary sub-folder that someone replaced by a regular file used to be deleted silently; now the call rejects (the cleanup after the failure still removes whatever sits at the temporary path of this call, and keeps the `data.mdb` already moved into the target).

### Strings must be well-formed (字串良構)

A JavaScript string may hold a lone surrogate (half of a surrogate pair, e.g. `'a\uD800'`; `isWellFormed()` is `false`). LMDB cannot store it as it was written: the value encoder rewrites every lone surrogate in a value or in a field name into **three** U+FFFD characters, so what is read back differs from what was written, two field names that differ only in such a character collapse into one and the later value silently overwrites the earlier one (`{ 'k\uD800': 1, 'k���': 2 }` keeps only one field), and the `id` field read back no longer addresses the row (`selectByPk(row.id)` is `null`). `w-orm-lmdb` therefore refuses them up front, before anything is read or written, with the shared checks `chkOrmStr` and `chkOrmData` of `wsemi` (the same series-wide rule for every `w-orm-*` backend):

- **Primary key** (`id`): no lone surrogate and no NUL character (U+0000), the same standard as `find`. This applies whatever `autoGenPk` is.
- **Written data** (`insert`, `insertBulk`, `save`): no lone surrogate in any string value or field name, including nested objects, array elements, `Map`/`Set` entries, and the text of `Error`/`RegExp` values. A NUL character inside a value or a field name is not refused by this rule.
- **`opt.url`, `opt.db`, `opt.cl`**: a lone surrogate makes the constructor throw `invalid opt.<name>: string contains lone surrogate` (the path would be rewritten by the file system, so two different names would share one data folder). The other checks of these three are under "Options that decide where the rows are stored".
- U+FFFD itself and valid surrogate pairs (emoji, CJK Extension B and above) are well-formed and accepted as before.

How a refusal is reported (the same shape as the existing "invalid primary key" cases; the message uses a fixed vocabulary and never echoes the value):

| Call | Result |
|---|---|
| `insert`, `insertBulk` | the whole call rejects and nothing is written; an `error` event is emitted once before the rejection |
| `save`, `del` | that row gets `ok: 0` with `err`; the other rows of the batch are processed as usual |
| `selectByPk` | `null` (no rejection, no event) |
| `select`, `delAll` | unchanged: `invalid find: <reason> at [<path>]` |

Messages: `invalid id: <reason> at [data[<k>].id]` and `invalid data: <reason> at [data[<k>].<path>]` (`<k>` is the index in the batch, `data[0]` for a single object; a refused field name is shown as `<invalid key>`), where `<reason>` is `string contains lone surrogate`, `string contains NUL` (primary key only), `not a string` or `string is empty` (`del` with a missing, non-string or empty `id`; this replaces the former `can not delete by invalid id[...]`, which echoed the value). The first refused row (lowest index) is reported, and within a row the primary key is checked before the data.

Existing data is not migrated. Rows written before this rule with a lone surrogate in the primary key still exist: the key itself was stored as written, but the `id` field reads back as three U+FFFD (well-formed, so `isWellFormed()` cannot find them). They are recognised by an `id` that no longer addresses its own row:

```alias
let orphans = []
for (let r of await wo.select()) {
    if (typeof r.id === 'string' && (await wo.selectByPk(r.id)) === null) {
        orphans.push(r)
    }
}
```

The same snippet also finds rows written earlier whose id contains a NUL character: the id reads back intact, but it can no longer be used to address the row now that a NUL in a primary key is refused. Remove a lone-surrogate row with `await wo.delAll({ id: row.id })` (it matches by value and deletes by the real key; a row whose id really is those U+FFFD characters would be matched too). A row whose id contains NUL cannot be removed that way (`find` refuses NUL too, `invalid find: string contains NUL`): remove it by another field of the row, for example `delAll({ name: row.name })`, or with `delAll()` for the whole table. A lone surrogate that was already rewritten inside a value or a field name cannot be told apart from a genuine U+FFFD afterwards. Reading (`select`) keeps working for all existing rows.

Known limitations: a `String` wrapper object (`new String('...')`) is checked as a string value but is not unwrapped; `toJSON` or other custom serialization output is not checked.

### `save` replaces the given fields; `save(data, { merge: false })` overwrites the whole record

By default `save` applies each row to the existing record with the same `id`: a field that the row gives replaces the stored field as a whole, whether its value is a scalar, an array or an object, and a field that the row does not give (a field whose value is `undefined` counts as not given) is kept. Nothing is merged into the stored value, and there is no way to remove a field. To change one key of an object field, read the row and give the whole field:

```alias
let u = (await wo.select({ id: 'u1' }))[0]
await wo.save({ id: 'u1', conf: { ...u.conf, size: 14 } })
```

To replace a record as a whole, pass `merge: false`:

```alias
await wo.save({ id: 'u1', name: 'peter' }, { merge: false })
```

- The record that ends up stored is exactly the row you passed, without the fields whose value is `undefined`, as encoded by LMDB (the fidelity is the same as for `insert` and the default `save`: for example a `Set` reads back as an array, and the own keys `__proto__` and `__proto_` collapse into one). Keys of the old record that the row does not have are gone.
- The overwrite is a single `put` inside the same LMDB write transaction that `save` already uses; there is no delete step. There is therefore no window in which the record is missing, a concurrent reader sees either the old or the new whole record, and if the write fails (for example the value cannot be serialized) the transaction is aborted and the old record is still there. Do not emulate this with `del` followed by `insert`: that is two writes, and a failure or a concurrent `insert` in between loses or replaces data.
- `merge` takes effect only when it is exactly `false`. Omitted, `true` or any other value keeps the default, because an overwrite discards the fields that the row does not give. A value that cannot be read is refused, see "Input that throws when it is read".
- `autoInsert` works the same way: when the id does not exist, `autoInsert: true` (default) inserts the row, `autoInsert: false` writes nothing and the result is `{ n: 0, nInserted: 0, nModified: 0, ok: 1 }`. Like `merge`, it takes effect only when it is exactly `false`; any other value means the default `true`. `autoInsert` has no effect on a record that already exists.
- With or without `merge: false`, only the own enumerable fields of the row are compared and stored. Fields on its prototype (for example those of a class) are not.
- Result shape, ordering, per-row failure (`ok: 0` with `err`, without rejecting), batch-level errors and events (`insert` for an inserted row, then one `change` with mode `save`, `error` per failed row) are the same as the default `save`.
- "Unchanged" is judged against the row itself: if the row equals the existing record, nothing is written and `nModified` is `0`. A row that is a subset of the existing record is a change (it removes keys) and `nModified` is `1`.
- With or without `merge: false`, the comparison is made against what the row reads back as after it is stored, so a value that the encoder changes (`Set`, `RegExp`, `Error`, a class instance, `-0`, a function) is unchanged when it is saved again. Every difference counts, including the order of an array and of a `Set`, and the two sides of a `Map` entry. Only the order of the keys of an object, and of the entries of a `Map`, does not.
- `merge` is an option of `w-orm-lmdb`; the other `w-orm-*` backends do not provide it.

### Condition (`find`) whitelist (條件(find)白名單)

`select` and `delAll` take the same `find` condition and check it the same way, at the entry of the call: after the closed check and before anything is read or deleted. The check is `cvOrmFind` of `wsemi`, shared by the whole `w-orm-*` series, and the query and the deletion use only the checked copy, never the object the caller passed in. A condition outside the whitelist rejects the whole call with `invalid find: <reason> at [<path>]`, an `error` event is emitted once before the rejection, nothing is read or deleted and no `change` event is emitted.

Accepted:

- No condition (omitted, `undefined` or `{}`): all rows. `delAll()` with no condition deletes every row, so use `delAll` carefully and only when needed; `select(find)` shows what `delAll(find)` will delete (unless `useCache` is on and another process has written since: `select` may then return the cache, while `delAll` always reads the database).
- Field equality `{ field: scalar }`, several fields are ANDed. A scalar is a string (without NUL characters or lone surrogates), a finite number, a boolean or a valid `Date`. `null` is allowed only in field equality, `$eq` and `$ne`.
- Field operators `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte` (scalar value) and `$in`, `$nin` (array of scalars; `$in: []` matches nothing, `$nin: []` is rejected). Several operators on one field are ANDed.
- Document-level `$and` and `$or`: a non-empty array of non-empty condition objects, nestable.
- Field names match `^[\p{L}_][\p{L}\p{M}\p{N}_]*$`, at most 128 characters, and are not `__proto__`; a dotted path such as `'o.k'` is not a field name.
- Limits: nesting depth 32, 1000 items in `$and`/`$or`, 10000 items in `$in`/`$nin`, 100000 nodes in total.

Rejected as a whole: a value that is not a condition object (`null`, array, string, number, boolean, function, `Date`, `RegExp`, `Map`, `Set`, class instance, ...); any other operator (`$not`, `$nor`, `$regex`, `$options`, `$exists`, `$where`, `$expr`, `$type`, `$mod`, `$elemMatch`, `$size`, `$all`, ...); field-level `$and`/`$or`; `undefined`, `NaN`, `Infinity`, invalid `Date`, `BigInt`, function, `Symbol` or `RegExp` values; array or nested-object equality; `$nin: []`, `$and: []`, `$or: []`, `{}` inside `$and`/`$or`, `{ field: {} }`; `null` in `$gt`/`$gte`/`$lt`/`$lte`/`$in`/`$nin`; symbol keys, getters, non-enumerable keys, sparse arrays.

Semantics are MongoDB-style: `{ f: null }` matches rows where `f` is `null` or missing, and `$ne: x` (x is not `null`) and `$nin` also match rows where the field is `null` or missing, while `$ne: null` excludes them. A field name that is also a member of `Object.prototype` (`constructor`, `toString`, `hasOwnProperty`, ...) is treated as missing in rows that do not have it as an own field. A scalar or `$in` condition on an array-valued field still matches by element (`{ tags: 'x' }` matches `tags: ['x', 'y']`). For the same result on every `w-orm-*` backend, write it out explicitly: exclude null/missing with `{ $and: [{ f: { $ne: null } }, { f: { $ne: x } }] }`, include them with `{ $or: [{ f: null }, { f: { $ne: x } }] }`.

### Conditions that name the `id` read only those rows (條件以字串限定 `id` 者只讀取該些列)

`select` and `delAll` look rows up by key, without reading the rest of the table, when the condition limits `id` to given strings at its top level or in one of the items of a top-level `$and`:

```alias
await wo.select({ id: 'a' })
await wo.select({ id: { $eq: 'a' } })
await wo.select({ id: { $in: ['a', 'b'] } })
await wo.select({ id: 'a', status: 'new' })
await wo.select({ $and: [{ status: 'new' }, { id: { $in: ['a', 'b'] } }] })
```

The whole condition is then checked on those rows. The rows and their order are the same as when the whole table is read: the order is that of the table (by the bytes of the encoded key), not that of the `$in` list, and an `id` given twice returns one row.

Every other condition reads and decodes the whole table: `select` in steps (see the next section), `delAll` in one go, which blocks the main thread meanwhile. That includes a condition without `id`, one with `id` only inside `$or`, `$ne`, `$nin`, `$gt` and the like on `id`, `null` or a value that is not a string for `id` (also inside `$in`), and an `id` that contains U+FFFD (so that the old rows described under "Strings must be well-formed" can still be found by the `id` they read back as). With `useCache: true`, `select` works on the whole table and its cache whatever the condition is, while `delAll` never uses the cache.

Median time of one call in milliseconds, before and after this change (Windows 11, Node.js 26.15, `lmdb-js` 3.5.12). Reading the whole table is still what a condition without `id` costs:

| Rows × size of a row | `{ id }` before | `{ id }` now | `$in` with 10 ids before | `$in` with 10 ids now |
|---|---|---|---|---|
| 1,000 × 200 bytes | 1.8 | 0.02 | 3.5 | 0.13 |
| 1,000 × 2 KB | 2.6 | 0.02 | 5.0 | 0.13 |
| 5,000 × 200 bytes | 11.7 | 0.03 | 15.3 | 0.09 |
| 5,000 × 2 KB | 11.1 | 0.02 | 15.8 | 0.16 |
| 20,000 × 200 bytes | 35.5 | 0.02 | 84.6 | 0.06 |
| 20,000 × 2 KB | 92.5 | 0.04 | 119.0 | 0.11 |

With thousands of ids in `$in`, comparing them takes most of the time: 10,000 ids took 1,106 ms on a table of 5,000 rows (3,590 ms before) and 62 ms on a table of 100 rows (45 ms before). Split such a list, or call `selectByPk` for each id.

Limitations:

- A row is found by its key, not by its `id` field. The two are the same for every row that this package stores. They can differ in a row that another program wrote straight into LMDB under another key, and in a row that version 1.0.126 or older stored from an object whose `toJSON` returns another `id`. Such a row is not found by the `id` it holds (`select` with `useCache: true` works on the whole table and still finds it, `delAll` does not). Use a condition on another field.
- A row that cannot be decoded makes the call reject only when the condition names it. A condition that reads the whole table rejects whenever any row cannot be decoded.

### Reading the whole table in steps (讀取整表時分段,期間不佔住主執行緒)

A `select` that has to read the whole table reads 200 rows, or as many as it can in 4 milliseconds, and then lets timers, network requests and other calls run before it goes on. A table of fewer than 200 rows that is read within those 4 milliseconds is returned at once, as before. There is nothing to configure.

- **One point in time**: the result is the table as it was when `select` was called. Rows that anyone adds, changes or deletes while it is being read do not affect it. This also holds for writes from other processes.
- **At most four at once**: one process reads at most four tables in steps at the same time, all instances together. Further calls wait for their turn, in the order in which they were made. A call that had to wait returns the table as it is when its turn comes, so it may include writes made after the call. Every write that was committed before the call is always included.
- **`close()`** waits for reads that are running or waiting, and these return their rows as usual. From the moment `close()` is called, new calls reject.
- **`useCache: true`**: the table is read in steps too, but the copy that is handed out is made in one go. A table that was changed in this process while it was being read does not become the cache.
- **`delAll`** still reads the whole table in one go when its condition does not name the `id`. Reading in steps would leave more time between reading and deleting.

Median of 41 calls in milliseconds, before and after this change, for a condition that matches 2% of the rows (Windows 11, Node.js 26.15, `lmdb-js` 3.5.12). "Longest block" is the longest time during which nothing else could run:

| Rows × size of a row | One call before | One call now | Longest block before | Longest block now |
|---|---|---|---|---|
| 100 × 200 bytes | 0.21 | 0.23 | 0.2 | 0.2 |
| 100 × 2 KB | 0.23 | 0.23 | 0.2 | 0.2 |
| 1,000 × 200 bytes | 0.99 | 1.17 | 1.1 | 0.3 |
| 1,000 × 2 KB | 1.43 | 1.63 | 1.5 | 0.4 |
| 5,000 × 200 bytes | 4.1 | 5.0 | 4.2 | 0.4 |
| 5,000 × 2 KB | 7.5 | 7.9 | 7.7 | 0.5 |
| 20,000 × 200 bytes | 17.2 | 20.1 | 17.3 | 0.5 |
| 20,000 × 2 KB | 34.4 | 34.3 | 34.6 | 1.7 |

The rows that match are kept in memory until the call returns, and so is the whole table with `useCache: true`. A condition that names the `id` (see the section above) is still much faster.

### Breaking changes (破壞性變更: condition whitelist)

Conditions that used to be accepted, or silently let through, are now rejected. There is no transition period.

- Removed: every `mingo` operator other than the whitelist above (`$not`, `$nor`, `$regex`, `$options`, `$exists`, `$type`, `$mod`, `$elemMatch`, `$size`, `$all`, `$expr`, `$where`, `$bitsAllSet`, ...); `RegExp` values (`{ name: /x/i }`, `$in: [/x/]`); array-literal equality and nested-object equality (`{ tags: ['x', 'y'] }`, `{ o: { k: 1 } }`); dotted paths (`{ 'o.k': 1 }`). To filter on these, `select()` and filter in memory.
- Now rejected, previously let through: a `find` that is not a condition object (`null`, `[]`, `'x'`, `123`, `true`, a function, `Date`, `Map`, `Set`, an object with only symbol keys, an object whose condition sits on its prototype). `select(find)` used to return every row and `delAll(find)` used to delete every row. A class instance with own keys was already refused by `mingo` (`query criteria must be an object`) and now gets the `invalid find` message too. Likewise `undefined` values (`{ age: undefined }` and `$eq: undefined` used to match rows where the field is null or missing; `$in: [undefined]` matched nothing; a hole in a sparse array was treated as a missing field), `NaN`, `Infinity`, function and `Symbol` values, `$nin: []`, `$and: []`, `$or: []`, `$and: [{}]`, `$or: [{}]`, `{ age: {} }`, field names outside the grammar, getters and non-enumerable keys, nesting deeper than 32 and `$in` beyond 10000 items.
- The error message is `invalid find: <reason> at [<path>]`; a `find` that threw an error of `mingo` before now gets this message instead.

### Diagnostic output: `logDetail` and `funLog` (診斷輸出)

The masking and the output channel are the shared diagnostic module of [wsemi](https://github.com/yuda-lyu/wsemi) (`getDiag`, `getDiagSecrets`; this package needs `wsemi >= 1.9.31`). The option semantics, the shape of `detail` (what is copied, masked or replaced by a marker string, the depth and node limits) and the masking rules are defined there; this section only lists what this package declares and where it calls it. The package has no copy of that code.

Every subscriber of the `change` and `error` events receives the event. A subscriber that throws, or an `async` one whose promise rejects, affects neither the result of the operation nor the other subscribers, and never becomes an unhandled rejection. The operation does not wait for `async` subscribers.

The only diagnostic line this package writes is the one printed when that happens, once for each. It goes to `console.log` (stdout). By default it prints a fixed label and a summary that carries no personal data:

```alias
change handler threw { mode: 'insert', errType: 'Error' }
error handler threw { mode: 'del', errType: 'TypeError', errCode: 'ERR_INVALID_ARG_TYPE' }
```

`mode` is the operation, `errType` is the class name of the thrown value (`string`, `object`, `null`, ... for values that are not an `Error`; the name of an `Error` subclass is listed only if it is a built-in class, any other name is reported as `Error`), and `errCode` is the `code` of a thrown `Error` if it is on the explicit list: system error names (`ENOENT`, `EAI_AGAIN`, `E2BIG`, ...), common Node and TLS codes (`ERR_INVALID_ARG_TYPE`, ...) and the `MDB_xxx` names of LMDB; any other code, and any integer, is not listed. The message of the thrown error, ids, data values and user identifiers are not printed by default.

- `logDetail: true` prints the label together with a masked copy of the thrown value: `console.log(label, detail)`. The copy keeps the message, the stack and the properties (strings masked), so it carries the original text and data; the original object is untouched.
- `funLog: (label, safe, detail) => {}` replaces `console`: the diagnostic goes only to this function and nothing is written to `console`, even together with `logDetail`. `safe` is the summary above; `detail` is the masked copy, meant for your own redaction or forwarding. An error thrown by `funLog`, or a native promise it returns that rejects, is swallowed.
- Both options are read once when the instance is created. A `logDetail` that is not `true` and a `funLog` that is not a function are ignored (default output), the same as the other options of the constructor.
- Neither option changes the resolved or rejected value of any operation, nor the payload or timing of any event.

What is masked, and where:

- In the diagnostic output (default, `logDetail` and `funLog`): the storage location (`url`, `url/db`, `url/db/cl`, their normalized and absolute paths in the usual escaped forms, with either slash direction and either drive-letter case) and the credentials (`scheme://user:pass@host`, `Bearer ...`, `token=...`, `password=...`, `"password":"..."` pairs) are replaced by `***`. The path tail of a Node file-system message (`..., open '<path>'`) and the `Received ...` tail of a Node argument error are replaced as well, whatever the path. A path form shorter than 3 characters (for example `url: 'db'`) is not masked on its own, because that would blank unrelated text; the full storage path is still masked.
- In the values this package hands back (the rejection of an operation, the message of the `error` event, the `err` of a failed item in the result of `save` and `del`, and the error the constructor throws when LMDB cannot open the storage folder): only credentials are replaced, the storage path is not. A value that comes from outside (LMDB, the file system, the msgpack encoder and decoder, or your own code such as a getter on the data you pass in) goes through `diag.err`: an error that holds no credential is returned as the same object; an error that does is returned as a copy of the same class (`instanceof`, `code`, `errno`, `syscall`, `path` and the other own properties kept, strings masked). The text this package composes itself in fixed words (`can not insertBulk by existed id[<id>]`, `invalid data: ... at [data[0].<key>]`, `invalid find: ... [<name>]`, `can not <op> by closed client, ...`, ...) is returned as is, even where it echoes an id, a key or an operator name you supplied, because that text is part of what the call returns. The fixed text `unknown error`, which stands in for a thrown value that carries no message, is this package's own wording and is returned as is too.
- Declared by this package: the storage paths as secrets, the named patterns `fsPathTail` and `receivedTail` (diagnostic output only), the error codes `lmdb`, and `mode` as the only extra key of the summary. It declares no user name, password or token, so nothing but the credential forms above is masked in the values it hands back.

Not covered by these options: what the underlying `lmdb-js` driver writes itself. Its JavaScript layer calls `console.error` or `console.warn` on commit failures, an invalid read transaction and the like; its native layer writes straight to `stderr` (not through `console`). Almost all of these lines are fixed texts, flags or addresses. The exception is a record that cannot be decompressed (a damaged database file, or a record written by another writer whose first byte looks like a compression marker): the native layer then prints `Failed to decompress data ... bytes:` followed by the byte values of that record, which can include the row's contents (`compression.cpp` in `lmdb-js`). Neither `logDetail` nor `funLog` can capture or mask this, and it is not reported upstream; treat the `stderr` of a process that reads a damaged database as sensitive.

### Breaking changes (破壞性變更: diagnostic output)

- Changed: a throwing `change` or `error` subscriber used to print `console.log(<the thrown value>)`, that is its message, stack and whatever data the error carried. It prints only `change handler threw { mode, errType[, errCode] }` or `error handler threw { mode, errType[, errCode] }`. To get the full value pass `logDetail: true` (the storage location and credentials in it are masked as `***`), or take it from `funLog`.
- Changed: with `logDetail: true` the line is now `console.log(label, detail)` (two arguments) instead of one bare argument without label.
- Changed: `errCode` is listed only if it is on the explicit list (system names, common Node and TLS codes, `MDB_xxx`). Integers (`-99999` to `99999`) and strings that merely look like machine codes are no longer listed. `errType` lists only built-in class names; any other class name is reported as `Error`.
- Changed: the error thrown by the constructor when `open()` fails, and every other rejection, `error` event message and failed-item `err`, no longer have the storage path replaced. The path stays in the message and in `err.path`; only credentials are replaced by `***`. Before, the whole path became `***` and the error was rebuilt (class, `code`, `errno`, `syscall` kept, `path` set to `'***'`, `cause` and other properties dropped). Now an error with a credential is a same-class copy that keeps the other properties, and any other error is the original object.
- Changed: a `url` that carries a user name or password is no longer hidden by the constructor error unless it is in a credential form that survives path normalization. The file system turns `http://user:pw@host/x` into `http:\user:pw@host\x` in its message, which is no longer a URL form; `token=...`, `password=...` and `Bearer ...` segments, and a `scheme://user:pw@host` that Node echoes verbatim (for example in the `Received` text of an argument error), are still masked. Do not put credentials in `url`; it is a folder.
- Changed: a failure in the msgpack encoder, which used to reach the caller as `can not <op> by data[<k>], <encoder message>` with the original text, has credentials in `<encoder message>` replaced by `***`.
- Unchanged: every resolved value, every event payload and the timing of events; the text of the errors this package composes itself.

### Primary key: not given vs. given (主鍵之未帶與給了)

Only three values count as **not given**: `id` is `undefined`, `null` or the empty string (an absent key is `undefined`). With `autoGenPk: true` (default) a row that does not give its primary key gets a generated one; with `autoGenPk: false` the whole call rejects (`can not <insert|insertBulk|save> by data[<k>] without valid id when autoGenPk is false`).

Anything else the caller gave is **given**, and is accepted only if it is a well-formed non-empty string. A number, boolean, object, array, `String` wrapper, `Symbol`, `BigInt`, function or `Date` is refused with `invalid id: not a string at [data[<k>].id]` (fixed words, the value is never echoed) and is **never replaced by a generated primary key**: replacing it would write a row under an identity the caller did not choose, and nothing could map it back afterwards. The refusal does not depend on `autoGenPk`, and it follows the channel each call already used for an invalid primary key:

| Call | Result for a given non-string `id` |
|---|---|
| `insert`, `insertBulk` | the whole call rejects, nothing is written, one `error` event before the rejection |
| `save` | that row gets `ok: 0` with `err`; the other rows are saved |
| `del` | that row gets `ok: 0` with `err` (unchanged) |
| `selectByPk` | `null`, no event (unchanged) |

The primary key counts only if it is an **own, enumerable property** of the row. An `id` that is **inherited** (on the prototype chain, for example `Object.create({ id: 'a9' })`, or a getter, which is not called, or data property on the prototype of a class instance; whatever the inherited value is: string, number or object) or an own **non-enumerable** property is treated as **not given**: with `autoGenPk: true` the row gets a generated key (an own, enumerable property, shadowing the inherited one), with `autoGenPk: false` the whole call rejects as above (`can not <insert|insertBulk|save> by data[<k>] without valid id when autoGenPk is false`). The inherited value is never used as the key: the row is not skipped, it does not collide with, overwrite or delete a stored row that has the same value, and no row without an `id` field is written. `del` treats such a row as having given no `id`: that row gets `ok: 0` with `invalid id: not a string at [data[<k>].id]` and nothing is deleted (an inherited empty string or non-string keeps its own message). `selectByPk` takes a plain `pk`, not a row, and is not affected. Inherited enumerable fields that are not the primary key are not stored either.

Pass plain objects as rows. A row with its own `id` whose prototype also has an `id` that is read-only or has only a getter is refused with `invalid data: must be a readable value`; if the prototype has a setter for `id`, the row counts as having given no `id`.

### Rows and fields that are not given (輸入之列與未給之欄)

These rules apply to `insert`, `insertBulk`, `save` and `del`, and are the same in every `w-orm-*` package:

| Input | Result |
|---|---|
| The same object several times in one call without an `id`, such as `insert([row, row])` | One row for each occurrence, each with its own generated `id`. Your object is not changed. With an `id` they are rows with the same `id`: `insert` skips the later ones, `insertBulk` rejects the whole call, `save` applies them in order |
| A field whose value is `undefined` | Not given. A new row is stored without the key. For an existing row `save` keeps the stored value and does not count the field as a change; with `merge: false` the field is removed, like any other field that the row does not have. Give `null` to clear a field |
| A key inside a nested object whose value is `undefined` | Not stored, at any depth. The object that `save` gives replaces the stored field as a whole, so a stored nested key of the same name is not kept |
| `undefined`, or a hole, in an array | The position is kept and stored as `null`, also when `save` updates a stored array: the element that was stored at that index is not kept |
| An array that holds something that is not an object, such as `[{ id: 'a' }, null]` or `[5]` (a number, a string, an array, a function, or a built-in value such as a `Date`, a `Map`, a `Blob` or a `URL`, with or without fields added to it) | `insert`, `insertBulk` and `save` reject the whole call with `invalid data[<k>]: must be an object`, whatever `autoGenPk` is. One `error` event is emitted and nothing is written. `del` gives `ok: 0` for that element |
| An object with a custom `Symbol.toStringTag` | One row if it has own enumerable fields, and these are stored. Whether `data` is an array depends only on `Array.isArray` |
| `[{}]`: the only element is an object without enumerable fields | One row without a primary key. `insert`, `insertBulk` and `save` write it with a generated `id` (with `autoGenPk: false` the whole call rejects); `del` gives `ok: 0` for it |
| No data: `[]`, `{}`, `[null]`, `['']`, `[NaN]`, `[[]]`, anything that is neither an object nor an array, and a built-in value (`Date`, `Map`, `Blob` and so on) on its own | Nothing is written and no event is emitted. `insert` and `insertBulk` resolve `{ n: 0, nInserted: 0, ok: 1 }` (`insert` with `returnList: true` resolves `[]`), `save` and `del` resolve `[]`. An `option` of `insert` or `save` that throws when it is read still rejects the call |
| Rows with the same `id` in one call of `save` | Applied in the order given, so the last one wins. A field that a later row does not give keeps what the earlier row wrote |

An entry of a `Map` whose value is `undefined` is not stored either, and an `undefined` value of a `Set` is stored as `null`. The `change` event is emitted when the whole call has succeeded, also when it changed no row (see `res` for the counts). Its `data` is a copy of the input, so a key whose value is `undefined` is still there, and its `res` is a copy of the result. An object of a class with a `toJSON` method is stored as what that method returns; an `undefined` inside that result is not removed. A field whose value is a function is stored as a key whose value is `undefined`.

### Binary values (二進位值)

`insert`, `insertBulk` and `save` (with or without `merge: false`) store a binary value as its bytes, at any depth (nested objects, arrays, `Map`, `Set`):

| Value | Reads back as | Same bytes | `nModified` when the same value is saved again |
|---|---|---|---|
| `Buffer`, `Uint8Array` | `Buffer` | yes | `0` |
| `Uint8ClampedArray`, `Int8Array`, `Int16Array`, `Uint16Array`, `Int32Array`, `Uint32Array`, `Float16Array`, `Float32Array`, `Float64Array`, `BigInt64Array`, `BigUint64Array`, `DataView` | `Buffer` | yes | `0` |
| `ArrayBuffer`, `SharedArrayBuffer` | `Buffer` | yes | `0` |
| `Blob`, `File` | not stored: the whole call rejects | | |

A typed array or a `DataView` that covers only a part of its memory is stored as that part. A typed array on a `SharedArrayBuffer` is stored as its bytes too. The bytes are in the byte order of the machine that wrote them (little-endian on x86 and ARM). A value whose memory can no longer be read (transferred away, or resized below the value) rejects the whole call. To get the typed array back, copy the bytes first, because a `Buffer` may start at an address that the typed array does not accept:

```alias
let row = await wo.selectByPk('id1')
let values = new Float64Array(new Uint8Array(row.values).buffer)
```

The content of a `Blob` can only be read asynchronously, so a row that holds one at any depth, or that is stored as the result of its `toJSON` and that result holds one, rejects the whole call with `can not <insert|insertBulk|save> by data[<k>] which contains a Blob`, and nothing is written. `save` also refuses a row whose own `toJSON` function returns one, unless `merge` is `false`. Store its bytes instead: `Buffer.from(await blob.arrayBuffer())`.

These other values do not read back as they were given:

| Value | Reads back as |
|---|---|
| `Set` | an array of its values |
| `RegExp` | `[source, flags]` |
| `Error` | `[name, message, cause]` |
| `-0` | `0` |
| an instance of a class | a plain object of its own fields, or what its `toJSON` returns (a `URL` is stored as a string) |
| `new Boolean(...)`, `new Number(...)` | `{}` |
| `new String('ab')` | `{ 0: 'a', 1: 'b' }` |
| a function | `undefined` |

A `BigInt` outside 64 bits and a `Symbol` are refused.

### Options that decide where the rows are stored (儲存位置之設定)

`opt.url`, `opt.db` and `opt.cl` name the folder of the table, `<url>/<db>/<cl>`. An invalid value is refused instead of being replaced by the default, so rows never go to a folder that was not asked for. The constructor throws synchronously, before it creates any folder, and the message never contains the value:

| Given | Result |
|---|---|
| `opt` is `undefined` or `null` | every default is used |
| `opt` is not an object (a string, a number, a function, an array, or a built-in value such as a `Map`, a `Date` or a `Blob`) | throws `invalid opt: must be an object` |
| `url`, `db` or `cl` is `undefined` or `null` | the default: `./_db`, `worm`, `test` |
| `url`, `db` or `cl` is not a string, or is an empty string | throws `invalid opt.<name>: must be a non-empty string` |
| `url`, `db` or `cl` contains a lone surrogate | throws `invalid opt.<name>: string contains lone surrogate` |
| a segment of `url`, `db` or `cl` (split at `/` and `\`) ends with a dot, such as `k.` or `a./b` | throws `invalid opt.<name>: must not end with a dot` |

A string of spaces, and the segments `.` and `..`, are accepted as given. Each option is read once.

A name that ends with a dot is refused on every platform: Windows drops the dot, so `k` and `k.` are the same folder and two tables would be written into one. Names that differ only in letter case (`k` and `K`) are not checked: on a file system that ignores case, such as that of Windows, they are the same folder.

### When the input is copied (輸入之複製時點)

The data and options of `insert`, `insertBulk`, `save` and `del`, and the condition of `select` and `delAll`, are read and copied during the call, before the promise is returned. Once the call has returned you can change or reuse the objects you passed, a `Buffer` included. The one exception is an object that is a key of a `Map`, for example a `Buffer`: it is not copied, so do not change it before the promise is settled. The same copy is checked and stored, and only own enumerable fields are read: an accessor on the prototype is not called, and its value is not stored. Each call that has not finished holds its own copy: 100 calls of `save` with a 1 MB `Buffer` each, made without waiting, take about 100 MB. `await` each call when you write a lot.

### Input that throws when it is read (讀取即拋錯之輸入)

Some values throw as soon as they are read: a revoked `Proxy`, an object whose `Symbol.toStringTag` getter throws, a `Proxy` whose `ownKeys` trap throws, an array whose element `[0]` is a throwing accessor. The type checks of `wsemi` answer `false` for them without throwing, so a value that merely has the wrong type and a value that cannot be read used to look the same and were silently treated as "invalid input" or replaced by the default. After a check says "no", this package now asks `chkReadable` of `wsemi` which of the two it is (the probe runs only after the check returned `false`, so valid input is not read an extra time):

| Where | Wrong type but readable (unchanged) | Cannot be read (new) |
|---|---|---|
| `new WOrmLmdb(opt)`: `opt.useCache`, `opt.autoGenPk` | ignored, the default is used | the constructor throws `invalid opt.<name>: must be a readable value` before anything is opened or created |
| `new WOrmLmdb(opt)`: `opt.url`, `opt.db`, `opt.cl`, and `opt` itself | the constructor throws, see "Options that decide where the rows are stored" | the same as above (`invalid opt: ...` for `opt` itself) |
| `insert`, `insertBulk`, `save`, `del`: `data` | `insert`/`insertBulk` resolve `{ n: 0, nInserted: 0, ok: 1 }` (`insert` with `returnList: true` resolves `[]`), `save`/`del` resolve `[]` | the call rejects with `invalid data: must be a readable value`, one `error` event, nothing written |
| `insert`: `option.returnList`; `save`: `option`, `option.autoInsert`, `option.merge`; `backup`: `option.compact` | a non-boolean is ignored, the default is used | the call rejects with `invalid option: must be a readable value` or `invalid option.<name>: must be a readable value`, one `error` event |
| `selectByPk(pk)` | `null` | the call rejects with `invalid pk: must be a readable value`, one `error` event |

The `error` event of every rejection made at the entrance (before anything is read for writing) carries `null` as `data`: the unreadable value is not handed to your subscribers. This includes a call on an instance that was already closed with a data container that cannot be read (that call still rejects with the closed message; with readable data the `error` event keeps the input as `data`). `select(find)` and `delAll(find)` already refuse such a condition with `invalid find: ...` (unchanged).

An option member that is an accessor which throws (`opt.url`, `opt.db`, `opt.cl`, `opt.useCache`, `opt.autoGenPk`; `option.returnList`, `option.autoInsert`, `option.merge`, `option.compact`) is caught where it is read and gets the same words as an unreadable value: `invalid opt.<name>: must be a readable value` or `invalid option.<name>: must be a readable value` through the channel of the call. The text the accessor threw is never passed on. An unreadable value **inside** the data, such as an array element, an `id` property, a column of a row or a binary field that is itself a revoked `Proxy`, or a property whose getter throws, makes the copy of the data fail; the copy fails the same way for the top level and for any depth, and it is rejected exactly like an unreadable `data` (`invalid data: must be a readable value`, the whole call rejects including `save` and `del`, one `error` event with `null` as `data`, nothing written, and it is never replaced by a generated key). The copy does not tell the cause apart: a value that is readable but cannot be copied, and a nesting so deep that the engine's call stack overflows while copying, fail the same way (the engine's `RangeError` text is not passed on either).

### Breaking changes (破壞性變更: given primary key and unreadable input)

There is no transition period.

- Changed: `insert`, `insertBulk` and `save` used to replace a **given** primary key that is not a string (for example `{ id: 5 }`, `{ id: new String('a') }`) with a generated one when `autoGenPk` was `true`, and wrote the row under the new key; they now refuse it (`invalid id: not a string at [data[<k>].id]`; `save`: that row gets `ok: 0`). Pass strings, or leave `id` out (`undefined`, `null`, `''`) to get a generated key. With `autoGenPk: false` the same input used to be reported as `can not <fn> by data[<k>] without valid id when autoGenPk is false`; it now gets the `invalid id: not a string ...` message too, and `save` reports it per row instead of rejecting the whole call.
- Changed: the unreadable inputs in the table above used to be ignored (the default was used, `insert`/`insertBulk`/`save`/`del` answered as for invalid input, `selectByPk` answered `null`) or surfaced as the engine's own `TypeError` text; they now fail with `invalid <name>: must be a readable value` through the channel of the call. A revoked `Proxy` as `option` of `insert` or `save` used to reject without an `error` event; it now emits one.
- Changed (round 2): the text thrown by **your** objects is no longer passed on. A throwing accessor on `opt` or `option` used to surface with its own text (`new WOrmLmdb({ get url() { throw ... } })` threw that text; `insert`, `save` and `backup` rejected with it, `backup` under the prefix `can not backup, `); it now fails with `invalid opt.<name>: must be a readable value` / `invalid option.<name>: must be a readable value`. An unreadable value or a throwing getter **inside** the data used to reject with the text the value threw and with the input as `data` of the `error` event; it now rejects with `invalid data: must be a readable value` and `null` as `data` (for `save` and `del` too, always the whole call); so does data nested so deep that copying it overflows the engine's call stack, which used to reject with the engine's `RangeError` (`Maximum call stack size exceeded`) and the input as `data`. A throwing `option.merge` of `save` used to emit its `error` event with the input as `data`; it now emits `null`. A closed instance called with a data container that cannot be read used to hand it to the `error` subscribers; it now hands `null`.
- Changed: a row whose `id` is **inherited** or an own **non-enumerable** property is now treated as not given (see "Primary key: not given vs. given"). Before, the inherited value was read as the key although the stored row keeps only own properties: with no stored row of the same value, `insert`, `insertBulk` and `save` wrote a row **without an `id` field**; with one, `insert` silently skipped the row (`nInserted: 0`), `insertBulk` rejected the whole call (`can not insertBulk by existed id[...]`), `save` **overwrote** that stored row and `del` **deleted** it. Now `autoGenPk: true` generates a key and writes the row (no stored row is touched), `autoGenPk: false` rejects with the "without valid id" message, and `del` answers `ok: 0` for that row. An inherited **number or object** `id` used to be refused with `invalid id: not a string`; it is now also treated as not given (generated key, or the "without valid id" rejection). `del` of an inherited non-string still answers `invalid id: not a string`. Migration: put the primary key on the row itself (an own, enumerable property, e.g. `{ ...row, id }`) when it comes from a prototype.
- Unchanged: every well-typed input, every resolved value, and the handling of wrong-typed but readable input.

## Installation

### Using npm(ES6 module):
```alias
npm i w-orm-lmdb
```

## 用法

以下於本機建立 `./_db` 資料夾,免任何前置服務。`url`、`db`、`cl` 未給時用預設 `./_db`、`worm`、`test`;給了而不是有內容之字串者,建構時拋錯。實例之方法為 `select(find)`、`selectByPk(pk)`、`insert(data, option)`、`insertBulk(data)`、`save(data, option)`、`del(data)`、`delAll(find)`、`backup(fpTar, { compact })`、`close()`,並發出 `change`、`error` 事件。

```js
import WOrm from 'w-orm-lmdb'

let wo = WOrm({ url: './_db', db: 'worm', cl: 'users' })

console.log(await wo.insert([{ id: 'peter', value: 123 }, { id: 'rosemary', value: 456 }]))
// => { n: 2, nInserted: 2, ok: 1 }
console.log(await wo.selectByPk('peter'))
// => { id: 'peter', value: 123 }
console.log(await wo.select({ value: { $gt: 200 } }))
// => [ { id: 'rosemary', value: 456 } ]
console.log(await wo.save({ id: 'peter', value: 321 }))
// => [ { n: 1, nInserted: 0, nModified: 1, ok: 1 } ]
let r = await wo.backup('./_backup/users') //目標資料夾須不存在或為空
console.log(r.ok)
// => 1
console.log(await wo.del([{ id: 'peter' }, { id: 'rosemary' }]))
// => [ { n: 1, nDeleted: 1, ok: 1 }, { n: 1, nDeleted: 1, ok: 1 } ]

await wo.close()
```

#### Example for collection
> **Link:** [[dev source code](https://github.com/yuda-lyu/w-orm-lmdb/blob/master/g-basic.mjs)]
```alias
import _ from 'lodash-es'
// import w from 'wsemi'
import WOrm from './src/WOrmLmdb.mjs'
//import WOrm from './dist/w-orm-lmdb.umd.js'

// w.fsDeleteFolder('./_db')

let opt = {
    url: './_db',
    db: 'worm',
    cl: 'users',
}

let rs = [
    {
        id: 'id-peter',
        name: 'peter',
        value: 123,
    },
    {
        id: 'id-rosemary',
        name: 'rosemary',
        value: 123.456,
    },
    {
        id: '',
        name: 'kettle',
        value: 456,
    },
]

let rsm = [
    {
        id: 'id-peter',
        name: 'peter(modify)'
    },
    {
        id: 'id-rosemary',
        name: 'rosemary(modify)'
    },
    {
        id: '',
        name: 'kettle(modify)'
    },
]

let rsa = [
    {
        id: 'id-rosemary',
        name: 'rosemary',
        value: 654.321,
    },
]

async function test() {

    //wo
    let wo = WOrm(opt)

    //on
    wo.on('change', function(mode, data, res) {
        console.log('change', mode)
    })
    wo.on('error', function(mode, data, err) {
        console.log('error', mode, err)
    })

    //delAll
    await wo.delAll()
        .then(function(msg) {
            console.log('delAll then', msg)
        })
        .catch(function(msg) {
            console.log('delAll catch', msg)
        })

    //insert
    await wo.insert(rs)
        .then(function(msg) {
            console.log('insert then', msg)
        })
        .catch(function(msg) {
            console.log('insert catch', msg)
        })

    //save
    await wo.save(rsm, { autoInsert: false })
        .then(function(msg) {
            console.log('save then', msg)
        })
        .catch(function(msg) {
            console.log('save catch', msg)
        })

    //select all
    let ss = await wo.select()
    ss = _.sortBy(ss, 'name')
    console.log('select all', ss)

    //select
    let so = await wo.select({ id: 'id-rosemary' })
    console.log('select', so)

    //selectByPk
    let sb = await wo.selectByPk('id-rosemary')
    console.log('selectByPk', sb)

    //selectByPk by pk not existed
    let sbn = await wo.selectByPk('id-not-existed')
    console.log('selectByPk by pk not existed', sbn)

    //select by $and, $gt, $lt
    let spa = await wo.select({ '$and': [{ value: { '$gt': 123 } }, { value: { '$lt': 200 } }] })
    console.log('select by $and, $gt, $lt', spa)

    //select by $or, $gte, $lte
    let spb = await wo.select({ '$or': [{ value: { '$lte': -1 } }, { value: { '$gte': 200 } }] })
    console.log('select by $or, $gte, $lte', spb)

    //select by $or, $and, $ne, $in, $nin
    let spc = await wo.select({ '$or': [{ '$and': [{ value: { '$ne': 123 } }, { value: { '$in': [123, 321, 123.456, 456] } }, { value: { '$nin': [456, 654] } }] }, { '$or': [{ value: { '$lte': -1 } }, { value: { '$gte': 400 } }] }] })
    spc = _.sortBy(spc, 'name')
    console.log('select by $or, $and, $ne, $in, $nin', spc)

    // //select by regex //系列條件白名單不支援$regex(含$options), 會整批reject(invalid find: unsupported operator), 須改為select後自行過濾
    // let sr = await wo.select({ name: { $regex: 'PeT', $options: '$i' } })
    // console.log('selectReg', sr)

    //save
    await wo.save(rsa, { autoInsert: true })
        .then(function(msg) {
            console.log('save then', msg)
        })
        .catch(function(msg) {
            console.log('save catch', msg)
        })

    //del
    let d = ss.filter(function(v) {
        return v.name === 'kettle'
    })
    await wo.del(d)
        .then(function(msg) {
            console.log('del then', msg)
        })
        .catch(function(msg) {
            console.log('del catch', msg)
        })

    //del by data without id, 該筆無法處理故ok為0並附err, 整批仍resolve且另發出error事件
    await wo.del({ name: 'no-id' })
        .then(function(msg) {
            console.log('del by data without id then', msg)
        })
        .catch(function(msg) {
            console.log('del by data without id catch', msg)
        })

    //insertBulk, 全批視為一個單位, 無衝突時nInserted恆等於n
    await wo.insertBulk([{ id: 'id-bulk1', name: 'bulk1' }, { id: 'id-bulk2', name: 'bulk2' }])
        .then(function(msg) {
            console.log('insertBulk then', msg)
        })
        .catch(function(msg) {
            console.log('insertBulk catch', msg)
        })

    //insertBulk by data with existed id, 非insert之加速版而係衝突政策不同
    //insert於主鍵已存在時跳過該筆而整批ok為1, insertBulk則整批reject且不寫入任何一筆
    await wo.insertBulk([{ id: 'id-bulk3', name: 'bulk3' }, { id: 'id-peter', name: 'conflict' }])
        .then(function(msg) {
            console.log('insertBulk by data with existed id then', msg)
        })
        .catch(function(msg) {
            console.log('insertBulk by data with existed id catch', msg.toString())
        })

    //select all, 可見id-bulk3因整批reject而未寫入
    let sb2 = await wo.select()
    console.log('ids after insertBulk', _.map(_.sortBy(sb2, 'id'), 'id'))

    //insert by returnList, 回傳與輸入等長保序之逐筆結果, nInserted為1即該筆為新增
    //聚合計數只回答有幾筆是新的, 逐筆結果方能回答是哪幾筆, 供下游僅對新資料執行昂貴動作
    let rl = await wo.insert([{ id: 'id-peter', name: 'dup' }, { id: 'id-new1', name: 'new1' }], { returnList: true })
    console.log('insert by returnList', rl)

    //filter, 以逐筆結果對位取出新增之數據
    let fresh = [{ id: 'id-peter', name: 'dup' }, { id: 'id-new1', name: 'new1' }].filter(function(v, i) {
        return rl[i].nInserted === 1
    })
    console.log('fresh by returnList', _.map(fresh, 'id'))

}
test()
// change delAll
// delAll then { n: 5, nDeleted: 5, ok: 1 }
// change insert
// insert then { n: 3, nInserted: 3, ok: 1 }
// change save
// save then [
//   { n: 1, nInserted: 0, nModified: 1, ok: 1 },
//   { n: 1, nInserted: 0, nModified: 1, ok: 1 },
//   { n: 0, nInserted: 0, nModified: 0, ok: 1 }
// ]
// select all [
//   {
//     id: {random id},
//     name: 'kettle',
//     value: 456
//   },
//   { id: 'id-peter', name: 'peter(modify)', value: 123 },
//   { id: 'id-rosemary', name: 'rosemary(modify)', value: 123.456 }
// ]
// select [ { id: 'id-rosemary', name: 'rosemary(modify)', value: 123.456 } ]
// selectByPk { id: 'id-rosemary', name: 'rosemary(modify)', value: 123.456 }
// selectByPk by pk not existed null
// select by $and, $gt, $lt [ { id: 'id-rosemary', name: 'rosemary(modify)', value: 123.456 } ]
// select by $or, $gte, $lte [
//   {
//     id: {random id},
//     name: 'kettle',
//     value: 456
//   }
// ]
// select by $or, $and, $ne, $in, $nin [
//   {
//     id: {random id},
//     name: 'kettle',
//     value: 456
//   },
//   {
//     id: 'id-rosemary',
//     name: 'rosemary(modify)',
//     value: 123.456
//   }
// ]
// change save
// save then [ { n: 1, nInserted: 0, nModified: 1, ok: 1 } ]
// change del
// del then [ { n: 1, nDeleted: 1, ok: 1 } ]
// error del invalid id: not a string at [data[0].id]
// change del
// del by data without id then [ { n: 0, nDeleted: 0, ok: 0, err: 'invalid id: not a string at [data[0].id]' } ]
// change insertBulk
// insertBulk then { n: 2, nInserted: 2, ok: 1 }
// error insertBulk can not insertBulk by existed id[id-peter]
// insertBulk by data with existed id catch Error: can not insertBulk by existed id[id-peter]
// ids after insertBulk [ 'id-bulk1', 'id-bulk2', 'id-peter', 'id-rosemary' ]
// change insert
// insert by returnList [ { n: 1, nInserted: 0, ok: 1 }, { n: 1, nInserted: 1, ok: 1 } ]
// fresh by returnList [ 'id-new1' ]
```

## Documentation
To view documentation or get support, visit [docs](https://yuda-lyu.github.io/w-orm-lmdb/WOrm.html).
