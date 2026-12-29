# Operating libch

What a service built on libch runs, what each call can answer, and what stays with a stock ClickHouse writer.

## The parts

| Part | What it is | Who runs it |
| --- | --- | --- |
| An InodeDB store | The file tree of every tenant's disk, and the coordination files writers share. | You. |
| An S3 bucket, shared or one for each tenant | The blobs of every file too large for InodeDB, or of every file, under a prefix for each tenant, which a bucket of its own can do without. | You. |
| The fork's `clickhouse` binary | The worker (`clickhouse libch-worker`) and the stock server, in one program. | libch starts both. |
| A pool of workers | Processes that each serve one operation on one tenant. | `libch::pool::Pool`. |
| A stock exclusive writer | A ClickHouse server that owns a tenant's disk while it runs DDL or a mutation. | `libch::stock::Exclusive`, when you call it. |
| Read-only servers | ClickHouse servers that attach a tenant under a read key and answer queries. | `libch::stock::Fleet`, or BigHouse's fleets. |

A tenant is a directory in a store and a prefix in a bucket, or a whole bucket (`libch::Tenant`). Nothing runs for a tenant between operations.

## Keys

Every operation runs under an InodeDB key rooted at its tenant's directory, so the worker that holds it reaches that tenant alone. `KeyCache` mints a tenant's key on first use, hands the same key out until it nears its expiry, and keeps the number of keys it holds in the store under `KeyPolicy::capacity`.

- Set `KeyPolicy::min_remaining` to at least your longest operation's deadline: an operation holds its key from start to end.
- `KeyCache::revoke` fences every operation that still holds the tenant's key. Its next commit ends `Fenced`.
- A key that expires mid-operation fences it the same way.
- Run InodeDB at `eeca4a0` or later for a store of many tenants. Housekeeping removes a directory for each covered part, and on `be669f1` the store's one writer walked every live key for each directory removed: with 20,000 keys alive, a run fell from 230 inserts a second to 15 once housekeeping began. On `3f4ff2d` a removal still walked every key's root, and housekeeping alone removed 95 part directories a second with 10,000 keys alive. From `eeca4a0` a removal searches only the key roots that cover the directory, and the same housekeeping removes 2,300.
- Build InodeDB inside its own repository, where its `.cargo/config.toml` makes SQLite sync with `fdatasync`. A build from elsewhere through `--manifest-path` misses that file and syncs with `fsync`: on a drive, tenant setup takes 45% longer and inserts run a tenth slower (`BENCHMARKS.md`, section Demo).
- Give each tenant S3 credentials scoped to its prefix (section S3). A worker holds the credentials its request names and looks for no others: libch starts it with an empty environment and points the AWS SDK away from credential files and the metadata service.

## S3

`Tenant::small_files` says where a tenant's writers put files of up to 16 KiB.

- **`SmallFiles::InodeDb`** keeps them in InodeDB, so a small insert makes few requests to S3 or none.
- **`SmallFiles::Bucket`** keeps every file in the bucket. InodeDB then holds names, sizes, times, blob keys and coordination files, and none of the tenant's rows, indexes, statistics or table definitions.

Choose `Bucket` for a tenant whose contents may not enter the store, from its first write, and give every writer the same choice. A tenant that changes later keeps the files InodeDB already holds until something rewrites them: a mutation links or copies the files it leaves alone, so start such a tenant afresh. `check::inline_files` finds what InodeDB holds, removed files that await clearing included, from InodeDB alone and under a key with the `write` grant.

What `Bucket` changes:

- Each file of a part is a request. An insert of 1,000 rows into a table of three columns writes 11 objects and reads 3; through a projection and a view it writes 34 and reads 5. Neither grows with the table's parts. Gather rows into larger batches.
- A server that attaches the tenant reads some 8 small files for each active part, and 18 where the table has a projection. It loads parts side by side: with 20 ms to S3 and back, 11 parts attached in 0.3 s, and in 0.5 s with a projection and a view.
- A worker's `plan` reads the same files for every active part of its table, 16 parts at once: with 20 ms to S3 and back, 100 parts took 1.6 s, and 3.2 s with a projection. A `merge` reads them for its sources and then reads the sources' rows one part after another: 10 parts took 1.8 s, and 99 parts with a projection 22 s. Compact before parts gather, and run workers near the bucket.
- Reading a table's definition needs S3, so every `Catalog` method that takes or returns a table by its name needs `Catalog::connect` and the tenant's credentials. A scheduler without them calls `Catalog::crowded_partitions`.
- A small insert that dies before its commit leaves its blobs behind, as a large one does (section What kills leave behind).

Names stay in InodeDB, and some come from data: a part's name holds its partition's value when that is a number or a date, and a `JSON` column's files can be named for its paths. Keep confidential values out of partition keys, `JSON` paths and insert tokens. ClickHouse can quote a row it fails to parse, so treat an operation's error as the tenant's data.

**Temporary credentials.** Set `S3Credentials::session_token`. Nothing renews them:

- Mint them to outlast an operation's wait for its turn and its deadline (10 minutes unless `with_deadline` says otherwise), and a server's whole life.
- An operation whose credentials run out before its last request to S3 fails with an `Err` that gives S3's code. What it had committed stays, as an insert's part does when its view's target fails. Send it again under the same token with new credentials.
- A server whose reads S3 refuses fails to attach, and one that has attached keeps the parts it had. No part is set aside as broken, so a server with new credentials finds them all.
- Workers and the exclusive writer read, write, delete and list. Read-only servers and `Catalog` read. `check::tenant` reads, and `check::orphans` lists as well.
- Let every credential of a tenant with a bucket of its own list that bucket. S3 answers 404 for a missing object only to one that may, and 403 to others, which looks like credentials that have run out. In a bucket that tenants share, a listing shows the names of other tenants' objects, so allow it under the tenant's prefix alone.

libch signs its requests in their headers and shows no credential in an error or in `Debug` output. A server's directory holds its config, credentials included, and is its user's alone.

**URL style.** `UrlStyle::VirtualHosted` names the bucket in the host, as buckets on Tigris created since February 19, 2025 need: set `endpoint` to `https://t3.storage.dev` and `region` to `auto`. An egress policy by host then has to allow `{bucket}.t3.storage.dev`. `UrlStyle::Path` names it in the path, as most caches and self-hosted services take it. Blob keys are the same in both, so writers can use the bucket while readers of the same tenant go through a cache: give the readers a `Tenant` that differs in `s3.endpoint`, `s3.url_style` and `s3.credentials`.

**Consistency.** Give a tenant a bucket where every worker and server reads what another has just written. ClickHouse takes a part whose object is missing for a broken one: a reader answers without it, and a stock writer that attaches moves it to `detached`. On Tigris, single-region and multi-region buckets are consistent from every region. Global and dual-region buckets are consistent within one region, so keep such a tenant's workers and servers together.

## The pool

`PoolOptions::waiting` workers stay started and wait for a request. A waiting worker holds about 24 MB of its own memory and has seen no tenant. `PoolOptions::concurrency` bounds the operations that run at once; further calls wait their turn. Size it to what the store carries: against one InodeDB server at `eeca4a0`, 32 operations at once removed 1.7 times the part directories a second that 16 did, and on the commits before it they removed half (`BENCHMARKS.md`, section Demo).

A worker serves one operation and exits. With `WorkerCommand::forking`, a worker is a parent that started the engine once and serves each operation in a child it forks, so an operation pays for a fork where a worker of its own pays for the engine's start. A forking parent serves one operation at a time, so keep as many waiting as operations run at once. The parent leaves each request on its pipe for the child to read, and holds no tenant's key however many operations it has served. A child reads its whole request before it answers, an insert's batch included, whatever becomes of the operation. A child that ends without its answer may have left some of its request on the pipe, so the pool lets that parent go and starts another.

Each worker gets a directory of its own under `WorkerCommand::scratch`, which libch makes and removes.

A worker builds the date tables of the server's time zone and of UTC when it starts, before any request. A table whose columns name another zone adds 1.5 to 2 ms of CPU to each operation that loads it.

## Turns

When more tenants are due than the pool has operations free, give turns by need.

- **Inserts:** the tenant with the largest backlog first, with credit for how long its oldest row has waited. A busy tenant then sends what it has gathered in one batch and keeps up with its load, and a quiet tenant's rows still reach the front.
- **Compactions:** the tenant that has taken the most batches since its last compaction first.

Turns in rotation fail a skewed load. With 1,000 tenants and one of them drawing 13% of the rows, rotation gave that tenant one batch a round: its backlog grew without bound, and with compactions in arrival order its table reached 1,921 parts.

## Operations and their outcomes

| Operation | What it does | Safe to send again because |
| --- | --- | --- |
| `insert` | Commits a batch to a table and to the target of every materialized view that reads from it. | The batch's token: what is committed stays, and what is missing commits. |
| `plan` | Proposes merges with ClickHouse's selector, each with its sources, rows and bytes. Runs none and claims nothing. | It changes nothing. |
| `merge` | Merges named parts of one partition into one. | Claims on the sources and conditions on the commit: one merge of a source commits. |
| `housekeep` | Removes covered parts past the grace period, expired tokens, dead writers' claims, old temporary directories, and the blobs of what the disk freed. | It removes only what a committed part covers or nothing names. |
| `describe` | Lists the tenant's tables, views and parts as the worker's engine sees them. | It changes nothing. |
| `share` | Hands the disk to shared writers once the tenant's exclusive writer has stopped, so operations run again. | On a shared disk it changes nothing. |

| Outcome | Meaning | What to do |
| --- | --- | --- |
| `Committed` | The work is durable. | Go on. |
| `Duplicate` | An insert found every part of its batch committed. | Go on: an earlier attempt landed. |
| `Fenced` | An exclusive writer owns the disk or took it during the operation, or the key was revoked or ran out. Nothing committed. | After an exclusive writer, call `share` once it has stopped and send the operation again. After a key, send it again with a fresh one. |
| `SchemaChanged` | The table's definition changed after the worker loaded it. Nothing committed. | Send it again. |
| `ClaimLost` | A merge found a source gone, covered, or held by another merge. Nothing committed. | Plan again. |
| `Refused` | The request asks for something an operation does not do. The message says what. | Fix the request, or use a stock writer. |
| `Err` | The worker failed, died, or passed its deadline. The work may or may not have committed. | Send it again: every operation is safe to repeat. |

An insert through a view may commit the table's part and die before the view's. Sent again under its token, it commits the view's part alone.

An insert parses and writes its batch on one thread unless the writer's settings give it more (`max_threads`, `max_insert_threads`, `max_parsing_threads`), so a batch that makes several parts numbers them in the order of its rows. A stock server writes a batch's blocks on several threads and numbers them as they finish, and an engine that keeps a key's last row (`ReplacingMergeTree` without a version, `anyLast`) then answers by that order.

## Reports and metrics

Give the pool an observer with `Pool::with_observer`, and it hears of every operation once, as the operation ends, however it ends. Each report (`libch::observe::Report`) holds:

| Field | What it holds |
| --- | --- |
| `kind`, `store`, `tenant`, `table` | The operation, and whose it was. |
| `ended` | One of the outcomes above, or why the call failed: `start_failed`, `closed`, `deadline`, `exited`, `protocol`, `exception` with ClickHouse's code, or `cancelled` when the caller dropped the call. |
| `elapsed`, `queued` | The time from the call to its end, and the part of it spent waiting for a turn. |
| `waiting_worker` | Whether a worker started ahead served the operation. One that started its own paid for the engine's start. |
| `usage` | What the worker counted, when it answered: CPU, memory and threads; InodeDB calls by kind, the time in them and the calls retried; and S3 requests, the time in them, their bytes and the requests S3 throttled. |
| `work` | The batch's bytes, rows inserted, parts committed with their rows and bytes, parts merged, merges planned, and parts and blobs removed. |

The observer runs on the operation's task before the caller gets the result, so it returns quickly; a service that ships reports elsewhere queues them. A tenant's reports sum to its usage. `OpWriter::observed` gives one writer an observer of its own.

The `metrics` feature adds `libch::metrics::Metrics`, an observer that records each report through the [`metrics`](https://docs.rs/metrics) crate's facade. Install the recorder you want, such as `metrics-exporter-prometheus`, give the pool a `Metrics`, and publish the pool's and each key cache's figures on an interval with `record_pool` and `record_keys`. Labels name an operation's kind, its ending and its store, and never its tenant. The module's documentation lists every metric. These answer most questions:

- `libch_operations_total` by `outcome`: `deadline` and `exited` point at workers or the store, and `fenced` at exclusive writers or keys.
- `libch_operation_queued_seconds`: a growing wait means the pool's `concurrency`, or the store behind it, sets the pace.
- `libch_inodedb_seconds` and `libch_s3_seconds` beside `libch_operation_duration_seconds`: how much of an operation's time the store and S3 take. A worker's calls on several threads each count, so a sum can pass the operation's own time.
- `libch_inodedb_retries_total` and `libch_s3_throttled_total`: the store slow or unavailable, and S3 asking for fewer requests.
- `libch_pool_unpooled_operations_total`: operations that found no worker waiting. Raise `PoolOptions::waiting`.
- `libch_worker_cpu_seconds` and `libch_inodedb_calls_total` by `kind`: what each operation costs.

## Compaction

The caller schedules. A recipe that works:

1. Count the batches each tenant takes. Every few batches, call `Catalog::crowded_tables(threshold)`, which costs one listing a table and no ClickHouse process. `Catalog::crowded_partitions` counts the same parts with no S3 credentials and names tables by UUID, so a scheduler can learn from it which tenants to compact, and leave `crowded_tables` to the job that holds the tenant's credentials.
2. For each crowded table, `plan`, then `merge` each candidate. A plan loads every part of its table, at about half a millisecond of CPU and three InodeDB calls a part: 71 ms at 100 parts, 273 ms at 500, 5 s at 10,000. A stock server pays the same for each part once, at boot, and then selects from memory; a plan pays on every call. So plan the tables the catalog names and keep them compacted.
3. After the grace period (`old_parts_lifetime`), `housekeep` each table that merged. Covered parts stay that long for queries that began before the merge.
4. When `Housekept::blobs_remain` is set, housekeep again: the call stopped with freed files still coming.

`plan` runs ClickHouse's selector under the settings a stock writer has. It merges a range of parts that holds about five times its largest part, and brings that bar down over an hour as the parts age, so it takes hundreds of small parts to a handful at once and leaves a few parts of like size for later. To bring a partition to one part sooner, give the writer `min_age_to_force_merge_seconds` in its settings (`<merge_tree>`): parts older than that merge whatever their sizes.

A killed merge holds its sources until its claims run out (`inodedb_claim_ttl_ms`); the next plan leaves them out, and a later one proposes them again. Housekeeping removes the temporary directory it left.

InodeDB holds a freed file's blobs back while any reader that started before the file was freed still holds its lease. A lease of a killed process lasts 30 seconds and a dead consumer's claim on freed files 60, so blobs freed around a kill go a minute or two later, on a later `housekeep`.

## Limits

- **Deadline.** `OpWriter::with_deadline`: the worker is killed when it passes. The outcome is an `Err`.
- **Memory.** `OpWriter::with_memory_limit`: an operation that would pass it fails with ClickHouse's `MEMORY_LIMIT_EXCEEDED` (code 241) before its commit.
- **Limits on a table's parts move to you.** A server delays or refuses an insert by the parts a table holds: `parts_to_delay_insert`, `parts_to_throw_insert`, `max_parts_in_total`, `inactive_parts_to_delay_insert`, `inactive_parts_to_throw_insert`, `max_avg_part_size_for_too_many_parts`, `dead_blobs_to_delay_insert` and `dead_blobs_to_throw_insert`. A worker loads no part, so none fires. Read the counts from `Catalog::crowded_tables` and hold a tenant back yourself.
- **Limits on the batch stay.** `max_partitions_per_insert_block`, constraints, `max_insert_block_size` and the format's own limits apply as on a server.
- **A part of more than 4,096 files commits in stages.** A part's files of up to 16 KiB travel in the commit that makes it, and the disk moves the largest to blobs until the commit fits InodeDB's limits. A part of up to 4,096 files makes one commit. A larger one, such as a wide part of thousands of columns, or of a `JSON` column that keeps 1,024 paths at ten files a path, commits its files in stages under its temporary directory, about 4,000 files a commit, and its last commit publishes the part: three commits for 10,000 files. A `housekeep` whose `temporary_directories_lifetime` is shorter than the gap between two of those commits removes the directory under the operation, which then ends with ClickHouse's `ABORTED` (code 236) and commits nothing; sent again, it writes a new part.
- **A table definition over 16 KiB costs the catalog a read from S3,** as does every definition of a tenant with `SmallFiles::Bucket`. The disk keeps a larger definition, as of a table of several hundred columns, in a blob. `Catalog::connect` reads it from the tenant's S3 location each time it lists the definition's database; a catalog made by `Catalog::new` has no S3 location and refuses the table.
- **One insert in flight for each table is cheapest.** Inserts into one table take block numbers from one counter, and concurrent ones retry on conflict. Gather a busy tenant's rows into its next batch.

## What goes to a stock exclusive writer

`Exclusive::run` boots a stock server on the tenant's disk as its only writer, runs statements and stops. Use it for:

- every DDL statement: `CREATE`, `ALTER`, `DROP`, `RENAME`;
- mutations (`ALTER ... UPDATE`, `ALTER ... DELETE`), lightweight updates and deletes, and partition commands;
- finishing a mutation that is pending: until it is done, `plan` and `merge` leave the parts it applies to alone;
- tables with patch parts.

A new path in a `JSON` column, or a new type in a `Dynamic` or `Variant` one, arrives with the insert that carries it: a part holds the paths and types of its own rows, and the table's definition stays as it is. Operations write and merge these columns as a server does.

An exclusive writer owns the disk from its start until you call `share`. Its start fences every running operation of the tenant, and each operation that starts while it owns the disk writes nothing and ends `Fenced`, so no operation interrupts a tenant's DDL or mutation. Once the writer has stopped, `share` hands the disk to shared writers, and operations run again:

```rust
Exclusive::run(&env, &tenant, &key, &["ALTER TABLE d.events ADD COLUMN source String"]).await?;
writer.share().await?;
```

- **Call `share` for a writer you have seen stop.** It replaces the owner whoever wrote it, which fences an exclusive writer that still runs.
- **A writer that died leaves the disk exclusive.** Its tenant's operations end `Fenced` until you call `share` or run the statements again and then call it.
- **`Catalog::owner` says which mode a disk is in.**
- **`plan`, `describe` and `share` answer without an outcome.** One that meets an exclusive owner or a refused key returns an `Err` whose message names `fenced`.
- **A stock shared writer takes the disk at its start.** `StockWriter` replaces an exclusive owner as every BigHouse shared writer does. Only workers wait for `share`.

## What a worker refuses

- A view that reads rows from the disk beside the rows it is fed: a join or `IN` over a table of the tenant. A worker loads no parts, so the view would find none.
- A view whose query names a table function or reads a dictionary. A worker provides neither, so no view reaches outside the tenant's disk.
- A table, or a view's target, that keeps no deduplication tokens (`non_replicated_deduplication_window = 0`), unless the writer was built with `at_least_once`.
- A table whose engine reaches outside the disk (`URL`, `S3`, `File`, `Kafka` and the like) fails the operations that reach it, and no other.

## The sandbox

`WorkerCommand::sandboxed` has each worker confine itself before it starts its engine, with Landlock and a seccomp filter. A sandboxed worker:

- reads the few system files an engine needs and the paths you add, writes under its own directory alone, and executes nothing;
- connects by TCP to the ports you name alone (the store's and S3's), listens on none, and opens no Unix socket;
- signals and traces no other process;
- starts threads and no process;
- makes none of the system calls that reach around these rules.

It needs Linux 6.12 (Landlock ABI 6). A worker asked for a sandbox on an older kernel fails where it starts. Entering the sandbox costs under a millisecond and needs no privilege, no user namespace and no helper program.

Landlock allows connections by port. Which hosts a worker reaches on those ports is for the network the pool runs in to say: give the pool's hosts an egress policy that names the store and S3.

`WorkerCommand::probe` starts a sandboxed worker that serves no request and reports what it could reach. Run it once where you deploy.

Serve tenants who do not trust each other from sandboxed workers. Without the sandbox, a worker that a bug in the engine let a tenant take over could do what its user can do: read other workers' files, or, in a forking pool, leave a process behind that reads the next request on the parent's pipe.

## What kills leave behind

A worker killed mid-operation commits nothing or everything, and the same request sent again finishes the work. What it can leave:

- **Blobs nothing names.** An insert killed after it uploaded a part's blobs and before its commit, a merge killed before its commit, and a merge that lost its claims or was fenced each leave what they uploaded in S3. Files of up to 16 KB stay in InodeDB and leave nothing, unless the tenant has `SmallFiles::Bucket`.
- **A temporary directory** in the table, from a merge killed before its commit, or from an insert killed between the stages of a part of more than 4,096 files. `housekeep` removes it after `temporary_directories_lifetime`, with the files its stages committed.
- **Claims** on a dead merge's sources, which run out.

`check::orphans` counts a tenant's blobs that neither a file nor a freed file names. No writer removes them; a sweep that deletes them must first see the tenant's tree and its free queue at one version, as BigHouse's plan for its orphan sweep describes, because a blob uploaded and not yet committed looks the same.

## Checking a tenant

`check::tenant` reads InodeDB and S3 and runs beside live writers: no two active parts intersect, block numbers are unique and at or below the counter, every part has its files, every blob a file names exists at its size, and InodeDB holds no file's bytes for a tenant with `SmallFiles::Bucket`. `check::stock_load` has a fresh stock exclusive writer load the disk and run `CHECK TABLE`; it fences other writers, so run it when they have stopped, and call `share` after it.
