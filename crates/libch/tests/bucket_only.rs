//! A tenant whose table contents stay out of InodeDB: every way of writing it leaves its files in the bucket,
//! every way of reading it finds them there, and compaction is scheduled from InodeDB alone.
//!
//! The tests run against any S3 service the `LIBCH_S3_*` variables name (README.md, section Running the tests),
//! with temporary credentials and virtual-hosted URLs too.

use std::time::Duration;

use bytes::Bytes;
use libch::catalog::{Catalog, CrowdedPartitions, PartitionParts};
use libch::check::{self, Violation};
use libch::disk::Value;
use libch::inodedb::{Client, Grant, Kind, List, Op};
use libch::s3::S3Client;
use libch::stock::{Blank, Exclusive, Fleet, StockWriter, StockWriterOptions};
use libch::worker::OpWriter;
use libch::writer::{Budget, Insert, TableName};
use libch::{SmallFiles, Writer};
use libch_testkit::ops::{assert_clean, short_grace};
use libch_testkit::{Reader, TenantFixture, stack};

/// What the rows of these tests say, which no name, size or time gives away.
const SECRET: &str = "zanzibar-quokka";

/// A table with each kind of file that repeats its rows' values: the columns, the primary key, a skip index,
/// column statistics, a projection, and a materialized view's target. A TTL and a default add their own.
const SCHEMA: [&str; 4] = [
    "CREATE DATABASE d",
    "CREATE TABLE d.notes (id UInt64, day Date, body String, extra Nullable(String), code LowCardinality(String) DEFAULT concat('code-', body), \
     INDEX by_body body TYPE set(100) GRANULARITY 1, PROJECTION by_body (SELECT body, count() GROUP BY body)) \
     ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY (body, id) TTL day + INTERVAL 100 YEAR \
     SETTINGS non_replicated_deduplication_window = 1000, lightweight_mutation_projection_mode = 'rebuild'",
    "CREATE TABLE d.bodies (body String, total AggregateFunction(count)) ENGINE = AggregatingMergeTree ORDER BY body \
     SETTINGS non_replicated_deduplication_window = 1000",
    "CREATE MATERIALIZED VIEW d.bodies_mv TO d.bodies AS SELECT body, countState() AS total FROM d.notes GROUP BY body",
];

fn notes() -> TableName {
    TableName::new("d", "notes")
}

fn bodies() -> TableName {
    TableName::new("d", "bodies")
}

/// Batch number `index`, of ten rows: a part of its own in `d.notes` and, through the view, in `d.bodies`.
fn batch(index: u64) -> Bytes {
    let row = |row: u64| format!("{{\"id\":{},\"day\":\"2026-12-01\",\"body\":\"{SECRET}-{index}\",\"extra\":\"{SECRET}\"}}\n", index * 10 + row);
    (0..10).map(row).collect::<String>().into()
}

async fn insert(writer: &impl Writer, index: u64) {
    let token = format!("batch-{index}");
    let outcome = writer.insert(Insert { table: &notes(), format: "JSONEachRow", token: &token, data: batch(index) }).await.unwrap();
    assert!(outcome.is_committed(), "{outcome:?}");
}

/// What stands for the path of a file in InodeDB's free queue, which has none.
const FREED: &str = "a freed file";

/// Every value InodeDB holds under a tenant's directory, with its path: coordination files' and freed files' too.
async fn values(client: &Client) -> Vec<(String, Bytes)> {
    let mut found = Vec::new();
    let mut directories = vec![String::new()];
    while let Some(directory) = directories.pop() {
        for entry in client.list_with(&directory, &List { values: true, ..List::default() }).await.unwrap().entries {
            let path = format!("{directory}/{}", entry.name_lossy()).trim_start_matches('/').to_string();
            if entry.kind == Kind::Dir {
                directories.push(path);
            } else {
                found.extend(entry.value.map(|value| (path, value)));
            }
        }
    }
    let mut after = None;
    loop {
        let page = client.list_freed(after.as_deref(), 1_000).await.unwrap();
        found.extend(page.entries.into_iter().filter_map(|entry| Some((FREED.to_string(), entry.value?))));
        match page.next {
            Some(next) => after = Some(next),
            None => return found,
        }
    }
}

/// The paths whose InodeDB value holds `text`.
async fn values_holding(client: &Client, text: &str) -> Vec<String> {
    let holds = |value: &[u8]| value.windows(text.len()).any(|window| window == text.as_bytes());
    values(client).await.into_iter().filter(|(_, value)| holds(value)).map(|(path, _)| path).collect()
}

/// Fails when InodeDB holds a file's bytes, or the rows' text anywhere.
async fn assert_store_holds_no_contents(fixture: &TenantFixture, after: &str) {
    let inline = check::inline_files(&fixture.catalog().await.unwrap()).await.unwrap();
    assert!(inline.is_empty(), "after {after}, InodeDB holds the bytes of {inline:?}");
    let holding = values_holding(&fixture.client().await.unwrap(), SECRET).await;
    assert!(holding.is_empty(), "after {after}, InodeDB holds the rows' text in {holding:?}");
}

fn worker(fixture: &TenantFixture, command: libch::worker::WorkerCommand) -> OpWriter {
    OpWriter::new(command, &fixture.tenant, &fixture.key)
}

#[tokio::test]
async fn no_way_of_writing_leaves_contents_in_the_store() {
    let stack = stack().await;
    let env = stack.stock_env();
    let fixture = TenantFixture::create_with(stack, SmallFiles::Bucket).await.unwrap();
    let clean = |after: &'static str| assert_store_holds_no_contents(&fixture, after);

    fixture.exclusively(&SCHEMA).await.unwrap();
    clean("DDL").await;

    // Workers of each kind: one for the call, one that forks, and one in its sandbox.
    for index in 0..2 {
        insert(&worker(&fixture, stack.worker_command()), index).await;
        insert(&worker(&fixture, stack.worker_command().forking()), index + 2).await;
        insert(&worker(&fixture, stack.sandboxed_worker_command()), index + 4).await;
    }
    // A settings document may add to the tenant's disk, and cannot lift what the tenant asked for.
    let lifted = "<storage_configuration><disks><bighouse><inodedb_inline_file_max_bytes><![CDATA[16384]]></inodedb_inline_file_max_bytes>\
         </bighouse></disks></storage_configuration>";
    insert(&worker(&fixture, stack.worker_command()).with_settings_xml(lifted), 6).await;
    clean("a worker's inserts").await;

    let writer = worker(&fixture, stack.worker_command()).with_settings_xml(short_grace());
    let mut sources = Vec::new();
    for table in [notes(), bodies()] {
        let planned = writer.plan(&table, &Budget::default()).await.unwrap();
        assert!(!planned.is_empty(), "seven small parts are worth a merge in {table}");
        for merge in &planned {
            assert!(writer.merge(&table, &merge.candidate).await.unwrap().is_committed());
        }
        sources.push((table, planned.iter().map(|merge| merge.candidate.sources.len()).sum::<usize>()));
    }
    clean("a worker's merges").await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    for (table, sources) in sources {
        let removed = writer.housekeep(&table).await.unwrap().committed().unwrap().removed;
        assert_eq!(removed.len(), sources, "the merge's sources go from {table}");
    }
    clean("a worker's housekeeping").await;

    let stock = StockWriter::start(&env, &fixture.tenant, &fixture.key, &StockWriterOptions::default()).await.unwrap();
    for index in 7..12 {
        insert(&stock, index).await;
    }
    let planned = stock.plan(&notes(), &Budget::default()).await.unwrap();
    assert!(!planned.is_empty());
    for planned in planned {
        assert!(stock.merge(&notes(), &planned.candidate).await.unwrap().is_committed());
    }
    stock.stop().await.unwrap();
    clean("a stock shared writer's insert and merge").await;

    // The files a mutation leaves alone are linked or copied into the part it writes.
    let exclusive = Exclusive::start(&env, &fixture.tenant, &fixture.key).await.unwrap();
    for (statement, what) in [
        ("ALTER TABLE d.notes UPDATE extra = concat(extra, '-changed') WHERE id < 5 SETTINGS mutations_sync = 2", "a mutation"),
        ("DELETE FROM d.notes WHERE id = 7", "a lightweight delete"),
        ("ALTER TABLE d.notes ADD COLUMN also String DEFAULT body SETTINGS mutations_sync = 2", "a new column"),
        ("ALTER TABLE d.notes MATERIALIZE COLUMN also SETTINGS mutations_sync = 2", "the column written"),
        ("ALTER TABLE d.notes MODIFY COLUMN extra String DEFAULT '' SETTINGS mutations_sync = 2", "a column's new type"),
        ("ALTER TABLE d.notes ADD STATISTICS body TYPE uniq, countmin SETTINGS mutations_sync = 2, allow_experimental_statistics = 1", "statistics"),
        ("ALTER TABLE d.notes MATERIALIZE STATISTICS body SETTINGS mutations_sync = 2, allow_experimental_statistics = 1", "statistics written"),
        ("CREATE TABLE d.copied AS d.notes", "a table made as another"),
        ("ALTER TABLE d.copied ATTACH PARTITION 202612 FROM d.notes", "parts attached from another table"),
        ("ALTER TABLE d.copied DETACH PARTITION 202612", "a detached partition"),
        ("ALTER TABLE d.copied ATTACH PARTITION 202612", "a partition attached again"),
        ("INSERT INTO d.notes (id, day, body) SELECT id + 1000, day, body FROM d.notes SETTINGS async_insert = 0", "an insert from a query"),
        ("OPTIMIZE TABLE d.notes FINAL", "a merge of everything"),
        ("RENAME TABLE d.copied TO d.renamed", "a rename"),
        ("DROP TABLE d.renamed SYNC", "a drop"),
    ] {
        exclusive.execute(statement).await.unwrap_or_else(|error| panic!("{what}: {error}"));
        clean(what).await;
    }
    exclusive.stop().await.unwrap();
    fixture.share().await.unwrap();

    insert(&worker(&fixture, stack.worker_command()), 12).await;
    clean("an insert after all that").await;
    let reader = Reader::open(stack, &fixture).await.unwrap();
    // A hundred and twenty rows from twelve batches, less the deleted one, twice, and ten more.
    assert_eq!(reader.number(&format!("SELECT count() FROM d.notes WHERE startsWith(body, '{SECRET}')")).await.unwrap(), 119 * 2 + 10);
    assert_eq!(reader.number("SELECT count() FROM d.notes WHERE also = body").await.unwrap(), 119 * 2 + 10);
    assert_eq!(reader.number("SELECT countMerge(total) FROM d.bodies").await.unwrap(), 120 + 119 + 10);
    reader.close().await.unwrap();
    assert_clean(&fixture).await;
}

/// The search above finds what it looks for: a tenant that lets InodeDB keep small files leaves the rows' text
/// there, and the same check reports it.
#[tokio::test]
async fn a_tenant_with_small_files_in_the_store_leaves_contents_there() {
    let stack = stack().await;
    let fixture = TenantFixture::create_with(stack, SmallFiles::InodeDb).await.unwrap();
    fixture.exclusively(&SCHEMA).await.unwrap();
    insert(&worker(&fixture, stack.worker_command()), 0).await;

    let holding = values_holding(&fixture.client().await.unwrap(), SECRET).await;
    assert!(holding.iter().any(|path| path.contains("202612_1_1_0/")), "the part's files hold the rows: {holding:?}");
    let catalog = fixture.catalog().await.unwrap();
    let inline = check::inline_files(&catalog).await.unwrap();
    assert!(holding.iter().filter(|path| *path != FREED).all(|path| inline.paths.contains(path)), "{holding:?} are among {inline:?}");

    assert!(check::tenant(&fixture.tenant, &fixture.key).await.unwrap().is_clean(), "which is what this tenant asked for");
    let strict = libch::Tenant { small_files: SmallFiles::Bucket, ..fixture.tenant.clone() };
    let report = check::tenant(&strict, &fixture.key).await.unwrap();
    let reported: Vec<&str> =
        report.violations.iter().filter_map(|violation| if let Violation::InlineFile { path } = violation { Some(path.as_str()) } else { None }).collect();
    assert_eq!(reported, inline.paths, "{report}");

    // A removed file's bytes wait in the free queue, which the check reads too.
    let removed = holding.iter().find(|path| path.contains("202612_1_1_0/")).unwrap();
    fixture.client().await.unwrap().commit([Op::unlink(removed.as_str())]).await.unwrap();
    let left = check::inline_files(&catalog).await.unwrap();
    assert_eq!((left.paths.len(), left.freed), (inline.paths.len() - 1, inline.freed + 1));
    assert!(!left.paths.contains(removed));
}

#[tokio::test]
async fn the_catalog_reads_a_bucket_only_tenant() {
    let stack = stack().await;
    let fixture = TenantFixture::create_with(stack, SmallFiles::Bucket).await.unwrap();
    fixture.exclusively(&SCHEMA).await.unwrap();
    let writer = worker(&fixture, stack.worker_command());
    for index in 0..6 {
        insert(&writer, index).await;
    }

    let catalog = fixture.catalog().await.unwrap();
    let names: Vec<String> = catalog.all_tables().await.unwrap().iter().map(|table| table.name.to_string()).collect();
    assert_eq!(names, ["d.bodies", "d.bodies_mv", "d.notes"]);
    let table = catalog.table(&notes()).await.unwrap().unwrap();
    assert!(table.definition.contains("PROJECTION by_body") && table.is_merge_tree());
    assert_eq!(catalog.rows(&table).await.unwrap(), 60, "each part's count comes from the bucket");

    // Under a read key and with no S3 location, as a scheduler that serves every tenant has it.
    let read_key = fixture.mint(Grant::Read, Duration::from_secs(600)).await.unwrap();
    let store_alone = Catalog::new(fixture.tenant.connect(&read_key).await.unwrap());
    let error = store_alone.crowded_tables(5).await.unwrap_err();
    assert!(error.to_string().contains("no S3 location"), "{error}");
    assert!(store_alone.rows(&table).await.is_err());
    assert_eq!(store_alone.part_set(&table).await.unwrap().active.len(), 6);

    // A read key and the credentials are enough to check the disk.
    let report = check::tenant(&fixture.tenant, &read_key).await.unwrap();
    assert!(report.is_clean() && report.files > 0, "{report}");

    let mut crowded = store_alone.crowded_partitions(5).await.unwrap();
    crowded.sort_by(|a, b| a.partitions[0].partition_id.cmp(&b.partitions[0].partition_id));
    let target = catalog.table(&bodies()).await.unwrap().unwrap();
    let six = |partition: &str| vec![PartitionParts { partition_id: partition.into(), active: 6 }];
    assert_eq!(
        crowded,
        [
            CrowdedPartitions { table_uuid: table.uuid.clone(), partitions: six("202612") },
            CrowdedPartitions { table_uuid: target.uuid, partitions: six("all") }
        ]
    );
    assert!(store_alone.crowded_partitions(6).await.unwrap().is_empty());

    // The job that holds the credentials finds the same work, and once it is done the scheduler sees none.
    for crowded in catalog.crowded_tables(5).await.unwrap() {
        for planned in writer.plan(&crowded.table.name, &Budget::default()).await.unwrap() {
            assert!(writer.merge(&crowded.table.name, &planned.candidate).await.unwrap().is_committed());
        }
    }
    assert!(store_alone.crowded_partitions(5).await.unwrap().is_empty(), "the merged parts' sources are covered");

    // A count whose object S3 holds cut short is an error, and never a smaller count.
    let part = catalog.part_set(&table).await.unwrap().active[0].name();
    let path = format!("tree/{}/{part}/count.txt", table.data_path());
    let value = Value::decode(&catalog.client().read(path.as_str()).await.unwrap().value, &path).unwrap();
    let key = &value.record(&path).unwrap().object_keys(&fixture.tenant.s3.key_prefix())[0];
    S3Client::new(&fixture.tenant.s3).unwrap().put(key, Bytes::from_static(b"6")).await.unwrap();
    let error = catalog.rows(&table).await.unwrap_err();
    assert!(error.to_string().contains("S3 holds 1"), "{error}");
}

/// A tenant with a bucket of its own can do without a prefix.
#[tokio::test]
async fn a_tenant_without_a_prefix_has_the_whole_bucket() {
    let stack = stack().await;
    let fixture = TenantFixture::create_with(stack, SmallFiles::Bucket).await.unwrap();
    // The fixture keeps its prefix, because it ends by deleting every object under it, and this bucket holds other
    // tests' tenants. This test deletes what it wrote by name.
    let mut tenant = fixture.tenant.clone();
    tenant.s3.prefix.clear();
    Exclusive::run(&stack.stock_env(), &tenant, &fixture.key, &SCHEMA).await.unwrap();
    let writer = OpWriter::new(stack.worker_command(), &tenant, &fixture.key);
    writer.share().await.unwrap();
    for index in 0..6 {
        insert(&writer, index).await;
    }
    let planned = writer.plan(&notes(), &Budget::default()).await.unwrap();
    assert!(writer.merge(&notes(), &planned[0].candidate).await.unwrap().is_committed());

    let catalog = Catalog::connect(&tenant, &fixture.key).await.unwrap();
    let table = catalog.table(&notes()).await.unwrap().unwrap();
    assert_eq!(catalog.rows(&table).await.unwrap(), 60);
    let report = check::tenant(&tenant, &fixture.key).await.unwrap();
    assert!(report.is_clean() && report.files > 0, "{report}");
    assert!(S3Client::new(&tenant.s3).unwrap().list(&fixture.tenant.s3.key_prefix()).await.unwrap().is_empty(), "nothing went under a prefix");

    let read_key = fixture.mint(Grant::Read, Duration::from_secs(600)).await.unwrap();
    let fleet = Fleet::assign(vec![Blank::boot(&stack.stock_env()).await.unwrap()], &tenant, &read_key).await.unwrap();
    assert_eq!(fleet.query("SELECT count() FROM d.notes").await.unwrap().trim(), "60");
    fleet.stop().await.unwrap();

    let s3 = S3Client::new(&tenant.s3).unwrap();
    for (path, value) in values(&fixture.client().await.unwrap()).await {
        // A coordination file's value is in a format of its own, and names no blob.
        let Some(record) = Value::decode(&value, &path).ok().and_then(|value| value.record(&path).ok()) else { continue };
        for key in record.object_keys("") {
            s3.delete(&key).await.unwrap();
        }
    }
}
