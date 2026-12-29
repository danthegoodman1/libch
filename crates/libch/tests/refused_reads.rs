//! S3 refuses the reads of a tenant whose temporary credentials have run out. That says nothing of the parts it
//! was asked for: no writer sets one aside as broken, and no reader answers without it.

use std::time::{Duration, Instant};

use bytes::Bytes;
use libch::disk::Value;
use libch::inodedb::Grant;
use libch::stock::{Blank, Exclusive, Fleet, StockEnv, StockWriter, StockWriterOptions};
use libch::worker::OpWriter;
use libch::writer::{Budget, Insert, TableName};
use libch::{Error, SmallFiles, Tenant, UrlStyle, Writer};
use libch_testkit::refusing::RefusingS3;
use libch_testkit::{Stack, TenantFixture, stack};

fn numbers() -> TableName {
    TableName::new("d", "numbers")
}

/// Commits batch `index` of ten rows, a part of its own, and returns the keys of the part's checksums.
async fn insert(writer: &OpWriter, fixture: &TenantFixture, index: u64) -> Vec<String> {
    let rows: String = (0..10).map(|row| format!("{{\"n\":{}}}\n", index * 10 + row)).collect();
    let token = format!("batch-{index}");
    let outcome = writer.insert(Insert { table: &numbers(), format: "JSONEachRow", token: &token, data: Bytes::from(rows) }).await.unwrap();
    assert!(outcome.is_committed(), "{outcome:?}");
    let catalog = fixture.catalog().await.unwrap();
    let table = catalog.table(&numbers()).await.unwrap().unwrap();
    let part = catalog.part_set(&table).await.unwrap().active.into_iter().max_by_key(|part| part.max_block).unwrap();
    let path = format!("tree/{}/{}/checksums.txt", table.data_path(), part.name());
    let file = catalog.client().read(path.as_str()).await.unwrap();
    let keys = Value::decode(&file.value, &path).unwrap().record(&path).unwrap().object_keys(&fixture.tenant.s3.key_prefix());
    assert_eq!(keys.len(), 1);
    keys
}

const COUNT: &str = "SELECT count() FROM d.numbers";

/// A tenant with three parts in `d.numbers`, and a proxy before its bucket that refuses what a test names.
struct Setup {
    fixture: TenantFixture,
    writer: OpWriter,
    /// The keys of each part's checksums.
    checksums: Vec<Vec<String>>,
    s3: RefusingS3,
    /// The tenant as reached through the proxy.
    through: Tenant,
}

impl Setup {
    /// `None` where the proxy cannot stand before the stack's service.
    async fn new(stack: &Stack) -> Option<Setup> {
        if !stack.s3_endpoint.starts_with("http://") || stack.s3_url_style != UrlStyle::Path {
            eprintln!("skipped: the proxy that refuses reads stands before a path-style service on plain HTTP");
            return None;
        }
        let fixture = TenantFixture::create_with(stack, SmallFiles::Bucket).await.unwrap();
        fixture
            .exclusively(&[
                "CREATE DATABASE d",
                "CREATE TABLE d.numbers (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS non_replicated_deduplication_window = 100",
            ])
            .await
            .unwrap();
        let writer = OpWriter::new(stack.worker_command(), &fixture.tenant, &fixture.key);
        let mut checksums = Vec::new();
        for index in 0..3 {
            checksums.push(insert(&writer, &fixture, index).await);
        }
        let s3 = RefusingS3::before(&stack.s3_endpoint).await;
        let mut through = fixture.tenant.clone();
        through.s3.endpoint = s3.endpoint.clone();
        Some(Setup { fixture, writer, checksums, s3, through })
    }

    fn refuse(&self, keys: &[String]) {
        self.s3.refuse(&self.through.s3.bucket, keys);
    }

    /// Every row is in the table, and no part was set aside.
    async fn assert_whole(&self, env: &StockEnv, rows: &str) {
        let writer = Exclusive::start(env, &self.fixture.tenant, &self.fixture.key).await.unwrap();
        assert_eq!(writer.execute(COUNT).await.unwrap().trim(), rows);
        assert_eq!(writer.execute("SELECT count() FROM system.detached_parts").await.unwrap().trim(), "0");
        writer.stop().await.unwrap();
    }
}

/// Fails unless S3's refusal is what kept the answer.
fn assert_refused(what: &str, answer: Result<String, Error>) {
    let error = answer.expect_err(&format!("{what} answered without a part it could not load")).to_string();
    assert!(error.contains("Access Denied"), "{what}: {error}");
}

#[tokio::test]
async fn a_server_that_attaches_through_refused_reads_fails_and_breaks_no_part() {
    let stack = stack().await;
    let env = stack.stock_env();
    let Some(setup) = Setup::new(stack).await else { return };
    let (fixture, through) = (&setup.fixture, &setup.through);
    let read_key = fixture.mint(Grant::Read, Duration::from_secs(600)).await.unwrap();

    setup.refuse(&setup.checksums[1]);
    let reader = async {
        let fleet = Fleet::assign(vec![Blank::boot(&env).await?], through, &read_key).await?;
        fleet.query(COUNT).await
    };
    assert_refused("a reader", reader.await);
    // A sandboxed worker reaches the services its stack names.
    let command = Stack { s3_endpoint: through.s3.endpoint.clone(), ..stack.clone() }.worker_command();
    let plan = OpWriter::new(command, through, &fixture.key).plan(&numbers(), &Budget::default()).await;
    assert_refused("a worker's plan", plan.map(|planned| format!("{planned:?}")));
    let shared = async { StockWriter::start(&env, through, &fixture.key, &StockWriterOptions::default()).await?.server().query(COUNT).await };
    assert_refused("a shared writer", shared.await);
    let exclusive = async { Exclusive::start(&env, through, &fixture.key).await?.execute(COUNT).await };
    assert_refused("an exclusive writer", exclusive.await);

    setup.assert_whole(&env, "30").await;
}

/// A shared writer looks for other writers' parts every second. One it is refused holds back those behind it.
#[tokio::test]
async fn a_refresh_through_refused_reads_adds_no_part_behind_the_refused_one() {
    let stack = stack().await;
    let env = stack.stock_env();
    let Some(setup) = Setup::new(stack).await else { return };
    let stock = StockWriter::start(&env, &setup.through, &setup.fixture.key, &StockWriterOptions::default()).await.unwrap();
    let count = async || stock.server().query(COUNT).await.unwrap().trim().to_string();
    assert_eq!(count().await, "30");

    setup.s3.refuse_everything();
    let missing = insert(&setup.writer, &setup.fixture, 3).await;
    insert(&setup.writer, &setup.fixture, 4).await;
    setup.refuse(&missing);
    // A load tries three times, so ten refusals take several refreshes.
    let (before, started) = (setup.s3.refusals(), Instant::now());
    while setup.s3.refusals() < before + 10 {
        assert_eq!(count().await, "30");
        assert!(started.elapsed() < Duration::from_secs(60), "the writer asks for the part it misses");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    setup.refuse(&[]);
    let started = Instant::now();
    while count().await != "50" {
        assert!(started.elapsed() < Duration::from_secs(60), "the writer finds both parts once S3 answers");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stock.stop().await.unwrap();
    setup.assert_whole(&env, "50").await;
}
