//! A tenant reached with temporary credentials: an access key, a secret and a session token.
//!
//! These tests need an S3 service that checks session tokens, and they are ignored without one:
//!
//! ```sh
//! scripts/strict-s3-up
//! (. .dev/strict-s3/env && cargo test -p libch --test temporary_credentials -- --ignored)
//! ```
//!
//! The `LIBCH_S3_*` variables point them at any other service, such as a bucket on Tigris (README.md, section
//! Running the tests).

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

use libch::inodedb::Grant;
use libch::s3::S3Client;
use libch::stock::{Blank, Exclusive, Fleet, Server};
use libch::worker::OpWriter;
use libch::writer::Budget;
use libch::{S3Credentials, S3Location, SmallFiles, Tenant, UrlStyle, Writer};
use libch_testkit::ops::{assert_consistent, insert, short_grace};
use libch_testkit::schema::{EVENTS_SCHEMA, batch, daily, events};
use libch_testkit::{Stack, TenantFixture, stack};

/// The stack, when its credentials are temporary ones.
async fn temporary() -> &'static Stack {
    let stack = stack().await;
    assert!(stack.s3_credentials.session_token.is_some(), "LIBCH_S3_SESSION_TOKEN names no token");
    stack
}

/// What no log and no error shows.
fn secrets(tenant: &Tenant, key: &str) -> Vec<String> {
    let S3Credentials { secret_key, session_token, .. } = tenant.s3.credentials.clone();
    [Some(secret_key), session_token, Some(key.to_string())].into_iter().flatten().collect()
}

fn assert_hides(text: &str, secrets: &[String], what: &str) {
    assert!(!secrets.iter().any(|secret| text.contains(secret)), "{what} shows a secret");
}

/// Fails when anything a server logged shows a secret.
fn assert_logs_hide(server: &Server, secrets: &[String]) {
    let logs: Vec<_> = fs::read_dir(server.dir().join("log")).unwrap().map(|entry| entry.unwrap().path()).collect();
    let read = |path: &Path| String::from_utf8_lossy(&fs::read(path).unwrap()).into_owned();
    assert!(logs.iter().any(|log| read(log).contains("Trace")), "{} logs at its most talkative", server.name());
    for log in &logs {
        assert_hides(&read(log), secrets, &log.display().to_string());
    }
}

/// Has a server log everything it can.
async fn log_everything(server: &Server) {
    server.add_config("log.xml", "<clickhouse><logger><level>trace</level></logger></clickhouse>").await.unwrap();
}

#[tokio::test]
#[ignore = "needs an S3 service that checks session tokens"]
async fn a_tenant_is_written_compacted_and_read_with_temporary_credentials() {
    let stack = temporary().await;
    let fixture = TenantFixture::create_with(stack, SmallFiles::Bucket).await.unwrap();
    let secrets = secrets(&fixture.tenant, &fixture.key);

    let exclusive = Exclusive::start(&stack.stock_env(), &fixture.tenant, &fixture.key).await.unwrap();
    log_everything(exclusive.server()).await;
    for statement in EVENTS_SCHEMA {
        exclusive.execute(statement).await.unwrap();
    }
    assert_logs_hide(exclusive.server(), &secrets);
    let mode = fs::metadata(exclusive.server().dir()).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700, "the server's config holds the credentials, so its directory is this user's alone");
    exclusive.stop().await.unwrap();
    fixture.share().await.unwrap();

    let commands = [stack.worker_command(), stack.worker_command().forking(), stack.sandboxed_worker_command()];
    let mut sum = 0;
    for (index, command) in commands.iter().cycle().take(7).cloned().enumerate() {
        // The last batch is a large one, whose columns pass 16 KiB.
        let batch = batch(index as u64, if index == 6 { 200_000 } else { 1_000 });
        sum += batch.sum;
        let outcome = insert(&OpWriter::new(command, &fixture.tenant, &fixture.key), &batch).await.unwrap();
        assert!(outcome.is_committed(), "{outcome:?}");
    }
    let writer = OpWriter::new(stack.worker_command(), &fixture.tenant, &fixture.key).with_settings_xml(short_grace());
    for table in [events(), daily()] {
        let planned = writer.plan(&table, &Budget::default()).await.unwrap();
        assert!(!planned.is_empty(), "the small parts are worth a merge in {table}");
        for planned in planned {
            assert!(writer.merge(&table, &planned.candidate).await.unwrap().is_committed());
        }
    }
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    for table in [events(), daily()] {
        let housekept = writer.housekeep(&table).await.unwrap().committed().unwrap();
        assert!(!housekept.removed.is_empty(), "the merges' sources go from {table}");
    }
    assert_consistent(&fixture).await;

    // Readers go to the bucket with the same kind of credentials, or through a cache under a key that lasts.
    let read_key = fixture.mint(Grant::Read, Duration::from_secs(900)).await.unwrap();
    let mut readers = vec![fixture.tenant.clone()];
    readers.extend(cache(&fixture.tenant));
    for tenant in readers {
        let blank = Blank::boot(&stack.stock_env()).await.unwrap();
        log_everything(&blank).await;
        let fleet = Fleet::assign(vec![blank], &tenant, &read_key).await.unwrap();
        let answer = fleet.query("SELECT count(), sum(v) FROM d.events FORMAT TSV").await.unwrap();
        assert_eq!(answer.trim(), format!("206000\t{sum}"), "through {}", tenant.s3.endpoint);
        assert_eq!(fleet.query("SELECT sumMerge(total) FROM d.daily").await.unwrap().trim(), sum.to_string());
        assert_logs_hide(&fleet.servers()[0], &secrets);
        assert_logs_hide(&fleet.servers()[0], &self::secrets(&tenant, &read_key));
        fleet.stop().await.unwrap();
    }
}

/// The tenant as a reader behind a path-style cache has it, when `LIBCH_S3_CACHE_ENDPOINT` names one.
fn cache(tenant: &Tenant) -> Option<Tenant> {
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is unset"));
    let endpoint = std::env::var("LIBCH_S3_CACHE_ENDPOINT").ok()?;
    let credentials = S3Credentials { access_key: var("LIBCH_S3_CACHE_ACCESS_KEY"), secret_key: var("LIBCH_S3_CACHE_SECRET_KEY"), session_token: None };
    Some(Tenant { s3: S3Location { endpoint, url_style: UrlStyle::Path, credentials, ..tenant.s3.clone() }, ..tenant.clone() })
}

/// S3 refuses credentials that have run out as it refuses these. Every operation then fails at once, commits
/// nothing and says why, without the credentials.
#[tokio::test]
#[ignore = "needs an S3 service that checks session tokens"]
async fn refused_credentials_fail_an_operation_without_showing_them() {
    let stack = temporary().await;
    let fixture = TenantFixture::create_with(stack, SmallFiles::Bucket).await.unwrap();
    fixture.exclusively(&EVENTS_SCHEMA).await.unwrap();
    assert!(insert(&OpWriter::new(stack.worker_command(), &fixture.tenant, &fixture.key), &batch(0, 10)).await.unwrap().is_committed());

    let good = &fixture.tenant.s3.credentials;
    let altered = |secret: &str| secret.chars().rev().collect::<String>();
    for (what, credentials) in [
        ("no token", S3Credentials { session_token: None, ..good.clone() }),
        ("another token", S3Credentials { session_token: good.session_token.as_deref().map(altered), ..good.clone() }),
        ("another secret", S3Credentials { secret_key: altered(&good.secret_key), ..good.clone() }),
    ] {
        let mut tenant = fixture.tenant.clone();
        tenant.s3.credentials = credentials;
        let secrets = secrets(&tenant, &fixture.key);
        let shown = |error: libch::Error| {
            let shown = format!("{error}\n{error:?}");
            assert_hides(&shown, &secrets, what);
            shown
        };

        let began = Instant::now();
        let error = shown(insert(&OpWriter::new(stack.worker_command(), &tenant, &fixture.key), &batch(1, 10)).await.unwrap_err());
        assert!(began.elapsed() < Duration::from_secs(20), "{what}: the insert failed after {:?}: {error}", began.elapsed());

        let s3 = S3Client::new(&tenant.s3).unwrap();
        let key = format!("{}x", tenant.s3.key_prefix());
        for error in [s3.get(&key).await.unwrap_err(), s3.size(&key).await.unwrap_err(), s3.list(&key).await.unwrap_err()] {
            assert!(shown(error).contains("answered 40"), "{what}");
        }
        let blank = Blank::boot(&stack.stock_env()).await.unwrap();
        shown(Fleet::assign(vec![blank], &tenant, &fixture.key).await.map(drop).unwrap_err());
        shown(Exclusive::start(&stack.stock_env(), &tenant, &fixture.key).await.map(drop).unwrap_err());
        // That writer took the disk before it asked for a definition.
        fixture.share().await.unwrap();
    }

    let catalog = fixture.catalog().await.unwrap();
    let table = catalog.table(&events()).await.unwrap().unwrap();
    assert_eq!(catalog.rows(&table).await.unwrap(), 10, "the refused inserts committed nothing");
}
