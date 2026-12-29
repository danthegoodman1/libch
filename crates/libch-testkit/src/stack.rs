//! Where the dev stack, the BigHouse checkout and the fork's build are.

use std::path::{Path, PathBuf};

use libch::inodedb::Client;
use libch::stock::StockEnv;
use libch::tenant::store_url;
use libch::worker::{Sandbox, WorkerCommand};
use libch::{Error, S3Credentials, S3Location, SmallFiles, UrlStyle};

/// The environment libch's tests run in. Every field has a default that matches `scripts/dev-up`,
/// `scripts/fork-setup` and a BigHouse checkout beside this repository; an environment variable overrides each.
#[derive(Clone, Debug)]
pub struct Stack {
    /// The BigHouse checkout, which holds the built InodeDB server. `BIGHOUSE_DIR`, default `../BigHouse` beside
    /// this repository.
    pub bighouse_dir: PathBuf,
    /// The worktree of the fork that carries the worker, `fork/ClickHouse` in this repository, unless
    /// `LIBCH_CLICKHOUSE` names a binary built elsewhere.
    pub fork_dir: Option<PathBuf>,
    /// The fork's binary, which serves as stock server and as worker. `LIBCH_CLICKHOUSE`, default
    /// `fork/build/programs/clickhouse` in this repository.
    pub clickhouse: PathBuf,
    /// The InodeDB store. `LIBCH_INODEDB_ENDPOINT`, default `127.0.0.1:7170`.
    pub inodedb_endpoint: String,
    /// The file holding the store's admin key. `LIBCH_INODEDB_ADMIN_KEY_FILE`, default in the dev directory.
    pub admin_key_file: PathBuf,
    /// The S3 service. `LIBCH_S3_ENDPOINT`, default `http://127.0.0.1:11211`.
    pub s3_endpoint: String,
    /// `LIBCH_S3_BUCKET`, default `libch`.
    pub s3_bucket: String,
    /// `LIBCH_S3_ACCESS_KEY` and `LIBCH_S3_SECRET_KEY`, default `libch` both, and `LIBCH_S3_SESSION_TOKEN` for
    /// temporary ones.
    pub s3_credentials: S3Credentials,
    /// `LIBCH_S3_REGION`, default `us-east-1`.
    pub s3_region: String,
    /// Virtual-hosted when `LIBCH_S3_VIRTUAL_HOSTED` is set.
    pub s3_url_style: UrlStyle,
    /// Where tenants keep small files. `LIBCH_BUCKET_ONLY` puts every file in the bucket, so the whole suite
    /// shows what operations do on such a tenant.
    pub small_files: SmallFiles,
    /// Where servers keep their directories. `LIBCH_WORK_DIR`, default `libch-work` in the system's temporary
    /// directory.
    pub work_dir: PathBuf,
    /// Whether [`Stack::worker_command`] sandboxes its workers. `LIBCH_SANDBOX`, off by default.
    pub sandbox: bool,
    /// Whether [`Stack::worker_command`]'s workers fork a child for each operation. `LIBCH_FORK`, off by default.
    pub forking: bool,
}

/// The certificates this process trusts in place of the system's, as for `scripts/strict-s3-up`.
fn certificates() -> Option<String> {
    std::env::var("SSL_CERT_FILE").ok()
}

/// Has a worker, which starts with an empty environment, trust what this process trusts.
fn trusting(command: WorkerCommand) -> WorkerCommand {
    match certificates() {
        Some(file) => command.env("SSL_CERT_FILE", file),
        None => command,
    }
}

impl Stack {
    pub fn from_env() -> Stack {
        let root = Stack::repo_root();
        let var = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        let switch = |name: &str| var(name).is_some_and(|value| value != "0");
        let bighouse_dir = var("BIGHOUSE_DIR").map(PathBuf::from).unwrap_or_else(|| root.join("../BigHouse"));
        let dev_dir = var("LIBCH_DEV_DIR").map(PathBuf::from).unwrap_or_else(|| root.join(".dev"));
        let clickhouse = var("LIBCH_CLICKHOUSE").map(PathBuf::from);
        Stack {
            fork_dir: clickhouse.is_none().then(|| root.join("fork/ClickHouse")),
            clickhouse: clickhouse.unwrap_or_else(|| root.join("fork/build/programs/clickhouse")),
            bighouse_dir,
            inodedb_endpoint: var("LIBCH_INODEDB_ENDPOINT").unwrap_or_else(|| "127.0.0.1:7170".into()),
            admin_key_file: var("LIBCH_INODEDB_ADMIN_KEY_FILE").map(PathBuf::from).unwrap_or_else(|| dev_dir.join("inodedb/admin.key")),
            s3_endpoint: var("LIBCH_S3_ENDPOINT").unwrap_or_else(|| "http://127.0.0.1:11211".into()),
            s3_bucket: var("LIBCH_S3_BUCKET").unwrap_or_else(|| "libch".into()),
            s3_credentials: S3Credentials {
                access_key: var("LIBCH_S3_ACCESS_KEY").unwrap_or_else(|| "libch".into()),
                secret_key: var("LIBCH_S3_SECRET_KEY").unwrap_or_else(|| "libch".into()),
                session_token: var("LIBCH_S3_SESSION_TOKEN"),
            },
            s3_region: var("LIBCH_S3_REGION").unwrap_or_else(|| "us-east-1".into()),
            s3_url_style: if switch("LIBCH_S3_VIRTUAL_HOSTED") { UrlStyle::VirtualHosted } else { UrlStyle::Path },
            small_files: if switch("LIBCH_BUCKET_ONLY") { SmallFiles::Bucket } else { SmallFiles::InodeDb },
            work_dir: var("LIBCH_WORK_DIR").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join("libch-work")),
            sandbox: switch("LIBCH_SANDBOX"),
            forking: switch("LIBCH_FORK"),
        }
    }

    /// This repository's root.
    pub fn repo_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    /// Where stock servers come from and keep their directories.
    pub fn stock_env(&self) -> StockEnv {
        StockEnv { clickhouse: self.clickhouse.clone(), work_dir: self.work_dir.clone() }
    }

    /// The worker inside the fork's binary, with its directories under the stack's work directory. Its engine
    /// logs warnings and errors. With `LIBCH_SANDBOX` set, every worker runs in the sandbox, so the whole suite
    /// shows what the sandbox lets an operation do; with `LIBCH_FORK` set, every worker serves its operations
    /// in children it forks.
    pub fn worker_command(&self) -> WorkerCommand {
        let command = WorkerCommand::clickhouse(&self.clickhouse).scratch(self.work_dir.join("workers"));
        let command = trusting(if self.forking { command.forking() } else { command });
        if self.sandbox { command.sandboxed(self.sandbox()) } else { command }
    }

    /// The worker in its sandbox, whatever `LIBCH_SANDBOX` says.
    pub fn sandboxed_worker_command(&self) -> WorkerCommand {
        trusting(WorkerCommand::clickhouse(&self.clickhouse).scratch(self.work_dir.join("workers"))).sandboxed(self.sandbox())
    }

    /// A sandbox that reaches the stack's InodeDB store and S3 service.
    pub fn sandbox(&self) -> Sandbox {
        let mut sandbox = Sandbox::reaching(&self.inodedb_endpoint, &self.s3_endpoint).expect("the stack's endpoints name their ports");
        sandbox.read_paths.extend(certificates().map(PathBuf::from));
        sandbox
    }

    /// The S3 location of a disk whose keys start with `prefix`.
    pub fn s3(&self, prefix: &str) -> S3Location {
        S3Location {
            endpoint: self.s3_endpoint.clone(),
            bucket: self.s3_bucket.clone(),
            prefix: prefix.to_string(),
            region: self.s3_region.clone(),
            url_style: self.s3_url_style,
            credentials: self.s3_credentials.clone(),
        }
    }

    pub fn admin_key(&self) -> std::io::Result<String> {
        Ok(std::fs::read_to_string(&self.admin_key_file)?.trim().to_string())
    }

    /// A client under the store's admin key, which is rooted at the store's top.
    pub async fn admin(&self) -> Result<Client, Error> {
        Ok(Client::connect(store_url(&self.inodedb_endpoint), self.admin_key()?).await?)
    }
}
