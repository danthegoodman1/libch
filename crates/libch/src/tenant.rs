//! Where a tenant's disk lives.

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use inodedb::{Client, Grant};

use crate::Error;

/// The S3 prefix that holds a disk's blobs, and the credentials that reach it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Location {
    /// The service's URL without the bucket, as `http://127.0.0.1:11211` or `https://t3.storage.dev`.
    pub endpoint: String,
    pub bucket: String,
    /// The disk's key prefix inside the bucket, without a leading or trailing slash, in letters, digits and `-_.~/`,
    /// which a URL carries as they are. Empty, the disk has the whole bucket.
    pub prefix: String,
    /// The bucket's region, which is `auto` on Tigris. An empty one signs for `us-east-1`.
    pub region: String,
    pub url_style: UrlStyle,
    pub credentials: S3Credentials,
}

/// Where a request's URL names the bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UrlStyle {
    /// In its path, as `http://127.0.0.1:11211/bucket/key`.
    Path,
    /// In its host, as `https://bucket.t3.storage.dev/key`. The endpoint then names a domain, and the bucket's name
    /// is one DNS label: lowercase letters, digits and hyphens.
    VirtualHosted,
}

/// What signs a request to S3. Its `Debug` output shows none of it.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Credentials {
    pub access_key: String,
    pub secret_key: String,
    /// The token that comes with temporary credentials. Nothing renews them, so they outlast the operation or
    /// the server that holds them. An empty token is none.
    pub session_token: Option<String>,
}

impl S3Credentials {
    pub(crate) fn token(&self) -> Option<&str> {
        self.session_token.as_deref().filter(|token| !token.is_empty())
    }
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.token().is_some() { "S3Credentials(…, with a session token)" } else { "S3Credentials(…)" })
    }
}

impl S3Location {
    /// The endpoint a ClickHouse disk takes: the service, the bucket and the prefix, ending in a slash.
    pub fn disk_endpoint(&self) -> String {
        let service = self.endpoint.trim_end_matches('/');
        let bucket = match self.url_style {
            UrlStyle::Path => format!("{service}/{}", self.bucket),
            UrlStyle::VirtualHosted => {
                let (scheme, host) = service.split_at(service.find("://").map_or(0, |at| at + "://".len()));
                format!("{scheme}{}.{host}", self.bucket)
            }
        };
        format!("{bucket}/{}", self.key_prefix())
    }

    /// What every blob key of the disk starts with.
    pub fn key_prefix(&self) -> String {
        if self.prefix.is_empty() { String::new() } else { format!("{}/", self.prefix) }
    }
}

/// One tenant's disk: a directory in an InodeDB store, and an S3 prefix.
///
/// A key rooted at `root` sees the disk's `tree/`, `coord/` and `owner` at the top of its own tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// The InodeDB store's address, as `127.0.0.1:7170`.
    pub store: String,
    /// The tenant's directory in the store, as a key rooted above it names it.
    pub root: String,
    pub s3: S3Location,
    pub small_files: SmallFiles,
}

/// Where a tenant's writers put a file of up to 16 KiB. Larger files are always in the bucket.
///
/// The choice governs what is written from now on, so give every writer of a tenant the same one, from the
/// tenant's first write. A tenant that changes to [`SmallFiles::Bucket`] later keeps each file InodeDB already
/// holds until something rewrites it; [`check::inline_files`](crate::check::inline_files) lists them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmallFiles {
    /// In InodeDB. A small insert then makes few requests to S3 or none.
    InodeDb,
    /// In the bucket, so InodeDB holds none of the tenant's table contents or definitions: only names, sizes,
    /// times, blob keys and the coordination files. Each file of a part costs a request to S3.
    Bucket,
}

impl Tenant {
    /// The store's address as the Rust client takes it.
    pub fn store_url(&self) -> String {
        store_url(&self.store)
    }

    /// Connects to the tenant's store under `key`.
    pub async fn connect(&self, key: &str) -> Result<Client, Error> {
        Ok(Client::connect(self.store_url(), key).await?)
    }

    /// Mints a key rooted at the tenant's directory. `minter` holds an `admin` key rooted at or above it, and
    /// names the directory as `self.root`. A zero `ttl` lasts as long as the minter's key.
    pub async fn mint_key(&self, minter: &Client, grant: Grant, ttl: Duration) -> Result<String, Error> {
        Ok(minter.mint_key(self.root.as_bytes(), grant, ttl).await?)
    }
}

/// An InodeDB key, as `{id}.{secret}`. Clones share one allocation, and its `Debug` output shows the id alone.
///
/// A [`KeyCache`](crate::keys::KeyCache) makes room by revoking keys no handle refers to, so an operation that
/// holds its handle keeps its key.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TenantKey(Arc<str>);

impl TenantKey {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The part of the key that names it, which revocation takes and which is safe to log.
    pub fn id(&self) -> &str {
        self.0.split_once('.').map_or(&*self.0, |(id, _)| id)
    }

    /// How many handles share this key, this one among them.
    pub(crate) fn handles(&self) -> usize {
        Arc::strong_count(&self.0)
    }
}

impl Deref for TenantKey {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for TenantKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TenantKey({}.…)", self.id())
    }
}

impl From<&str> for TenantKey {
    fn from(key: &str) -> TenantKey {
        TenantKey(Arc::from(key))
    }
}

impl From<String> for TenantKey {
    fn from(key: String) -> TenantKey {
        TenantKey(Arc::from(key))
    }
}

impl From<&String> for TenantKey {
    fn from(key: &String) -> TenantKey {
        TenantKey(Arc::from(key.as_str()))
    }
}

impl From<&TenantKey> for TenantKey {
    fn from(key: &TenantKey) -> TenantKey {
        key.clone()
    }
}

/// A store's address as the Rust client takes it.
pub fn store_url(store: &str) -> String {
    if store.contains("://") { store.to_string() } else { format!("http://{store}") }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_endpoint_joins_service_bucket_and_prefix() {
        let s3 = S3Location {
            endpoint: "http://127.0.0.1:11211/".into(),
            bucket: "libch".into(),
            prefix: "tenants/t1".into(),
            region: "us-east-1".into(),
            url_style: UrlStyle::Path,
            credentials: S3Credentials { access_key: "a".into(), secret_key: "s".into(), session_token: None },
        };
        assert_eq!(s3.disk_endpoint(), "http://127.0.0.1:11211/libch/tenants/t1/");
        assert_eq!(s3.key_prefix(), "tenants/t1/");

        let hosted = S3Location { url_style: UrlStyle::VirtualHosted, ..s3.clone() };
        assert_eq!(hosted.disk_endpoint(), "http://libch.127.0.0.1:11211/tenants/t1/");
        for endpoint in ["https://t3.storage.dev", "https://t3.storage.dev/"] {
            assert_eq!(S3Location { endpoint: endpoint.into(), ..hosted.clone() }.disk_endpoint(), "https://libch.t3.storage.dev/tenants/t1/");
        }
        assert_eq!(hosted.key_prefix(), "tenants/t1/", "a blob's key is the same however its bucket is named");

        let whole = |s3: &S3Location| S3Location { prefix: String::new(), ..s3.clone() };
        assert_eq!(whole(&s3).disk_endpoint(), "http://127.0.0.1:11211/libch/");
        assert_eq!(whole(&hosted).disk_endpoint(), "http://libch.127.0.0.1:11211/");
        assert_eq!(whole(&s3).key_prefix(), "");
    }

    #[test]
    fn debug_output_hides_secrets() {
        let key = TenantKey::from("0000002a.c2VjcmV0");
        assert_eq!(key.id(), "0000002a");
        assert_eq!(&*key, "0000002a.c2VjcmV0");
        assert_eq!(format!("{key:?}"), "TenantKey(0000002a.…)");
        assert_eq!(TenantKey::from("bare").id(), "bare");
        assert_eq!((key.handles(), key.clone().handles()), (1, 2));

        let s3 = S3Location {
            endpoint: "http://127.0.0.1:11211".into(),
            bucket: "libch".into(),
            prefix: "tenants/t1".into(),
            region: "us-east-1".into(),
            url_style: UrlStyle::Path,
            credentials: S3Credentials { access_key: "AKID".into(), secret_key: "hunter2".into(), session_token: Some("hunter3".into()) },
        };
        let shown = format!("{:#?}", Tenant { store: "127.0.0.1:7170".into(), root: "tenants/t1".into(), s3, small_files: SmallFiles::Bucket });
        assert!(shown.contains("tenants/t1") && shown.contains("with a session token"), "{shown}");
        assert!(!["AKID", "hunter2", "hunter3"].iter().any(|secret| shown.contains(secret)), "{shown}");
    }

    #[test]
    fn store_url_adds_a_scheme_once() {
        assert_eq!(store_url("127.0.0.1:7170"), "http://127.0.0.1:7170");
        assert_eq!(store_url("http://127.0.0.1:7170"), "http://127.0.0.1:7170");
    }
}
