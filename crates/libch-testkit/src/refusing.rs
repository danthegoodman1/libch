//! An S3 service that refuses some objects: a proxy that stands before the stack's service and answers for the
//! objects a test names as S3 does once credentials have run out.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const REFUSAL: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";

enum Refused {
    /// These paths, as `/bucket/key`.
    Paths(HashSet<String>),
    Everything,
}

struct State {
    refused: Mutex<Refused>,
    refusals: AtomicU64,
}

/// A proxy before an S3 service that takes plain HTTP and path-style URLs. Dropping it stops it.
pub struct RefusingS3 {
    /// The proxy's URL, to give a tenant as its S3 endpoint.
    pub endpoint: String,
    state: Arc<State>,
    accepting: JoinHandle<()>,
}

impl RefusingS3 {
    /// Starts a proxy before the service at `upstream`, as `http://127.0.0.1:11211`. It refuses nothing yet.
    pub async fn before(upstream: &str) -> RefusingS3 {
        let upstream = upstream.strip_prefix("http://").expect("a service that takes plain HTTP").trim_end_matches('/').to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port for the proxy");
        let endpoint = format!("http://{}", listener.local_addr().expect("the proxy's address"));
        let state = Arc::new(State { refused: Mutex::new(Refused::Paths(HashSet::new())), refusals: AtomicU64::new(0) });
        let shared = state.clone();
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(connection(client, upstream.clone(), shared.clone()));
            }
        });
        RefusingS3 { endpoint, state, accepting }
    }

    /// Refuses requests for these objects of `bucket`, and no others.
    pub fn refuse(&self, bucket: &str, keys: &[String]) {
        *self.state.refused.lock().unwrap() = Refused::Paths(keys.iter().map(|key| format!("/{bucket}/{key}")).collect());
    }

    pub fn refuse_everything(&self) {
        *self.state.refused.lock().unwrap() = Refused::Everything;
    }

    /// The requests refused since the proxy started.
    pub fn refusals(&self) -> u64 {
        self.state.refusals.load(Ordering::SeqCst)
    }
}

impl Drop for RefusingS3 {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

/// Serves one request, refused or passed on, and closes the connection, so every request comes on its own.
async fn connection(mut client: TcpStream, upstream: String, state: Arc<State>) -> std::io::Result<()> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(client.read_u8().await?);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let path = head.split(' ').nth(1).unwrap_or_default().split('?').next().unwrap_or_default();
    let refused = match &*state.refused.lock().unwrap() {
        Refused::Paths(paths) => paths.contains(path),
        Refused::Everything => true,
    };
    if refused {
        state.refusals.fetch_add(1, Ordering::SeqCst);
        // The answer to a HEAD has no body.
        let body = if head.starts_with("HEAD ") { "" } else { REFUSAL };
        let length = REFUSAL.len();
        let answer = format!("HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}");
        return client.write_all(answer.as_bytes()).await;
    }
    let kept: String =
        head.trim_end().split("\r\n").filter(|line| !line.to_ascii_lowercase().starts_with("connection:")).map(|line| format!("{line}\r\n")).collect();
    let mut service = TcpStream::connect(upstream).await?;
    service.write_all(format!("{kept}Connection: close\r\n\r\n").as_bytes()).await?;
    copy_bidirectional(&mut client, &mut service).await.map(drop)
}
