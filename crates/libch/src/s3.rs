//! The few S3 calls libch makes itself: checking that blobs exist, reading a spilled record, and clearing a
//! prefix.

use std::time::Duration;

use bytes::Bytes;
use reqwest::{Method, Response, StatusCode, redirect};
use rusty_s3::actions::ListObjectsV2;
use rusty_s3::{Bucket, S3Action};
use time::OffsetDateTime;
use url::Url;

use crate::tenant::{S3Credentials, UrlStyle};
use crate::{Error, S3Location, sigv4};

/// `rusty-s3` takes how long a presigned URL lasts. libch takes its URLs unsigned and signs in the headers.
const UNSIGNED: Duration = Duration::ZERO;

/// How many requests the catalog and the checks make at once.
pub(crate) const CONCURRENCY: usize = 32;

/// An object in a listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub key: String,
    pub size: u64,
}

/// A client for the bucket that holds a tenant's blobs. Keys are whole object keys, prefix included.
#[derive(Clone, Debug)]
pub struct S3Client {
    bucket: Bucket,
    credentials: S3Credentials,
    http: reqwest::Client,
}

impl S3Client {
    pub fn new(location: &S3Location) -> Result<S3Client, Error> {
        let endpoint = url::Url::parse(&location.endpoint).map_err(|error| Error::S3(format!("endpoint `{}`: {error}", location.endpoint)))?;
        let url_style = match location.url_style {
            UrlStyle::Path => rusty_s3::UrlStyle::Path,
            UrlStyle::VirtualHosted => rusty_s3::UrlStyle::VirtualHost,
        };
        let region = if location.region.is_empty() { "us-east-1" } else { &location.region };
        let bucket = Bucket::new(endpoint, url_style, location.bucket.clone(), region.to_string())
            .map_err(|error| Error::S3(format!("bucket `{}`: {error}", location.bucket)))?;
        let http = reqwest::Client::builder()
            // A redirect would carry the session token to a host the caller did not name.
            .redirect(redirect::Policy::none())
            // The system's certificates take a moment to read, so a client of a plain service leaves them.
            .tls_built_in_root_certs(bucket.base_url().scheme() == "https")
            .build()?;
        Ok(S3Client { bucket, credentials: location.credentials.clone(), http })
    }

    /// The key, unless a URL would name another object by it: a leading slash and the segments `.` and `..` move
    /// a URL's path.
    fn nameable(key: &str) -> Result<&str, Error> {
        let moves = key.starts_with('/') || key.split('/').any(|segment| matches!(segment, "." | ".."));
        if moves { Err(Error::S3(format!("no URL names the key `{key}`"))) } else { Ok(key) }
    }

    /// Signs a request as of now and sends it.
    async fn send(&self, method: Method, url: Url, body: Option<Bytes>) -> Result<Response, Error> {
        let signed = sigv4::headers(&method, &url, self.bucket.region(), &self.credentials, body.as_deref().unwrap_or_default(), OffsetDateTime::now_utc())?;
        let mut request = self.http.request(method, url).headers(signed);
        if let Some(body) = body {
            // An empty body goes out without a length unless one is set, and S3 requires it.
            request = request.header(reqwest::header::CONTENT_LENGTH, body.len()).body(body);
        }
        Ok(request.send().await?)
    }

    /// The object's size, or `None` when no such object exists.
    pub async fn size(&self, key: &str) -> Result<Option<u64>, Error> {
        let response = self.send(Method::HEAD, self.bucket.head_object(None, S3Client::nameable(key)?).sign(UNSIGNED), None).await?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(None),
            status if status.is_success() => {
                let size = response.headers().get(reqwest::header::CONTENT_LENGTH).and_then(|value| value.to_str().ok()).and_then(|value| value.parse().ok());
                size.map(Some).ok_or_else(|| Error::S3(format!("HEAD {key} answered without a length")))
            }
            _ => Err(refused(&format!("HEAD {key}"), response).await),
        }
    }

    /// The object's bytes, or `None` when no such object exists.
    pub async fn get(&self, key: &str) -> Result<Option<Bytes>, Error> {
        let response = self.send(Method::GET, self.bucket.get_object(None, S3Client::nameable(key)?).sign(UNSIGNED), None).await?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(None),
            status if status.is_success() => Ok(Some(response.bytes().await?)),
            _ => Err(refused(&format!("GET {key}"), response).await),
        }
    }

    pub async fn put(&self, key: &str, bytes: Bytes) -> Result<(), Error> {
        let response = self.send(Method::PUT, self.bucket.put_object(None, S3Client::nameable(key)?).sign(UNSIGNED), Some(bytes)).await?;
        if response.status().is_success() { Ok(()) } else { Err(refused(&format!("PUT {key}"), response).await) }
    }

    /// Deletes an object. Deleting one that is absent succeeds, as S3 has it.
    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        let response = self.send(Method::DELETE, self.bucket.delete_object(None, S3Client::nameable(key)?).sign(UNSIGNED), None).await?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(refused(&format!("DELETE {key}"), response).await)
        }
    }

    /// Every object whose key starts with `prefix`.
    pub async fn list(&self, prefix: &str) -> Result<Vec<Object>, Error> {
        let mut objects = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let mut action = self.bucket.list_objects_v2(None);
            action.with_prefix(prefix);
            if let Some(token) = &continuation {
                action.with_continuation_token(token.as_str());
            }
            let response = self.send(Method::GET, action.sign(UNSIGNED), None).await?;
            if !response.status().is_success() {
                return Err(refused(&format!("listing `{prefix}`"), response).await);
            }
            let text = response.text().await?;
            let page = ListObjectsV2::parse_response(&text).map_err(|error| Error::S3(format!("listing `{prefix}`: {error}")))?;
            // `rusty-s3` asks for keys in URL encoding, and hands them back as they came.
            let encoded = text.contains("<EncodingType>url</EncodingType>");
            let key = |key: String| if encoded { decode(&key) } else { key };
            objects.extend(page.contents.into_iter().map(|object| Object { key: key(object.key), size: object.size }));
            match page.next_continuation_token {
                Some(token) => continuation = Some(token),
                None => return Ok(objects),
            }
        }
    }

    /// Deletes every object whose key starts with `prefix`, and returns how many there were.
    pub async fn delete_prefix(&self, prefix: &str) -> Result<usize, Error> {
        let objects = self.list(prefix).await?;
        for object in &objects {
            self.delete(&object.key).await?;
        }
        Ok(objects.len())
    }
}

/// A key out of a listing's URL encoding, which S3 writes as a form's: `+` is a space, and `%2B` a plus.
fn decode(key: &str) -> String {
    let form = format!("key={key}");
    url::form_urlencoded::parse(form.as_bytes()).next().map(|(_, key)| key.into_owned()).unwrap_or_default()
}

/// The error for a request S3 refused: its status, and the code S3 gives, as `ExpiredToken`.
async fn refused(request: &str, response: Response) -> Error {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let code = body.split_once("<Code>").and_then(|(_, rest)| rest.split_once("</Code>")).map(|(code, _)| format!(" ({code})")).unwrap_or_default();
    Error::S3(format!("{request} answered {status}{code}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Url::join` would send each of these to another object, and the third to another host.
    #[test]
    fn a_key_no_url_names_is_refused_before_a_request() {
        for key in ["/report", "a/../report", "//host/report", "a/."] {
            assert!(S3Client::nameable(key).is_err(), "{key}");
        }
        for key in ["report", "a//b", "a/..b", "tenants/1/abc/def", ""] {
            assert_eq!(S3Client::nameable(key).unwrap(), key);
        }
    }
}
