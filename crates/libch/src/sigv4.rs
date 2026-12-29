//! AWS Signature Version 4, carried in a request's headers.
//!
//! A presigned URL would do the same work, and would put the session token and the signature where errors,
//! proxies and access logs print them.

use hmac::{Hmac, Mac};
use reqwest::Method;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use time::macros::format_description;
use url::Url;

use crate::Error;
use crate::tenant::S3Credentials;

/// The headers that sign an S3 request made at `at`.
pub(crate) fn headers(method: &Method, url: &Url, region: &str, credentials: &S3Credentials, body: &[u8], at: OffsetDateTime) -> Result<HeaderMap, Error> {
    let at = at.to_offset(time::UtcOffset::UTC);
    let day = at.format(format_description!("[year][month][day]")).expect("a date formats");
    let time = at.format(format_description!("[year][month][day]T[hour][minute][second]Z")).expect("a time formats");
    let payload = hex(&Sha256::digest(body));

    // In the order of their names, as the signature takes them.
    let mut signed = vec![("host", host(url)), ("x-amz-content-sha256", payload.clone()), ("x-amz-date", time.clone())];
    if let Some(token) = credentials.token() {
        signed.push(("x-amz-security-token", token.to_string()));
    }
    let names = signed.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(";");
    let lines: String = signed.iter().map(|(name, value)| format!("{name}:{value}\n")).collect();
    let request = format!("{method}\n{}\n{}\n{lines}\n{names}\n{payload}", url.path(), canonical_query(url));

    let scope = format!("{day}/{region}/s3/aws4_request");
    let to_sign = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{}", hex(&Sha256::digest(request.as_bytes())));
    let mut key = hmac(format!("AWS4{}", credentials.secret_key).as_bytes(), day.as_bytes());
    for part in [region, "s3", "aws4_request"] {
        key = hmac(&key, part.as_bytes());
    }
    let signature = hex(&hmac(&key, to_sign.as_bytes()));
    let authorization = format!("AWS4-HMAC-SHA256 Credential={}/{scope},SignedHeaders={names},Signature={signature}", credentials.access_key);

    let mut headers = HeaderMap::new();
    // The HTTP client writes `host` itself, from the same URL.
    for (name, value) in signed.into_iter().skip(1) {
        headers.insert(HeaderName::from_static(name), sensitive(&value)?);
    }
    headers.insert(AUTHORIZATION, sensitive(&authorization)?);
    Ok(headers)
}

/// A header value the HTTP client leaves out of its own logs.
fn sensitive(value: &str) -> Result<HeaderValue, Error> {
    let mut value = HeaderValue::from_str(value)
        .map_err(|_| Error::S3("the access key or the session token holds a character no header carries, such as a line break".into()))?;
    value.set_sensitive(true);
    Ok(value)
}

/// The host as the HTTP client names it: with its port, unless that is the scheme's own.
fn host(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    url.port().map_or_else(|| host.to_string(), |port| format!("{host}:{port}"))
}

fn canonical_query(url: &Url) -> String {
    let mut pairs: Vec<(String, String)> = url.query_pairs().map(|(name, value)| (encode(&name), encode(&value))).collect();
    pairs.sort();
    pairs.iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>().join("&")
}

/// Percent-encodes everything but the characters the signature leaves alone.
fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn hmac(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    mac.update(message);
    mac.finalize().into_bytes().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn aws_example(session_token: Option<&str>) -> S3Credentials {
        S3Credentials {
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: session_token.map(String::from),
        }
    }

    fn sign(url: &str, credentials: &S3Credentials) -> HeaderMap {
        headers(&Method::GET, &url.parse().unwrap(), "us-east-1", credentials, b"", datetime!(2013-05-24 00:00:00 UTC)).unwrap()
    }

    /// The requests and signatures of "Examples: Signature Calculations" in the Amazon S3 API reference.
    #[test]
    fn signatures_match_the_ones_aws_publishes() {
        for (url, signature) in [
            ("https://examplebucket.s3.amazonaws.com/?lifecycle", "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"),
            ("https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"),
        ] {
            let expected = format!(
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=host;x-amz-content-sha256;x-amz-date,Signature={signature}"
            );
            assert_eq!(sign(url, &aws_example(None))[AUTHORIZATION], expected, "{url}");
        }
    }

    #[test]
    fn a_session_token_is_sent_and_signed() {
        let url = "https://examplebucket.s3.amazonaws.com/key";
        let (with, without) = (sign(url, &aws_example(Some("token"))), sign(url, &aws_example(None)));
        assert_eq!(with["x-amz-security-token"], "token");
        assert!(with[AUTHORIZATION].to_str().unwrap().contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,"));
        assert!(!without.contains_key("x-amz-security-token"));
        assert_ne!(sign(url, &aws_example(Some("other")))[AUTHORIZATION], with[AUTHORIZATION], "the signature covers the token");
    }

    #[test]
    fn debug_output_of_the_headers_hides_them() {
        let shown = format!("{:?}", sign("https://examplebucket.s3.amazonaws.com/key", &aws_example(Some("hunter2"))));
        assert!(!shown.contains("hunter2") && !shown.contains("AKIAIOSFODNN7EXAMPLE") && !shown.contains("Signature="), "{shown}");
    }

    #[test]
    fn a_credential_no_header_carries_is_refused_without_being_shown() {
        let error =
            headers(&Method::GET, &"http://h/k".parse().unwrap(), "auto", &aws_example(Some("hunter2\n")), b"", OffsetDateTime::UNIX_EPOCH).unwrap_err();
        assert!(!error.to_string().contains("hunter2"), "{error}");
    }

    #[test]
    fn the_host_carries_a_port_of_its_own_alone() {
        for (url, expected) in [("https://b.t3.storage.dev/k", "b.t3.storage.dev"), ("https://h:443/", "h"), ("http://127.0.0.1:11211/b/k", "127.0.0.1:11211")]
        {
            assert_eq!(host(&url.parse().unwrap()), expected);
        }
    }

    #[test]
    fn a_query_is_encoded_and_sorted_as_the_signature_takes_it() {
        let url = Url::parse_with_params("http://h/", [("prefix", "a b/~*é"), ("list-type", "2"), ("continuation-token", "x+y=")]).unwrap();
        assert_eq!(canonical_query(&url), "continuation-token=x%2By%3D&list-type=2&prefix=a%20b%2F~%2A%C3%A9");
    }
}
