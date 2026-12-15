use crate::schemas::Task;
use reqwest::{
    Client, Method, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde_json::Value;
use std::{error::Error, fmt, net::IpAddr, time::Duration};

const MAX_BYTES: usize = 4 << 20;

#[derive(Debug)]
pub struct Failure {
    pub reason: String,
    pub retryable: bool,
}

impl Failure {
    fn permanent(reason: &str) -> Self {
        Self {
            reason: reason.into(),
            retryable: false,
        }
    }

    fn temporary(reason: &str) -> Self {
        Self {
            reason: reason.into(),
            retryable: true,
        }
    }
}

#[derive(Debug)]
struct Blocked;
impl fmt::Display for Blocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("destination not allowed")
    }
}
impl Error for Blocked {}

fn allowed(ip: IpAddr) -> bool {
    use ipnet::IpNet;
    use std::sync::LazyLock;
    static BLOCKED: LazyLock<Vec<IpNet>> = LazyLock::new(|| {
        include_str!("denied_networks.txt")
            .split_whitespace()
            .map(|cidr| cidr.parse().expect("invalid embedded network"))
            .collect()
    });
    if let IpAddr::V6(v6) = ip
        && v6.segments()[0] & 0xe000 != 0x2000
    {
        return false;
    }
    !BLOCKED.iter().any(|net| net.contains(&ip))
}

// Разрешаем имя один раз и передаём коннектору только проверенные адреса.
// Исходное имя остаётся в URL для Host и TLS SNI.
struct PublicDns;
impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addrs: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|addr| allowed(addr.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(Box::new(Blocked) as Box<dyn Error + Send + Sync>);
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

pub fn client() -> reqwest::Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(30))
        .connect_timeout(Duration::from_secs(10))
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .dns_resolver(PublicDns)
        .build()
}

fn destination(raw: &str) -> Result<Url, Failure> {
    let url = Url::parse(raw).map_err(|_| Failure::permanent("invalid URL"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Failure::permanent("invalid URL"));
    }
    let host = url
        .host_str()
        .ok_or_else(|| Failure::permanent("invalid URL"))?;
    // IP-литералы обходят DNS-резолвер, поэтому проверяем их отдельно.
    let literal = host.trim_matches(['[', ']']);
    if let Ok(ip) = literal.parse::<IpAddr>()
        && !allowed(ip)
    {
        return Err(Failure::permanent("destination not allowed"));
    }
    Ok(url)
}

fn headers(value: Option<&Value>) -> Result<HeaderMap, Failure> {
    let mut result = HeaderMap::new();
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(result);
    };
    let invalid = || Failure::permanent("invalid request headers");
    for (name, value) in value.as_object().ok_or_else(invalid)? {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        let value =
            HeaderValue::from_str(value.as_str().ok_or_else(invalid)?).map_err(|_| invalid())?;
        result.try_insert(name, value).map_err(|_| invalid())?;
    }
    Ok(result)
}

fn send_error(err: reqwest::Error) -> Failure {
    let mut next = err.source();
    while let Some(cause) = next {
        if cause.is::<Blocked>() {
            return Failure::permanent("destination not allowed");
        }
        next = cause.source();
    }
    Failure::temporary("HTTP request failed")
}

fn status_failure(code: u16) -> Failure {
    Failure {
        reason: format!("HTTP {code}"),
        retryable: matches!(code, 408 | 429 | 500..),
    }
}

pub async fn execute(client: &Client, task: &Task) -> Result<String, Failure> {
    let method = match task.method.as_str() {
        "GET" => Method::GET,
        "POST" => Method::POST,
        "PATCH" => Method::PATCH,
        "DELETE" => Method::DELETE,
        "PUT" => Method::PUT,
        _ => return Err(Failure::permanent("unsupported HTTP method")),
    };
    let mut request = client
        .request(method, destination(&task.url)?)
        .headers(headers(task.headers.as_ref())?);
    if let Some(body) = &task.body {
        request = request.body(body.clone());
    }
    let mut response = request.send().await.map_err(send_error)?;
    if !response.status().is_success() {
        return Err(status_failure(response.status().as_u16()));
    }

    // Не буферизуем весь ответ до проверки лимита.
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| Failure::temporary("cannot read response"))?
    {
        if chunk.len() > MAX_BYTES - data.len() {
            return Err(Failure::permanent("response exceeds 4 MiB"));
        }
        data.extend_from_slice(&chunk);
    }
    let invalid = || Failure::permanent("response cannot be stored as PostgreSQL text");
    if data.contains(&0) {
        return Err(invalid());
    }
    String::from_utf8(data).map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn check_literal_destinations() {
        for url in [
            "http://127.0.0.1/",
            "http://[::1]/",
            "http://[::ffff:127.0.0.1]/",
            "http://10.0.0.2/",
            "http://192.168.0.1/",
            "http://100.64.1.1/",
            "http://169.254.1.2/",
            "http://[fd00::1]/",
            "http://[fe80::1]/",
            "http://168.63.129.16/",
            "http://192.0.2.1/",
            "http://[64:ff9b::1]/",
            "http://[2002::1]/",
            "http://[3fff::1]/",
            "file:///tmp/x",
        ] {
            assert!(destination(url).is_err(), "{url}");
        }
        assert!(destination("https://example.org").is_ok());
        assert!(allowed("1.1.1.1".parse().unwrap()));
        assert!(allowed("2606:4700:4700::1111".parse().unwrap()));
    }

    #[tokio::test]
    async fn loopback_dns_is_rejected() {
        let err = client()
            .unwrap()
            .get("http://localhost:1/")
            .send()
            .await
            .unwrap_err();
        assert_eq!(send_error(err).reason, "destination not allowed");
    }

    #[test]
    fn headers_and_statuses() {
        assert!(headers(None).unwrap().is_empty());
        assert!(headers(Some(&Value::Null)).unwrap().is_empty());
        assert!(headers(Some(&json!({"bad key":"value"}))).is_err());
        assert!(headers(Some(&json!({"X":"line\nnext"}))).is_err());
        for code in [408, 429, 500, 503] {
            assert!(status_failure(code).retryable);
        }
        for code in [301, 400, 404] {
            assert!(!status_failure(code).retryable);
        }
    }
}
