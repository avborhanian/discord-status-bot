use anyhow::{anyhow, Result};
use std::time::Duration;

/// Builds a `riven::RiotApi` client with connect and request timeouts so a
/// stalled/half-open TCP socket cannot hang the background polling loop forever.
pub fn build_riot_api(api_key: &str) -> riven::RiotApi {
    use riven::reqwest::header::{HeaderMap, HeaderValue};

    let mut default_headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(api_key) {
        default_headers.insert(riven::RiotApiConfig::RIOT_KEY_HEADER, val);
    }

    let client_builder = riven::reqwest::ClientBuilder::new()
        .default_headers(default_headers)
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30));

    riven::RiotApi::new(riven::RiotApiConfig::with_client_builder(client_builder))
}

pub struct GameId {
    pub name: String,
    pub tag: String,
}

macro_rules! riot_api {
    ($response:expr) => {{
        use http::HeaderValue;
        use std::time::Duration;
        let result = $response;
        match result {
            Result::Err(mut e) => {
                let status_code = e.status_code();
                match status_code {
                    None => Result::Err(anyhow!(
                        "{}",
                        match e.take_response() {
                            Some(r) => r
                                .text()
                                .await
                                .unwrap_or_else(|_| String::from("<unreadable response>")),
                            None => format!("{e}"),
                        }
                    )),
                    Some(http::status::StatusCode::FORBIDDEN) => Result::Err(anyhow!(
                        "The Riot Key is bad, or riot cooked the api again."
                    )),
                    Some(http::status::StatusCode::TOO_MANY_REQUESTS) => match e.take_response() {
                        Some(r) => {
                            let retry_after = r
                                .headers()
                                .get("retry-after")
                                .unwrap_or(&HeaderValue::from_static("2"))
                                .to_str()
                                .ok()
                                .and_then(|s| s.parse::<u64>().ok())
                                .unwrap_or(2);
                            let wait_time = Duration::from_secs(retry_after)
                                + Duration::from_millis(
                                    (chrono::Local::now().timestamp_millis() % 1000 + 1000) as u64,
                                );
                            tokio::time::sleep(wait_time).await;
                            Result::Err(anyhow!(
                                "Rate limited - had to wait {} seconds",
                                wait_time.as_secs()
                            ))
                        }
                        None => {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            Result::Err(anyhow!(
                                "Rate limited - didn't know what to wait, so waited 2 seconds"
                            ))
                        }
                    },
                    _s => Result::Err(anyhow!(e)),
                }
            }
            Result::Ok(s) => Result::<_, anyhow::Error>::Ok(s),
        }
    }};
}

pub(crate) use riot_api;

impl GameId {
    pub fn name(&self) -> String {
        self.name.clone()
    }
}

impl TryFrom<&str> for GameId {
    type Error = anyhow::Error;
    fn try_from(input: &str) -> Result<Self> {
        let text = input.trim();
        if text.is_empty() {
            return Err(anyhow!("Summoner name/Riot ID cannot be empty."));
        }
        if text.contains('#') {
            let mut parts = text.split('#');
            let name = parts
                .next()
                .ok_or_else(|| anyhow!("Invalid Riot ID format: Missing name part."))?;
            let tag = parts
                .next()
                .ok_or_else(|| anyhow!("Invalid Riot ID format: Missing tag part."))?;
            if name.is_empty() || tag.is_empty() {
                return Err(anyhow!(
                    "Invalid Riot ID format: Name or tag part is empty."
                ));
            }
            Ok(GameId {
                name: name.to_string(),
                tag: tag.to_string(),
            })
        } else {
            Err(anyhow!(
                "Invalid Riot ID format: Expected format is 'name#tag'."
            ))
        }
    }
}
