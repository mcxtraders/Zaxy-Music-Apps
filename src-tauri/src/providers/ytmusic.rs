use reqwest::Client;
use serde_json::{json, Value};
use crate::error::{Result, ZaxyError};
use super::{MusicProvider, ProviderKind, ProviderTrack};

const SEARCH_ENDPOINT: &str = "https://music.youtube.com/youtubei/v1/search";

/// Web-session adapter. The caller supplies the API key and client context
/// obtained through the YouTube Music session/authentication flow.
pub struct YouTubeMusicProvider {
    client: Client,
    api_key: String,
    client_context: Value,
}

impl YouTubeMusicProvider {
    pub fn new(api_key: impl Into<String>, client_context: Value) -> Self {
        Self { client: Client::new(), api_key: api_key.into(), client_context }
    }
    pub fn with_client(client: Client, api_key: impl Into<String>, client_context: Value) -> Self {
        Self { client, api_key: api_key.into(), client_context }
    }

    fn text(value: &Value) -> Option<String> {
        value.as_str().map(str::to_owned)
            .or_else(|| value.get("simpleText").and_then(Value::as_str).map(str::to_owned))
            .or_else(|| value.get("runs").and_then(Value::as_array).map(|runs| {
                runs.iter().filter_map(|run| run.get("text").and_then(Value::as_str)).collect::<String>()
            }).filter(|s| !s.is_empty()))
    }

    fn collect(value: &Value, output: &mut Vec<ProviderTrack>) {
        match value {
            Value::Object(object) => {
                if let Some(renderer) = object.get("musicResponsiveListItemRenderer").or_else(|| object.get("videoRenderer")) {
                    let id = renderer.get("playlistItemData").and_then(|v| v.get("videoId"))
                        .or_else(|| renderer.get("videoId")).and_then(Value::as_str);
                    let columns = renderer.get("flexColumns").and_then(Value::as_array);
                    let title = columns.and_then(|c| c.first())
                        .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                        .and_then(|r| r.get("text")).and_then(Self::text)
                        .or_else(|| renderer.get("title").and_then(Self::text));
                    let artist = columns.and_then(|c| c.get(1))
                        .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                        .and_then(|r| r.get("text")).and_then(Self::text)
                        .unwrap_or_else(|| "Unknown artist".into());
                    if let (Some(id), Some(title)) = (id, title) {
                        output.push(ProviderTrack { provider: ProviderKind::YouTubeMusic,
                            provider_track_id: id.into(), title, artist, album: None,
                            duration_ms: None, isrc: None, artwork_url: None });
                    }
                }
                for child in object.values() { Self::collect(child, output); }
            }
            Value::Array(items) => for item in items { Self::collect(item, output); },
            _ => {}
        }
    }
}

impl MusicProvider for YouTubeMusicProvider {
    fn kind(&self) -> ProviderKind { ProviderKind::YouTubeMusic }

    async fn search_tracks(&self, query: &str, limit: u8) -> Result<Vec<ProviderTrack>> {
        if self.api_key.trim().is_empty() {
            return Err(ZaxyError::AuthRequired("YouTube Music session"));
        }
        let body = json!({ "context": self.client_context, "query": query });
        let response = self.client.post(SEARCH_ENDPOINT).query(&[("key", &self.api_key)])
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ORIGIN, "https://music.youtube.com")
            .header(reqwest::header::REFERER, "https://music.youtube.com/")
            .json(&body).send().await?.error_for_status()?.json::<Value>().await?;
        let mut tracks = Vec::new();
        Self::collect(&response, &mut tracks);
        tracks.truncate(usize::from(limit.clamp(1, 50)));
        Ok(tracks)
    }
}
