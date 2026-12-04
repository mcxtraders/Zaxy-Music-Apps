use reqwest::Client;
use serde::Deserialize;
use crate::error::{Result, ZaxyError};
use super::{MusicProvider, ProviderKind, ProviderTrack};

const API: &str = "https://api.spotify.com/v1";

pub struct SpotifyProvider { client: Client, access_token: String }

impl SpotifyProvider {
    pub fn new(access_token: impl Into<String>) -> Self {
        Self { client: Client::new(), access_token: access_token.into() }
    }
    pub fn with_client(client: Client, access_token: impl Into<String>) -> Self {
        Self { client, access_token: access_token.into() }
    }
}

#[derive(Deserialize)]
struct SearchResponse { tracks: TrackPage }
#[derive(Deserialize)]
struct TrackPage { items: Vec<SpotifyTrack> }
#[derive(Deserialize)]
struct SpotifyTrack {
    id: String, name: String, duration_ms: u64,
    artists: Vec<SpotifyArtist>, album: SpotifyAlbum,
    external_ids: Option<ExternalIds>,
}
#[derive(Deserialize)]
struct SpotifyArtist { name: String }
#[derive(Deserialize)]
struct SpotifyAlbum { name: String, images: Vec<SpotifyImage> }
#[derive(Deserialize)]
struct SpotifyImage { url: String }
#[derive(Deserialize)]
struct ExternalIds { isrc: Option<String> }

impl MusicProvider for SpotifyProvider {
    fn kind(&self) -> ProviderKind { ProviderKind::Spotify }

    async fn search_tracks(&self, query: &str, limit: u8) -> Result<Vec<ProviderTrack>> {
        if self.access_token.trim().is_empty() {
            return Err(ZaxyError::AuthRequired("Spotify"));
        }
        let limit = limit.clamp(1, 50).to_string();
        let response = self.client.get(format!("{API}/search"))
            .bearer_auth(&self.access_token)
            .query(&[("q", query), ("type", "track"), ("limit", limit.as_str())])
            .send().await?.error_for_status()?.json::<SearchResponse>().await?;

        Ok(response.tracks.items.into_iter().filter_map(|track| {
            let artist = track.artists.into_iter().map(|a| a.name).collect::<Vec<_>>().join(", ");
            if artist.is_empty() || track.name.trim().is_empty() { return None; }
            Some(ProviderTrack {
                provider: ProviderKind::Spotify, provider_track_id: track.id,
                title: track.name, artist, album: Some(track.album.name),
                duration_ms: Some(track.duration_ms),
                isrc: track.external_ids.and_then(|ids| ids.isrc),
                artwork_url: track.album.images.first().map(|image| image.url.clone()),
            })
        }).collect())
    }
}
