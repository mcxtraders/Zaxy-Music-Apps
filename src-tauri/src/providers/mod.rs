pub mod reconciler;
pub mod spotify;
pub mod ytmusic;

use serde::{Deserialize, Serialize};
use crate::error::{Result, ZaxyError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind { Spotify, YouTubeMusic }

impl ProviderKind {
    pub const fn as_str(self) -> &'static str {
        match self { Self::Spotify => "spotify", Self::YouTubeMusic => "youtube_music" }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderTrack {
    pub provider: ProviderKind,
    pub provider_track_id: String,
    pub title: String,
    pub artist: String,
    pub album: Option<String>,
    pub duration_ms: Option<u64>,
    pub isrc: Option<String>,
    pub artwork_url: Option<String>,
}

impl ProviderTrack {
    pub fn validate(&self) -> Result<()> {
        if self.provider_track_id.trim().is_empty() {
            return Err(ZaxyError::InvalidArgument("provider track ID cannot be empty".into()));
        }
        if self.title.trim().is_empty() || self.artist.trim().is_empty() {
            return Err(ZaxyError::InvalidArgument("track title and artist are required".into()));
        }
        Ok(())
    }
}

pub trait MusicProvider: Send + Sync {
    fn kind(&self) -> ProviderKind;
    fn search_tracks<'a>(&'a self, query: &'a str, limit: u8)
        -> impl std::future::Future<Output = Result<Vec<ProviderTrack>>> + Send + 'a;
}
