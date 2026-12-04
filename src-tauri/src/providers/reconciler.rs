use std::collections::HashMap;
use strsim::jaro_winkler;
use super::ProviderTrack;

#[derive(Debug, Clone)]
pub struct ReconciledTrack {
    pub canonical_key: String,
    pub tracks: Vec<ProviderTrack>,
}

fn normalize(value: &str) -> String {
    value.trim().to_lowercase().chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>().split_whitespace().collect::<Vec<_>>().join(" ")
}

fn identity(track: &ProviderTrack) -> String {
    if let Some(isrc) = track.isrc.as_deref().filter(|s| !s.trim().is_empty()) {
        return format!("isrc:{}", isrc.trim().to_ascii_uppercase());
    }
    format!("text:{}::{}", normalize(&track.title), normalize(&track.artist))
}

/// Match exact ISRC first, then conservatively match normalized title/artist.
pub fn reconcile(tracks: impl IntoIterator<Item = ProviderTrack>) -> Vec<ReconciledTrack> {
    let mut groups: Vec<ReconciledTrack> = Vec::new();
    let mut exact: HashMap<String, usize> = HashMap::new();

    for track in tracks {
        let key = identity(&track);
        if let Some(index) = exact.get(&key).copied() {
            groups[index].tracks.push(track);
            continue;
        }

        let fuzzy = if key.starts_with("text:") {
            groups.iter().position(|group| {
                if !group.canonical_key.starts_with("text:") { return false; }
                let left = identity(&group.tracks[0]);
                let Some((lt, la)) = left.strip_prefix("text:").and_then(|s| s.split_once("::")) else { return false; };
                let Some((rt, ra)) = key.strip_prefix("text:").and_then(|s| s.split_once("::")) else { return false; };
                jaro_winkler(lt, rt) >= 0.96 && jaro_winkler(la, ra) >= 0.96
            })
        } else { None };

        if let Some(index) = fuzzy {
            groups[index].tracks.push(track);
        } else {
            let index = groups.len();
            exact.insert(key.clone(), index);
            groups.push(ReconciledTrack { canonical_key: key, tracks: vec![track] });
        }
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::ProviderKind;

    fn sample(provider: ProviderKind, id: &str, title: &str, artist: &str, isrc: Option<&str>) -> ProviderTrack {
        ProviderTrack { provider, provider_track_id: id.into(), title: title.into(), artist: artist.into(),
            album: None, duration_ms: None, isrc: isrc.map(str::to_owned), artwork_url: None }
    }

    #[test]
    fn matching_isrc_merges_sources() {
        let result = reconcile([
            sample(ProviderKind::Spotify, "s1", "Track", "Artist", Some("USAAA1234567")),
            sample(ProviderKind::YouTubeMusic, "y1", "Other title", "Artist", Some("usaaa1234567")),
        ]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].tracks.len(), 2);
    }

    #[test]
    fn unrelated_tracks_stay_separate() {
        let result = reconcile([
            sample(ProviderKind::Spotify, "s1", "Blue Sky", "A", None),
            sample(ProviderKind::YouTubeMusic, "y1", "Red Moon", "B", None),
        ]);
        assert_eq!(result.len(), 2);
    }
}
