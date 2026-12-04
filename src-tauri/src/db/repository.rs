use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use crate::error::Result;
use super::Database;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct TrackRecord {
    pub id: Option<i64>,
    pub provider: String,
    pub provider_track_id: String,
    pub title: String,
    pub artist: String,
    pub album: Option<String>,
    pub duration_ms: Option<i64>,
    pub isrc: Option<String>,
    pub artwork_url: Option<String>,
    pub updated_at: Option<String>,
}

pub struct TrackRepository<'a> { db: &'a Database }

impl<'a> TrackRepository<'a> {
    pub(crate) fn new(db: &'a Database) -> Self { Self { db } }

    pub async fn upsert(&self, track: &TrackRecord) -> Result<()> {
        sqlx::query(
            r#"INSERT INTO tracks(provider, provider_track_id, title, artist, album, duration_ms, isrc, artwork_url)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(provider, provider_track_id) DO UPDATE SET
               title=excluded.title, artist=excluded.artist, album=excluded.album,
               duration_ms=excluded.duration_ms, isrc=excluded.isrc,
               artwork_url=excluded.artwork_url, updated_at=CURRENT_TIMESTAMP"#)
            .bind(&track.provider).bind(&track.provider_track_id).bind(&track.title)
            .bind(&track.artist).bind(&track.album).bind(track.duration_ms)
            .bind(&track.isrc).bind(&track.artwork_url)
            .execute(&self.db.pool).await?;
        Ok(())
    }

    pub async fn upsert_many(&self, tracks: &[TrackRecord]) -> Result<()> {
        let mut tx = self.db.pool.begin().await?;
        for track in tracks {
            sqlx::query(
                r#"INSERT INTO tracks(provider, provider_track_id, title, artist, album, duration_ms, isrc, artwork_url)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(provider, provider_track_id) DO UPDATE SET
                   title=excluded.title, artist=excluded.artist, album=excluded.album,
                   duration_ms=excluded.duration_ms, isrc=excluded.isrc,
                   artwork_url=excluded.artwork_url, updated_at=CURRENT_TIMESTAMP"#)
                .bind(&track.provider).bind(&track.provider_track_id).bind(&track.title)
                .bind(&track.artist).bind(&track.album).bind(track.duration_ms)
                .bind(&track.isrc).bind(&track.artwork_url).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn get(&self, provider: &str, provider_track_id: &str) -> Result<Option<TrackRecord>> {
        Ok(sqlx::query_as::<_, TrackRecord>(
            "SELECT id, provider, provider_track_id, title, artist, album, duration_ms, isrc, artwork_url, updated_at FROM tracks WHERE provider=? AND provider_track_id=?")
            .bind(provider).bind(provider_track_id).fetch_optional(&self.db.pool).await?)
    }

    pub async fn list(&self, limit: i64, offset: i64) -> Result<Vec<TrackRecord>> {
        Ok(sqlx::query_as::<_, TrackRecord>(
            "SELECT id, provider, provider_track_id, title, artist, album, duration_ms, isrc, artwork_url, updated_at FROM tracks ORDER BY title COLLATE NOCASE LIMIT ? OFFSET ?")
            .bind(limit.clamp(1, 500)).bind(offset.max(0)).fetch_all(&self.db.pool).await?)
    }

    pub async fn search(&self, query: &str, limit: i64) -> Result<Vec<TrackRecord>> {
        let pattern = format!("%{}%", query.trim());
        Ok(sqlx::query_as::<_, TrackRecord>(
            "SELECT id, provider, provider_track_id, title, artist, album, duration_ms, isrc, artwork_url, updated_at FROM tracks WHERE title LIKE ? OR artist LIKE ? OR album LIKE ? ORDER BY title COLLATE NOCASE LIMIT ?")
            .bind(&pattern).bind(&pattern).bind(&pattern).bind(limit.clamp(1, 200))
            .fetch_all(&self.db.pool).await?)
    }

    pub async fn delete(&self, provider: &str, provider_track_id: &str) -> Result<u64> {
        let result = sqlx::query("DELETE FROM tracks WHERE provider=? AND provider_track_id=?")
            .bind(provider).bind(provider_track_id).execute(&self.db.pool).await?;
        Ok(result.rows_affected())
    }
}

impl Database {
    pub fn tracks(&self) -> TrackRepository<'_> { TrackRepository::new(self) }
}
