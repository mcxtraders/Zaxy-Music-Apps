mod repository;
pub use repository::{TrackRecord, TrackRepository};

use sqlx::{sqlite::{SqliteConnectOptions, SqlitePoolOptions}, SqlitePool};
use std::{str::FromStr, time::Duration};
use crate::error::Result;

#[derive(Clone)]
pub struct Database { pub(crate) pool: SqlitePool }

impl Database {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(database_url)?
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new().max_connections(5).connect_with(options).await?;
        let db = Self { pool };
        db.initialize().await?;
        Ok(db)
    }

    pub async fn initialize(&self) -> Result<()> {
        let statements = [
            r#"CREATE TABLE IF NOT EXISTS tracks (
                id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL,
                provider_track_id TEXT NOT NULL, title TEXT NOT NULL, artist TEXT NOT NULL,
                album TEXT, duration_ms INTEGER, isrc TEXT, artwork_url TEXT,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(provider, provider_track_id))"#,
            r#"CREATE TABLE IF NOT EXISTS playlists (
                id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL,
                provider_playlist_id TEXT NOT NULL, title TEXT NOT NULL, description TEXT,
                artwork_url TEXT, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(provider, provider_playlist_id))"#,
            r#"CREATE TABLE IF NOT EXISTS playlist_tracks (
                playlist_id INTEGER NOT NULL REFERENCES playlists(id) ON DELETE CASCADE,
                track_id INTEGER NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
                position INTEGER NOT NULL, PRIMARY KEY(playlist_id, track_id))"#,
            r#"CREATE TABLE IF NOT EXISTS provider_accounts (
                provider TEXT PRIMARY KEY, account_id TEXT, display_name TEXT,
                connected INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"#,
            r#"CREATE TABLE IF NOT EXISTS sync_state (
                provider TEXT PRIMARY KEY, cursor TEXT, last_synced_at TEXT,
                status TEXT NOT NULL DEFAULT 'idle', error_message TEXT)"#,
        ];
        for statement in statements {
            sqlx::query(statement).execute(&self.pool).await?;
        }
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_tracks_title_artist ON tracks(title, artist)")
            .execute(&self.pool).await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_tracks_isrc ON tracks(isrc)")
            .execute(&self.pool).await?;
        Ok(())
    }

    pub fn pool(&self) -> &SqlitePool { &self.pool }
}
