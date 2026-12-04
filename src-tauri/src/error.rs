use thiserror::Error;

pub type Result<T, E = ZaxyError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum ZaxyError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("audio device error: {0}")]
    Device(String),
    #[error("audio stream build error: {0}")]
    BuildStream(#[from] cpal::BuildStreamError),
    #[error("audio stream play error: {0}")]
    PlayStream(#[from] cpal::PlayStreamError),
    #[error("audio stream runtime error: {0}")]
    Stream(#[from] cpal::StreamError),
    #[error("default stream config error: {0}")]
    DefaultConfig(#[from] cpal::DefaultStreamConfigError),
    #[error("supported stream configs error: {0}")]
    SupportedConfigs(#[from] cpal::SupportedStreamConfigsError),

    #[error("decode error: {0}")]
    Decode(#[from] symphonia::core::errors::Error),
    #[error("unsupported format: {0}")]
    UnsupportedFormat(String),
    #[error("resample error: {0}")]
    Resample(#[from] rubato::ResampleError),
    #[error("resampler construction error: {0}")]
    ResamplerBuild(#[from] rubato::ResamplerConstructionError),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),

    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("{provider} provider error: {message}")]
    Provider {
        provider: &'static str,
        message: String,
    },
    #[error("authentication required for {0}")]
    AuthRequired(&'static str),

    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("invalid state: {0}")]
    InvalidState(String),

    #[error("ipc error: {0}")]
    Ipc(#[from] tauri::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("task join error: {0}")]
    Join(#[from] tokio::task::JoinError),
}

impl serde::Serialize for ZaxyError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}
