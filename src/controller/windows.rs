use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::sync::RwLock;

use windows::Media::Control::{
    GlobalSystemMediaTransportControlsSession, GlobalSystemMediaTransportControlsSessionManager,
    GlobalSystemMediaTransportControlsSessionPlaybackStatus,
};

use super::{MediaController, PlaybackState, TrackMetadata};
use crate::error::{Result, SynkroError};
use crate::protocol::messages::TrackIdentity;

const DEFAULT_ACTUATION_DELAY_US: u64 = 4_000; // ~4ms typical for Windows WinRT / GSMTC

#[derive(Debug, Clone)]
pub struct WindowsMediaController {
    last_app_id: Arc<RwLock<Option<String>>>,
    actuation_delay_us: Arc<AtomicU64>,
}

impl Default for WindowsMediaController {
    fn default() -> Self {
        Self::new()
    }
}

impl WindowsMediaController {
    pub fn new() -> Self {
        Self {
            last_app_id: Arc::new(RwLock::new(None)),
            actuation_delay_us: Arc::new(AtomicU64::new(DEFAULT_ACTUATION_DELAY_US)),
        }
    }

    fn record_actuation_time(&self, elapsed_us: u64) {
        let prev = self.actuation_delay_us.load(Ordering::Relaxed);
        let updated = (prev * 8 + elapsed_us * 2) / 10;
        self.actuation_delay_us.store(updated, Ordering::Relaxed);
    }

    fn get_manager() -> Result<GlobalSystemMediaTransportControlsSessionManager> {
        let async_op =
            GlobalSystemMediaTransportControlsSessionManager::RequestAsync().map_err(|e| {
                SynkroError::MediaControl(format!("Failed to request GSMTC manager: {e}"))
            })?;
        async_op
            .get()
            .map_err(|e| SynkroError::MediaControl(format!("Failed to get GSMTC manager: {e}")))
    }

    fn validate_spotify_uri(raw: &str) -> Option<String> {
        let trimmed = raw.trim();
        let id = if let Some(rest) = trimmed.strip_prefix("spotify:track:") {
            rest.split(['?', '&', '/']).next().unwrap_or("")
        } else {
            let rest = trimmed
                .strip_prefix("https://open.spotify.com/track/")
                .or_else(|| trimmed.strip_prefix("http://open.spotify.com/track/"))?;
            rest.split(['?', '&', '/', '#']).next().unwrap_or("")
        };
        if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric()) {
            return None;
        }
        Some(format!("spotify:track:{id}"))
    }

    fn find_active_session(
        &self,
        manager: &GlobalSystemMediaTransportControlsSessionManager,
    ) -> Result<GlobalSystemMediaTransportControlsSession> {
        let last_id = self.last_app_id.try_read().ok().and_then(|g| g.clone());

        if let Ok(sessions) = manager.GetSessions() {
            let mut playing_spotify = None;
            let mut playing_session = None;
            let mut last_session = None;
            let mut spotify_session = None;
            let mut any_session = None;

            for session in sessions {
                if any_session.is_none() {
                    any_session = Some(session.clone());
                }

                let app_id = session
                    .SourceAppUserModelId()
                    .map(|s| s.to_string())
                    .unwrap_or_default();
                let is_spotify = app_id.to_lowercase().contains("spotify");

                if is_spotify && spotify_session.is_none() {
                    spotify_session = Some(session.clone());
                }
                if last_id.as_deref() == Some(app_id.as_str()) && last_session.is_none() {
                    last_session = Some(session.clone());
                }

                if let Ok(info) = session.GetPlaybackInfo()
                    && let Ok(status) = info.PlaybackStatus()
                    && status == GlobalSystemMediaTransportControlsSessionPlaybackStatus::Playing
                {
                    if is_spotify && playing_spotify.is_none() {
                        playing_spotify = Some(session.clone());
                    }
                    if playing_session.is_none() {
                        playing_session = Some(session);
                    }
                }
            }

            if let Some(s) = playing_spotify.or(playing_session) {
                return Ok(s);
            }
            if let Some(s) = last_session.or(spotify_session) {
                return Ok(s);
            }
            if let Ok(current) = manager.GetCurrentSession() {
                return Ok(current);
            }
            if let Some(s) = any_session {
                return Ok(s);
            }
        } else if let Ok(current) = manager.GetCurrentSession() {
            return Ok(current);
        }

        Err(SynkroError::MediaControl(
            "No active media sessions found on Windows GSMTC".into(),
        ))
    }
}

#[async_trait::async_trait]
impl MediaController for WindowsMediaController {
    async fn get_playback_state(&self) -> Result<PlaybackState> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let manager = Self::get_manager()?;
            let session = this.find_active_session(&manager)?;

            if let Ok(app_id) = session.SourceAppUserModelId() {
                let id_str = app_id.to_string();
                if let Ok(mut lock) = this.last_app_id.try_write() {
                    *lock = Some(id_str);
                }
            }

            // 1. Playback Status
            let is_playing = match session.GetPlaybackInfo() {
                Ok(info) => matches!(
                    info.PlaybackStatus(),
                    Ok(GlobalSystemMediaTransportControlsSessionPlaybackStatus::Playing)
                ),
                Err(_) => false,
            };

            // 2. Playback Rate
            let rate = match session.GetPlaybackInfo() {
                Ok(info) => match info.PlaybackRate() {
                    Ok(prop) => prop.Value().unwrap_or(1.0) as f32,
                    Err(_) => 1.0,
                },
                Err(_) => 1.0,
            };

            // 3. Position and Duration from TimelineProperties
            let (position_us, duration_us) = match session.GetTimelineProperties() {
                Ok(timeline) => {
                    // Position in WinRT is TimeSpan (100-nanosecond intervals)
                    let pos_100ns = timeline.Position().map(|ts| ts.Duration).unwrap_or(0);
                    let last_updated_100ns = timeline
                        .LastUpdatedTime()
                        .map(|dt| dt.UniversalTime)
                        .unwrap_or(0);

                    // Windows epoch is Jan 1, 1601. Unix epoch is Jan 1, 1970.
                    // Difference is 11,644,473,600 seconds = 116,444,736,000,000,000 in 100ns intervals.
                    const EPOCH_DIFF_100NS: i64 = 116_444_736_000_000_000;
                    let now_100ns = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| (d.as_nanos() / 100) as i64 + EPOCH_DIFF_100NS)
                        .unwrap_or(0);

                    let elapsed_100ns = if is_playing
                        && last_updated_100ns > 0
                        && now_100ns >= last_updated_100ns
                    {
                        ((now_100ns - last_updated_100ns) as f64 * rate as f64) as i64
                    } else {
                        0
                    };

                    let end_100ns = timeline.EndTime().map(|ts| ts.Duration).unwrap_or(0);
                    let total_100ns = if end_100ns > 0 {
                        (pos_100ns + elapsed_100ns).min(end_100ns)
                    } else {
                        pos_100ns + elapsed_100ns
                    };
                    let pos_us = total_100ns / 10;

                    let dur_us = if end_100ns > 0 {
                        Some((end_100ns / 10) as u64)
                    } else {
                        None
                    };

                    (pos_us, dur_us)
                }
                Err(_) => (0, None),
            };

            // 4. Metadata
            let metadata = match session.TryGetMediaPropertiesAsync() {
                Ok(async_op) => match async_op.get() {
                    Ok(props) => {
                        let title = props.Title().map(|s| s.to_string()).unwrap_or_default();
                        let artist = props
                            .Artist()
                            .map(|s| s.to_string())
                            .ok()
                            .filter(|s| !s.is_empty());
                        let album = props
                            .AlbumTitle()
                            .map(|s| s.to_string())
                            .ok()
                            .filter(|s| !s.is_empty());

                        if title.is_empty() && artist.is_none() {
                            None
                        } else {
                            Some(TrackMetadata {
                                title,
                                artist,
                                album,
                                duration_us,
                            })
                        }
                    }
                    Err(_) => None,
                },
                Err(_) => None,
            };

            Ok(PlaybackState {
                is_playing,
                position_us,
                rate,
                metadata,
            })
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn get_track_identity(&self) -> Result<Option<TrackIdentity>> {
        let state = self.get_playback_state().await?;
        let meta = match state.metadata {
            Some(m) => m,
            None => return Ok(None),
        };

        Ok(Some(TrackIdentity {
            title: meta.title,
            artist: meta.artist,
            album: meta.album,
            duration_us: meta.duration_us,
            spotify_uri: None,
            apple_music_id: None,
        }))
    }

    async fn load_track(&self, track: &TrackIdentity) -> Result<()> {
        if let Some(ref raw_uri) = track.spotify_uri {
            let Some(uri_clone) = Self::validate_spotify_uri(raw_uri) else {
                return Err(SynkroError::MediaControl(
                    "Invalid or unsafe Spotify URI rejected".into(),
                ));
            };
            let target_title = track.title.to_lowercase();
            let this = self.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                let start = Instant::now();
                let _ = std::process::Command::new("explorer.exe")
                    .arg(&uri_clone)
                    .spawn();

                let max_deadline = Instant::now() + std::time::Duration::from_millis(2000);
                while Instant::now() < max_deadline {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    if let Ok(manager) = Self::get_manager()
                        && let Ok(session) = this.find_active_session(&manager)
                    {
                        let title_matches = if target_title.is_empty() {
                            true
                        } else if let Ok(op) = session.TryGetMediaPropertiesAsync()
                            && let Ok(props) = op.get()
                            && let Ok(t) = props.Title()
                        {
                            let cur = t.to_string().to_lowercase();
                            !cur.is_empty()
                                && (cur.contains(&target_title) || target_title.contains(&cur))
                        } else {
                            false
                        };

                        if let Ok(info) = session.GetPlaybackInfo()
                            && let Ok(status) = info.PlaybackStatus()
                            && status
                                == GlobalSystemMediaTransportControlsSessionPlaybackStatus::Playing
                            && title_matches
                        {
                            this.record_actuation_time(start.elapsed().as_micros() as u64);
                            return Ok(());
                        }

                        if title_matches && let Ok(async_op) = session.TryPlayAsync() {
                            let _ = async_op.get();
                        }
                    }
                }
                this.record_actuation_time(start.elapsed().as_micros() as u64);
                Ok(())
            })
            .await
            .map_err(|e| SynkroError::MediaControl(e.to_string()))??;
        }
        Ok(())
    }

    async fn play(&self) -> Result<()> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let manager = Self::get_manager()?;
            let session = this.find_active_session(&manager)?;
            let async_op = session
                .TryPlayAsync()
                .map_err(|e| SynkroError::MediaControl(format!("Failed to play: {e}")))?;
            let ok = async_op
                .get()
                .map_err(|e| SynkroError::MediaControl(format!("Play failed: {e}")))?;
            if !ok {
                return Err(SynkroError::MediaControl(
                    "Player rejected play command".into(),
                ));
            }
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn pause(&self) -> Result<()> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let manager = Self::get_manager()?;
            let session = this.find_active_session(&manager)?;
            let async_op = session
                .TryPauseAsync()
                .map_err(|e| SynkroError::MediaControl(format!("Failed to pause: {e}")))?;
            let ok = async_op
                .get()
                .map_err(|e| SynkroError::MediaControl(format!("Pause failed: {e}")))?;
            if !ok {
                return Err(SynkroError::MediaControl(
                    "Player rejected pause command".into(),
                ));
            }
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn seek_to(&self, position_us: i64) -> Result<()> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let manager = Self::get_manager()?;
            let session = this.find_active_session(&manager)?;

            // TryChangePlaybackPositionAsync takes requestedplaybackposition as i64 (in 100ns units)
            let pos_100ns = position_us.max(0) * 10;

            let async_op = session
                .TryChangePlaybackPositionAsync(pos_100ns)
                .map_err(|e| SynkroError::MediaControl(format!("Failed to seek: {e}")))?;
            let ok = async_op
                .get()
                .map_err(|e| SynkroError::MediaControl(format!("Seek failed: {e}")))?;
            if !ok {
                return Err(SynkroError::MediaControl(
                    "Player rejected seek command".into(),
                ));
            }
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn set_rate(&self, _rate: f32) -> Result<()> {
        // GSMTC does not expose direct playback rate setters for external sessions
        Ok(())
    }

    async fn next_track(&self) -> Result<()> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let manager = Self::get_manager()?;
            let session = this.find_active_session(&manager)?;
            let async_op = session
                .TrySkipNextAsync()
                .map_err(|e| SynkroError::MediaControl(format!("Failed to skip next: {e}")))?;
            let ok = async_op
                .get()
                .map_err(|e| SynkroError::MediaControl(format!("Skip next failed: {e}")))?;
            if !ok {
                return Err(SynkroError::MediaControl(
                    "Player rejected next_track command".into(),
                ));
            }
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn previous_track(&self) -> Result<()> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let manager = Self::get_manager()?;
            let session = this.find_active_session(&manager)?;
            let async_op = session
                .TrySkipPreviousAsync()
                .map_err(|e| SynkroError::MediaControl(format!("Failed to skip previous: {e}")))?;
            let ok = async_op
                .get()
                .map_err(|e| SynkroError::MediaControl(format!("Skip previous failed: {e}")))?;
            if !ok {
                return Err(SynkroError::MediaControl(
                    "Player rejected previous_track command".into(),
                ));
            }
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn get_volume(&self) -> Result<u8> {
        Err(SynkroError::MediaControl(
            "Volume control is not supported via Windows GSMTC".into(),
        ))
    }

    async fn set_volume(&self, _volume: u8) -> Result<()> {
        Err(SynkroError::MediaControl(
            "Volume control is not supported via Windows GSMTC".into(),
        ))
    }

    fn estimated_actuation_delay_us(&self) -> u64 {
        self.actuation_delay_us.load(Ordering::Relaxed)
    }

    fn default_seek_priming_lead_us(&self) -> u64 {
        120_000
    }
}
