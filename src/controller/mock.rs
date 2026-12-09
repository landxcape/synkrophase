use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Instant;
use tokio::sync::RwLock;

use super::{MediaController, PlaybackState, TrackMetadata};
use crate::error::Result;

#[derive(Clone)]
pub struct MockMediaController {
    state: Arc<RwLock<PlaybackState>>,
    last_updated: Arc<RwLock<Instant>>,
    live_clock: bool,
    volume: Arc<AtomicU8>,
    track_index: Arc<AtomicU64>,
    actuation_delay_us: Arc<AtomicU64>,
    seek_priming_lead_us: Arc<AtomicU64>,
    supports_rate: Arc<AtomicBool>,
    ignore_rate_changes: Arc<AtomicBool>,
}

impl Default for MockMediaController {
    fn default() -> Self {
        Self::new()
    }
}

impl MockMediaController {
    pub fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(PlaybackState::default())),
            last_updated: Arc::new(RwLock::new(Instant::now())),
            live_clock: false,
            volume: Arc::new(AtomicU8::new(50)),
            track_index: Arc::new(AtomicU64::new(1)),
            actuation_delay_us: Arc::new(AtomicU64::new(0)),
            seek_priming_lead_us: Arc::new(AtomicU64::new(0)),
            supports_rate: Arc::new(AtomicBool::new(true)),
            ignore_rate_changes: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_live_clock() -> Self {
        let mut ctrl = Self::new();
        ctrl.live_clock = true;
        ctrl
    }

    fn effective_position(state: &PlaybackState, last_updated: Instant, live_clock: bool) -> i64 {
        if live_clock && state.is_playing {
            let elapsed_us = last_updated.elapsed().as_micros() as f64;
            state.position_us + (elapsed_us * state.rate as f64) as i64
        } else {
            state.position_us
        }
    }

    async fn snapshot_and_checkpoint(&self) {
        if !self.live_clock {
            return;
        }
        let mut state = self.state.write().await;
        let mut updated = self.last_updated.write().await;
        state.position_us = Self::effective_position(&state, *updated, true);
        *updated = Instant::now();
    }

    pub fn set_supports_rate_control(&self, supports: bool) {
        self.supports_rate.store(supports, Ordering::Relaxed);
    }

    pub fn set_ignore_rate_changes(&self, ignore: bool) {
        self.ignore_rate_changes.store(ignore, Ordering::Relaxed);
    }

    pub fn set_actuation_delay_us(&self, delay_us: u64) {
        self.actuation_delay_us.store(delay_us, Ordering::Relaxed);
    }

    pub fn set_seek_priming_lead_us(&self, lead_us: u64) {
        self.seek_priming_lead_us.store(lead_us, Ordering::Relaxed);
    }

    pub async fn set_track(&self, metadata: Option<TrackMetadata>) {
        let mut state = self.state.write().await;
        state.metadata = metadata;
    }

    pub async fn set_position(&self, position_us: i64) {
        let mut state = self.state.write().await;
        state.position_us = position_us;
        *self.last_updated.write().await = Instant::now();
    }
}

#[async_trait::async_trait]
impl MediaController for MockMediaController {
    async fn get_playback_state(&self) -> Result<PlaybackState> {
        let mut state = self.state.read().await.clone();
        let last_updated = *self.last_updated.read().await;
        state.position_us = Self::effective_position(&state, last_updated, self.live_clock);
        Ok(state)
    }

    async fn get_track_identity(&self) -> Result<Option<crate::protocol::messages::TrackIdentity>> {
        let state = self.state.read().await;
        Ok(state
            .metadata
            .as_ref()
            .map(|m| crate::protocol::messages::TrackIdentity {
                title: m.title.clone(),
                artist: m.artist.clone(),
                album: m.album.clone(),
                spotify_uri: Some(format!("spotify:track:{}", m.title)),
                apple_music_id: None,
                duration_us: m.duration_us,
            }))
    }

    async fn load_track(&self, track: &crate::protocol::messages::TrackIdentity) -> Result<()> {
        let mut state = self.state.write().await;
        state.is_playing = true;
        state.position_us = 0;
        state.metadata = Some(TrackMetadata {
            title: track.title.clone(),
            artist: track.artist.clone(),
            album: track.album.clone(),
            duration_us: track.duration_us,
        });
        *self.last_updated.write().await = Instant::now();
        Ok(())
    }

    async fn play(&self) -> Result<()> {
        self.snapshot_and_checkpoint().await;
        let mut state = self.state.write().await;
        state.is_playing = true;
        *self.last_updated.write().await = Instant::now();
        Ok(())
    }

    async fn pause(&self) -> Result<()> {
        self.snapshot_and_checkpoint().await;
        let mut state = self.state.write().await;
        state.is_playing = false;
        *self.last_updated.write().await = Instant::now();
        Ok(())
    }

    async fn seek_to(&self, position_us: i64) -> Result<()> {
        let mut state = self.state.write().await;
        state.position_us = position_us;
        *self.last_updated.write().await = Instant::now();
        Ok(())
    }

    async fn set_rate(&self, rate: f32) -> Result<()> {
        self.snapshot_and_checkpoint().await;
        if !self.ignore_rate_changes.load(Ordering::Relaxed) {
            let mut state = self.state.write().await;
            state.rate = rate;
        }
        Ok(())
    }

    async fn next_track(&self) -> Result<()> {
        let idx = self.track_index.fetch_add(1, Ordering::Relaxed) + 1;
        let mut state = self.state.write().await;
        state.position_us = 0;
        if self.live_clock || state.metadata.is_some() {
            state.metadata = Some(TrackMetadata {
                title: format!("Mock Track {idx}"),
                artist: Some("Mock Artist".into()),
                album: Some("Mock Session".into()),
                duration_us: Some(180_000_000),
            });
        }
        *self.last_updated.write().await = Instant::now();
        Ok(())
    }

    async fn previous_track(&self) -> Result<()> {
        let idx = loop {
            let cur = self.track_index.load(Ordering::Relaxed);
            let next = cur.saturating_sub(1).max(1);
            if self
                .track_index
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                break next;
            }
        };
        let mut state = self.state.write().await;
        state.position_us = 0;
        if self.live_clock || state.metadata.is_some() {
            state.metadata = Some(TrackMetadata {
                title: format!("Mock Track {idx}"),
                artist: Some("Mock Artist".into()),
                album: Some("Mock Session".into()),
                duration_us: Some(180_000_000),
            });
        }
        *self.last_updated.write().await = Instant::now();
        Ok(())
    }

    async fn get_volume(&self) -> Result<u8> {
        Ok(self.volume.load(Ordering::Relaxed))
    }

    async fn set_volume(&self, volume: u8) -> Result<()> {
        self.volume.store(volume.min(100), Ordering::Relaxed);
        Ok(())
    }

    fn estimated_actuation_delay_us(&self) -> u64 {
        self.actuation_delay_us.load(Ordering::Relaxed)
    }

    fn supports_rate_control(&self) -> bool {
        self.supports_rate.load(Ordering::Relaxed)
    }

    fn default_seek_priming_lead_us(&self) -> u64 {
        self.seek_priming_lead_us.load(Ordering::Relaxed)
    }
}
