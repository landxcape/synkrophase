use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::Instant;

use super::{MediaController, PlaybackState, TrackMetadata};
use crate::error::{Result, SynkroError};
use crate::protocol::messages::TrackIdentity;

const PLAYER_AUTO: u8 = 0;
const PLAYER_SPOTIFY: u8 = 1;
const PLAYER_MUSIC: u8 = 2;

// Default initial assumption for macOS osascript execution is ~150ms
const DEFAULT_OSASCRIPT_DELAY_US: u64 = 150_000;
const STATE_CACHE_TTL_MS: u128 = 100;

pub fn escape_applescript_str(input: &str) -> String {
    input
        .chars()
        .filter(|c| !matches!(c, '\r' | '\n' | '\0'))
        .flat_map(|c| match c {
            '\\' => ['\\', '\\'].into_iter().take(2),
            '"' => ['\\', '"'].into_iter().take(2),
            other => [other, '\0'].into_iter().take(1),
        })
        .collect()
}

pub fn normalize_spotify_uri(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let track_id = if let Some(rest) = trimmed.strip_prefix("spotify:track:") {
        rest.split(['?', '&', '/']).next().unwrap_or("")
    } else {
        let rest = trimmed
            .strip_prefix("https://open.spotify.com/track/")
            .or_else(|| trimmed.strip_prefix("http://open.spotify.com/track/"))?;
        rest.split(['?', '&', '/', '#']).next().unwrap_or("")
    };

    if track_id.is_empty() || !track_id.chars().all(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    Some(format!("spotify:track:{track_id}"))
}

#[derive(Debug, Clone)]
pub struct MacOsMediaController {
    last_player: Arc<AtomicU8>,
    actuation_delay_us: Arc<AtomicU64>,
    state_cache: Arc<tokio::sync::Mutex<Option<(Instant, PlaybackState)>>>,
}

impl Default for MacOsMediaController {
    fn default() -> Self {
        Self::new()
    }
}

impl MacOsMediaController {
    pub fn new() -> Self {
        Self {
            last_player: Arc::new(AtomicU8::new(PLAYER_AUTO)),
            actuation_delay_us: Arc::new(AtomicU64::new(DEFAULT_OSASCRIPT_DELAY_US)),
            state_cache: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    async fn invalidate_cache(&self) {
        *self.state_cache.lock().await = None;
    }

    fn record_actuation_time(&self, elapsed_us: u64) {
        // Exponential moving average: new_delay = (prev * 8 + elapsed * 2) / 10
        let prev = self.actuation_delay_us.load(Ordering::Relaxed);
        let updated = (prev * 8 + elapsed_us * 2) / 10;
        self.actuation_delay_us.store(updated, Ordering::Relaxed);
    }

    fn run_osascript(script: &str) -> std::result::Result<String, std::io::Error> {
        let output = Command::new("osascript").arg("-e").arg(script).output()?;

        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
        } else {
            Err(std::io::Error::other(
                String::from_utf8_lossy(&output.stderr).trim().to_string(),
            ))
        }
    }

    fn query_active_player(&self) -> Result<PlaybackState> {
        let last = self.last_player.load(Ordering::Acquire);
        let script = format!(
            r#"
            set sRunning to false
            set mRunning to false
            set sPlaying to false
            set mPlaying to false
            set sHasTrack to false
            set mHasTrack to false
            set sState to ""
            set mState to ""
            set frontApp to ""

            tell application "System Events"
                try
                    set frontApp to name of first application process whose frontmost is true
                on error errMsg number errNum
                    if errNum is -1743 then return "error|||-1743|||" & errMsg
                end try
            end tell

            if application "Spotify" is running then
                set sRunning to true
                try
                    tell application "Spotify"
                        set sState to (player state as string)
                        if sState is "playing" then set sPlaying to true
                        if name of current track is not "" then set sHasTrack to true
                    end tell
                on error errMsg number errNum
                    if errNum is -1743 then return "error|||-1743|||" & errMsg
                end try
            end if

            if application "Music" is running then
                set mRunning to true
                try
                    tell application "Music"
                        set mState to (player state as string)
                        if mState is "playing" then set mPlaying to true
                        if name of current track is not "" then set mHasTrack to true
                    end tell
                on error errMsg number errNum
                    if errNum is -1743 then return "error|||-1743|||" & errMsg
                end try
            end if

            set pickApp to ""

            -- 1. Actively playing player takes precedence
            if mPlaying and not sPlaying then
                set pickApp to "music"
            else if sPlaying and not mPlaying then
                set pickApp to "spotify"
            else if mPlaying and sPlaying then
                if frontApp is "Music" then
                    set pickApp to "music"
                else if frontApp is "Spotify" then
                    set pickApp to "spotify"
                else if {last} = 2 then
                    set pickApp to "music"
                else
                    set pickApp to "spotify"
                end if

            -- 2. Respect last active player if running with loaded track
            else if {last} = 2 and mRunning and (mHasTrack or not sHasTrack) then
                set pickApp to "music"
            else if {last} = 1 and sRunning and (sHasTrack or not mHasTrack) then
                set pickApp to "spotify"

            -- 3. Loaded track tie-breaker
            else if mHasTrack and not sHasTrack then
                set pickApp to "music"
            else if sHasTrack and not mHasTrack then
                set pickApp to "spotify"

            -- 4. Frontmost focused application tie-breaker
            else if frontApp is "Music" and mRunning then
                set pickApp to "music"
            else if frontApp is "Spotify" and sRunning then
                set pickApp to "spotify"

            -- 5. Fallback to whichever is running
            else if mRunning and not sRunning then
                set pickApp to "music"
            else if sRunning and not mRunning then
                set pickApp to "spotify"
            else if {last} = 2 and mRunning then
                set pickApp to "music"
            else if mRunning then
                set pickApp to "music"
            else if sRunning then
                set pickApp to "spotify"
            end if

            if pickApp is "music" then
                tell application "Music"
                    try
                        set pPosMs to round ((player position) * 1000)
                        set tName to name of current track
                        set tArtist to artist of current track
                        set tAlbum to album of current track
                        set tDurMs to round ((duration of current track) * 1000)
                        return "music|||" & mState & "|||" & (pPosMs as string) & "|||" & tName & "|||" & tArtist & "|||" & tAlbum & "|||" & (tDurMs as string)
                    on error errMsg number errNum
                        if errNum is -1743 then return "error|||-1743|||" & errMsg
                        return "music|||" & mState & "|||0||||||||||||0"
                    end try
                end tell
            else if pickApp is "spotify" then
                tell application "Spotify"
                    try
                        set pPosMs to round ((player position) * 1000)
                        set tName to name of current track
                        set tArtist to artist of current track
                        set tAlbum to album of current track
                        set tDurMs to round (duration of current track)
                        return "spotify|||" & sState & "|||" & (pPosMs as string) & "|||" & tName & "|||" & tArtist & "|||" & tAlbum & "|||" & (tDurMs as string)
                    on error errMsg number errNum
                        if errNum is -1743 then return "error|||-1743|||" & errMsg
                        return "spotify|||" & sState & "|||0||||||||||||0"
                    end try
                end tell
            else
                return "none"
            end if
            "#
        );

        let output =
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
        if let Some(err_rest) = output.strip_prefix("error|||") {
            return Err(SynkroError::MediaControl(err_rest.to_string()));
        }
        if output == "none" || output.is_empty() {
            return Ok(PlaybackState::default());
        }

        let Some((player_id, state)) = Self::parse_script_output_ms(&output) else {
            return Ok(PlaybackState::default());
        };
        self.last_player.store(player_id, Ordering::Release);
        Ok(state)
    }

    pub fn parse_script_output_ms(output: &str) -> Option<(u8, PlaybackState)> {
        Self::parse_script_output_inner(output, true)
    }

    pub fn parse_script_output(output: &str) -> Option<(u8, PlaybackState)> {
        Self::parse_script_output_inner(output, false)
    }

    fn parse_script_output_inner(output: &str, millis: bool) -> Option<(u8, PlaybackState)> {
        let parts: Vec<&str> = output.split("|||").collect();
        if parts.len() < 7 {
            return None;
        }

        let player_id = match parts[0] {
            "spotify" => PLAYER_SPOTIFY,
            "music" => PLAYER_MUSIC,
            _ => PLAYER_AUTO,
        };

        let is_playing = parts[1].eq_ignore_ascii_case("playing");
        let parse_num =
            |s: &str| -> f64 { s.trim().replace(',', ".").parse::<f64>().unwrap_or(0.0) };
        let pos_val = parse_num(parts[2]);
        let position_us = if millis {
            (pos_val * 1_000.0).round() as i64
        } else {
            (pos_val * 1_000_000.0).round() as i64
        };

        let dur_raw = parts[parts.len() - 1];
        let album_raw = parts[parts.len() - 2];
        let artist_raw = parts[parts.len() - 3];
        let title_raw = parts[3..parts.len() - 3].join("|||");

        let clean_opt = |s: &str| -> Option<String> {
            let t = s.trim();
            if t.is_empty() || t == "missing value" {
                None
            } else {
                Some(t.to_string())
            }
        };

        let dur_val = parse_num(dur_raw);
        let duration_us = if dur_val > 0.0 {
            Some(if millis {
                (dur_val * 1_000.0).round() as u64
            } else {
                (dur_val * 1_000_000.0).round() as u64
            })
        } else {
            None
        };

        let metadata = clean_opt(&title_raw).map(|title| TrackMetadata {
            title,
            artist: clean_opt(artist_raw),
            album: clean_opt(album_raw),
            duration_us,
        });

        Some((
            player_id,
            PlaybackState {
                is_playing,
                position_us,
                rate: 1.0,
                metadata,
            },
        ))
    }

    fn action_script(&self, action_cmd: &str) -> String {
        let last = self.last_player.load(Ordering::Acquire);
        format!(
            r#"
            set prevProc to ""
            tell application "System Events"
                try
                    set prevProc to name of first application process whose frontmost is true
                end try
            end tell

            set sPlaying to false
            set mPlaying to false

            if application "Spotify" is running then
                try
                    tell application "Spotify" to set sPlaying to (player state is playing)
                end try
            end if

            if application "Music" is running then
                try
                    tell application "Music" to set mPlaying to (player state is playing)
                end try
            end if

            set pickApp to ""
            if mPlaying and not sPlaying then
                set pickApp to "music"
            else if sPlaying and not mPlaying then
                set pickApp to "spotify"
            else if mPlaying and sPlaying then
                if prevProc is "Music" then
                    set pickApp to "music"
                else if prevProc is "Spotify" then
                    set pickApp to "spotify"
                else if {last} = 2 then
                    set pickApp to "music"
                else
                    set pickApp to "spotify"
                end if
            else if {last} = 2 and application "Music" is running then
                set pickApp to "music"
            else if {last} = 1 and application "Spotify" is running then
                set pickApp to "spotify"
            else if prevProc is "Music" and application "Music" is running then
                set pickApp to "music"
            else if prevProc is "Spotify" and application "Spotify" is running then
                set pickApp to "spotify"
            else if application "Music" is running and not application "Spotify" is running then
                set pickApp to "music"
            else if application "Spotify" is running and not application "Music" is running then
                set pickApp to "spotify"
            else if application "Music" is running then
                set pickApp to "music"
            else if application "Spotify" is running then
                set pickApp to "spotify"
            end if

            if pickApp is "music" then
                tell application "Music" to {action_cmd}
            else if pickApp is "spotify" then
                tell application "Spotify" to {action_cmd}
            end if

            if prevProc is not "" and prevProc is not "Spotify" and prevProc is not "Music" then
                delay 0.05
                try
                    tell application "System Events" to set frontmost of process prevProc to true
                end try
            end if
            "#
        )
    }
}

#[async_trait::async_trait]
impl MediaController for MacOsMediaController {
    async fn get_playback_state(&self) -> Result<PlaybackState> {
        let mut cache_guard = self.state_cache.lock().await;
        if let Some((fetched_at, ref cached)) = *cache_guard
            && fetched_at.elapsed().as_millis() < STATE_CACHE_TTL_MS
        {
            return Ok(cached.clone());
        }

        let this = self.clone();
        let state = tokio::task::spawn_blocking(move || this.query_active_player())
            .await
            .map_err(|e| SynkroError::MediaControl(e.to_string()))??;
        *cache_guard = Some((Instant::now(), state.clone()));
        Ok(state)
    }

    async fn get_track_identity(&self) -> Result<Option<TrackIdentity>> {
        let last = self.last_player.load(Ordering::Acquire);
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let script = format!(
                r#"
                set sRunning to false
                set mRunning to false
                set sPlaying to false
                set mPlaying to false
                set frontApp to ""

                tell application "System Events"
                    try
                        set frontApp to name of first application process whose frontmost is true
                    end try
                end tell

                if application "Spotify" is running then
                    set sRunning to true
                    try
                        tell application "Spotify" to set sPlaying to (player state is playing)
                    end try
                end if

                if application "Music" is running then
                    set mRunning to true
                    try
                        tell application "Music" to set mPlaying to (player state is playing)
                    end try
                end if

                set pickApp to ""
                if mPlaying and not sPlaying then
                    set pickApp to "music"
                else if sPlaying and not mPlaying then
                    set pickApp to "spotify"
                else if mPlaying and sPlaying then
                    if frontApp is "Music" then
                        set pickApp to "music"
                    else if frontApp is "Spotify" then
                        set pickApp to "spotify"
                    else if {last} = 2 then
                        set pickApp to "music"
                    else
                        set pickApp to "spotify"
                    end if
                else if {last} = 2 and mRunning then
                    set pickApp to "music"
                else if {last} = 1 and sRunning then
                    set pickApp to "spotify"
                else if frontApp is "Music" and mRunning then
                    set pickApp to "music"
                else if frontApp is "Spotify" and sRunning then
                    set pickApp to "spotify"
                else if mRunning and not sRunning then
                    set pickApp to "music"
                else if sRunning and not mRunning then
                    set pickApp to "spotify"
                else if mRunning then
                    set pickApp to "music"
                else if sRunning then
                    set pickApp to "spotify"
                end if

                if pickApp is "spotify" then
                    try
                        tell application "Spotify"
                            set sId to id of current track
                            set sName to name of current track
                            set sArtist to artist of current track
                            set sAlbum to album of current track
                            set sDurMs to round (duration of current track)
                            return "spotify|||" & sId & "|||" & sName & "|||" & sArtist & "|||" & sAlbum & "|||" & (sDurMs as string)
                        end tell
                    end try
                else if pickApp is "music" then
                    try
                        tell application "Music"
                            set mName to name of current track
                            set mArtist to artist of current track
                            set mAlbum to album of current track
                            set mDurMs to round ((duration of current track) * 1000)
                            return "music||||||" & mName & "|||" & mArtist & "|||" & mAlbum & "|||" & (mDurMs as string)
                        end tell
                    end try
                end if
                return "none"
                "#
            );

            let out = Self::run_osascript(&script)
                .map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            if out == "none" || out.is_empty() {
                return Ok(None);
            }

            let parts: Vec<&str> = out.split("|||").collect();
            if parts.len() < 6 {
                return Ok(None);
            }

            let player = parts[0];
            if player == "music" {
                this.last_player.store(PLAYER_MUSIC, Ordering::Release);
            } else if player == "spotify" {
                this.last_player.store(PLAYER_SPOTIFY, Ordering::Release);
            }

            let id = parts[1];
            let dur_raw = parts[parts.len() - 1];
            let album_raw = parts[parts.len() - 2];
            let artist_raw = parts[parts.len() - 3];
            let title = parts[2..parts.len() - 3].join("|||");
            if title.trim().is_empty() {
                return Ok(None);
            }
            let artist = if artist_raw.is_empty() || artist_raw == "missing value" {
                None
            } else {
                Some(artist_raw.to_string())
            };
            let album = if album_raw.is_empty() || album_raw == "missing value" {
                None
            } else {
                Some(album_raw.to_string())
            };
            let duration_ms: f64 = dur_raw.trim().replace(',', ".").parse().unwrap_or(0.0);
            let duration_us = if duration_ms > 0.0 {
                Some((duration_ms * 1_000.0).round() as u64)
            } else {
                None
            };

            let (spotify_uri, apple_music_id) = if player == "spotify" {
                (normalize_spotify_uri(id), None)
            } else {
                (None, Some(title.clone()))
            };

            Ok(Some(TrackIdentity {
                title,
                artist,
                album,
                spotify_uri,
                apple_music_id,
                duration_us,
            }))
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn load_track(&self, track: &TrackIdentity) -> Result<()> {
        self.invalidate_cache().await;
        let last = self.last_player.load(Ordering::Acquire);
        let track = track.clone();
        tokio::task::spawn_blocking(move || {
            let title_escaped = escape_applescript_str(&track.title);
            let artist_escaped = escape_applescript_str(track.artist.as_deref().unwrap_or(""));
            let spotify_uri_escaped = track
                .spotify_uri
                .as_deref()
                .and_then(normalize_spotify_uri)
                .map(|u| escape_applescript_str(&u))
                .unwrap_or_default();

            let music_lookup_block = if !artist_escaped.is_empty() {
                format!(
                    r#"
                    try
                        play (first track whose name is "{title_escaped}" and artist is "{artist_escaped}")
                    on error
                        play (first track whose name is "{title_escaped}")
                    end try
                    "#
                )
            } else {
                format!(r#"play (first track whose name is "{title_escaped}")"#)
            };

            let search_query = if artist_escaped.is_empty() {
                title_escaped.clone()
            } else {
                format!("{title_escaped} {artist_escaped}")
            };

            let script = format!(
                r#"
                set prevProc to ""
                tell application "System Events"
                    try
                        set prevProc to name of first application process whose frontmost is true
                    end try
                end tell

                set sRunning to false
                set mRunning to false
                set sPlaying to false
                set mPlaying to false

                if application "Spotify" is running then
                    set sRunning to true
                    try
                        tell application "Spotify" to set sPlaying to (player state is playing)
                    end try
                end if

                if application "Music" is running then
                    set mRunning to true
                    try
                        tell application "Music" to set mPlaying to (player state is playing)
                    end try
                end if

                set targetApp to ""
                if mPlaying and not sPlaying then
                    set targetApp to "music"
                else if sPlaying and not mPlaying then
                    set targetApp to "spotify"
                else if mPlaying and sPlaying then
                    if prevProc is "Music" then
                        set targetApp to "music"
                    else if prevProc is "Spotify" then
                        set targetApp to "spotify"
                    else if {last} = 2 then
                        set targetApp to "music"
                    else
                        set targetApp to "spotify"
                    end if
                else if {last} = 2 and mRunning then
                    set targetApp to "music"
                else if {last} = 1 and sRunning then
                    set targetApp to "spotify"
                else if prevProc is "Music" and mRunning then
                    set targetApp to "music"
                else if prevProc is "Spotify" and sRunning then
                    set targetApp to "spotify"
                else if mRunning and not sRunning then
                    set targetApp to "music"
                else if sRunning and not mRunning then
                    set targetApp to "spotify"
                else if mRunning then
                    set targetApp to "music"
                else if sRunning then
                    set targetApp to "spotify"
                end if

                if targetApp is "music" then
                    try
                        tell application "Music"
                            {music_lookup_block}
                        end tell
                    end try
                else if targetApp is "spotify" then
                    set sWasVis to true
                    tell application "System Events"
                        try
                            set sWasVis to visible of process "Spotify"
                        end try
                    end tell

                    try
                        tell application "Spotify"
                            if "{spotify_uri_escaped}" is not "" then
                                play track "{spotify_uri_escaped}"
                            else
                                play track ("spotify:search:" & "{search_query}")
                            end if
                        end tell
                    end try

                    tell application "System Events"
                        if not sWasVis then
                            try
                                set visible of process "Spotify" to false
                            end try
                        end if
                    end tell
                end if

                if prevProc is not "" and prevProc is not "Spotify" and prevProc is not "Music" then
                    delay 0.05
                    try
                        tell application "System Events" to set frontmost of process prevProc to true
                    end try
                end if
                "#
            );

            Self::run_osascript(&script)
                .map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn play(&self) -> Result<()> {
        self.invalidate_cache().await;
        let script = self.action_script("play");
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn pause(&self) -> Result<()> {
        self.invalidate_cache().await;
        let script = self.action_script("pause");
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn seek_to(&self, position_us: i64) -> Result<()> {
        self.invalidate_cache().await;
        let seconds = (position_us.max(0) as f64) / 1_000_000.0;
        let script = self.action_script(&format!("set player position to {seconds:.3}"));
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            this.record_actuation_time(start.elapsed().as_micros() as u64);
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn set_rate(&self, _rate: f32) -> Result<()> {
        // macOS AppleScript players do not support continuous pitch/rate shifting.
        // Returning Ok(()) allows the caller to use micro-seek fallback if drift is detected.
        Ok(())
    }

    async fn next_track(&self) -> Result<()> {
        self.invalidate_cache().await;
        let script = self.action_script("next track");
        tokio::task::spawn_blocking(move || {
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn previous_track(&self) -> Result<()> {
        self.invalidate_cache().await;
        let script = self.action_script("previous track");
        tokio::task::spawn_blocking(move || {
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn get_volume(&self) -> Result<u8> {
        tokio::task::spawn_blocking(|| {
            let out = Self::run_osascript("output volume of (get volume settings)")
                .map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            out.trim()
                .parse::<u8>()
                .map_err(|e| SynkroError::MediaControl(e.to_string()))
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    async fn set_volume(&self, volume: u8) -> Result<()> {
        let vol = volume.min(100);
        tokio::task::spawn_blocking(move || {
            let script = format!("set volume output volume {}", vol);
            Self::run_osascript(&script).map_err(|e| SynkroError::MediaControl(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| SynkroError::MediaControl(e.to_string()))?
    }

    fn estimated_actuation_delay_us(&self) -> u64 {
        self.actuation_delay_us.load(Ordering::Relaxed)
    }

    fn default_seek_priming_lead_us(&self) -> u64 {
        120_000
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_applescript_str() {
        let input = "Say \"Hi\" \\\r\n\0World";
        assert_eq!(escape_applescript_str(input), "Say \\\"Hi\\\" \\\\World");
    }

    #[test]
    fn test_normalize_spotify_uri() {
        assert_eq!(
            normalize_spotify_uri("spotify:track:4uLU6hMCjMI75M1A2tKUQC?si=123"),
            Some("spotify:track:4uLU6hMCjMI75M1A2tKUQC".to_string())
        );
        assert_eq!(
            normalize_spotify_uri(
                "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC?si=abc#t=10"
            ),
            Some("spotify:track:4uLU6hMCjMI75M1A2tKUQC".to_string())
        );
        assert_eq!(normalize_spotify_uri("spotify:track:bad-id!"), None);
        assert_eq!(normalize_spotify_uri("https://example.com/track/123"), None);
    }

    #[test]
    fn test_parse_script_output_ms_and_comma_locale() {
        let out = "spotify|||playing|||12345,5|||Midnight \"City\"|||M83|||Hurry Up|||243000";
        let (player, state) = MacOsMediaController::parse_script_output_ms(out).unwrap();
        assert_eq!(player, PLAYER_SPOTIFY);
        assert!(state.is_playing);
        assert_eq!(state.position_us, 12_345_500);
        let meta = state.metadata.unwrap();
        assert_eq!(meta.title, "Midnight \"City\"");
        assert_eq!(meta.artist.as_deref(), Some("M83"));
        assert_eq!(meta.duration_us, Some(243_000_000));

        // Empty title collapses metadata to None
        let empty = "music|||paused|||0||||||||||||0";
        let (m_player, m_state) = MacOsMediaController::parse_script_output_ms(empty).unwrap();
        assert_eq!(m_player, PLAYER_MUSIC);
        assert!(!m_state.is_playing);
        assert!(m_state.metadata.is_none());
    }
}
