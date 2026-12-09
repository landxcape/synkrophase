use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::time::sleep;
use uuid::Uuid;

use crate::clock::sync::ClockSync;
use crate::config::SyncConfig;
use crate::error::{Result, SynkroError};
use crate::protocol::messages::{Envelope, Message, PlaybackAction, PlaybackIntent, serialize};
use crate::session::SessionState;
use crate::sync::controller::{ClockSource, PlaybackControl};

pub struct LeaderAnchorBroadcaster {
    session: Arc<SessionState>,
    clock: Arc<dyn ClockSource>,
    playback: Arc<dyn PlaybackControl>,
    controller: Option<Arc<dyn crate::controller::MediaController>>,
    config: SyncConfig,
}

impl LeaderAnchorBroadcaster {
    pub fn new(
        session: Arc<SessionState>,
        clock: Arc<ClockSync>,
        playback: Arc<dyn PlaybackControl>,
        config: SyncConfig,
    ) -> Self {
        Self {
            session,
            clock,
            playback,
            controller: None,
            config,
        }
    }

    pub fn with_controller(
        mut self,
        controller: Arc<dyn crate::controller::MediaController>,
    ) -> Self {
        self.controller = Some(controller);
        self
    }

    pub async fn build_anchor_envelope(&self, sender: Uuid) -> Result<Envelope> {
        let t_start = self.clock.reference_now();
        let status = if let Some(controller) = &self.controller {
            let state = controller.get_playback_state().await?;
            crate::sync::controller::PlaybackStatus {
                track_id: state.metadata.map(|m| m.title),
                position_us: state.position_us,
                rate: state.rate,
                is_playing: state.is_playing,
            }
        } else {
            self.playback.status()
        };
        let t_end = self.clock.reference_now();
        // Midpoint of the player query gives the most accurate timestamp for the retrieved position
        let sample_time = t_start + (t_end.saturating_sub(t_start)) / 2;

        let message = self
            .session
            .build_sync_anchor_message(sample_time, &status)?;
        if let Message::SyncAnchor(ref anchor) = message {
            self.session.set_current_anchor(anchor.clone());
        }
        Ok(Envelope {
            sender,
            payload: message,
        })
    }

    pub async fn broadcast_once(&self, socket: &UdpSocket, sender: Uuid) -> Result<usize> {
        if !self.session.is_leader() {
            return Err(SynkroError::NotLeader);
        }

        let envelope = self.build_anchor_envelope(sender).await?;
        let bytes = serialize(&envelope)?;
        let mut sent = 0usize;
        for addr in self.session.peer_socket_addrs() {
            socket.send_to(&bytes, addr).await?;
            sent += 1;
        }
        Ok(sent)
    }

    pub async fn run_broadcast_loop(&self, socket: Arc<UdpSocket>, sender: Uuid) -> Result<()> {
        let mut last_sample_ref_time: u64 = self.clock.reference_now();
        let mut last_sample_pos_us: i64 = 0;
        let mut last_track: Option<String> = None;
        let mut last_is_playing: Option<bool> = None;
        let mut last_broadcast_ref_time: u64 = 0;

        loop {
            // Poll cadence: check active player state every 250ms
            sleep(Duration::from_millis(250)).await;

            if !self.session.is_leader() {
                last_sample_ref_time = self.clock.reference_now();
                last_sample_pos_us = 0;
                last_track = None;
                last_is_playing = None;
                last_broadcast_ref_time = 0;
                continue;
            }

            let now_ref = self.clock.reference_now();
            let mut should_broadcast = false;

            if let Some(controller) = &self.controller
                && let Ok(state) = controller.get_playback_state().await
            {
                let current_track = state.metadata.as_ref().map(|m| m.title.clone());
                let mut track_changed = false;

                // Condition 1: Track changed in Spotify / Music!
                if current_track != last_track && last_track.is_some() {
                    track_changed = true;
                    tracing::info!(
                        prev = ?last_track,
                        curr = ?current_track,
                        "Leader track changed in player, broadcasting immediate anchor and track identity"
                    );
                    should_broadcast = true;

                    // Extract and broadcast full TrackIdentity to all room followers
                    if let Ok(Some(track_ident)) = controller.get_track_identity().await {
                        let dispatch_ref_time = now_ref;
                        // Provide 400ms lead time for network transit and follower actuation
                        let target_ref_time = now_ref + 400_000;
                        let transition_env = Envelope {
                            sender,
                            payload: Message::TrackTransition {
                                track: track_ident,
                                target_ref_time,
                                dispatch_ref_time,
                            },
                        };
                        if let Ok(bytes) = serialize(&transition_env) {
                            for addr in self.session.peer_socket_addrs() {
                                let _ = socket.send_to(&bytes, addr).await;
                            }
                        }
                    }
                }

                // Condition 2: Play/pause state changed in player
                if last_is_playing.is_some() && last_is_playing != Some(state.is_playing) {
                    if self
                        .session
                        .check_and_consume_expected_play_pause(state.is_playing)
                    {
                        tracing::debug!(
                            is_playing = state.is_playing,
                            "Leader player play/pause matches expected command; echo suppressed"
                        );
                        last_is_playing = Some(state.is_playing);
                        if state.is_playing {
                            last_sample_ref_time = now_ref;
                            last_sample_pos_us = state.position_us;
                        }
                    } else {
                        tracing::info!(
                            is_playing = state.is_playing,
                            "Leader play/pause state changed, broadcasting immediate anchor and playback intent"
                        );
                        should_broadcast = true;
                        // Reset trajectory baseline upon resuming from pause to prevent false scrub detection
                        if state.is_playing {
                            last_sample_ref_time = now_ref;
                            last_sample_pos_us = state.position_us;
                        }

                        let action = if state.is_playing {
                            PlaybackAction::Play
                        } else {
                            PlaybackAction::Pause
                        };
                        let lead_time_us = if state.is_playing { 200_000 } else { 100_000 };
                        let intent = PlaybackIntent {
                            action,
                            target_ref_time: now_ref + lead_time_us,
                            position_us: state.position_us,
                            track_title: current_track.clone(),
                        };
                        let intent_env = Envelope {
                            sender,
                            payload: Message::Intent(intent),
                        };
                        if let Ok(bytes) = serialize(&intent_env) {
                            for addr in self.session.peer_socket_addrs() {
                                let _ = socket.send_to(&bytes, addr).await;
                            }
                        }
                    }
                }

                // Condition 3: Timeline scrubbed (>1.5s position jump from continuous trajectory).
                // Skip when the track itself changed so resetting position to 0 doesn't emit a bogus Seek.
                if !track_changed
                    && state.is_playing
                    && last_is_playing == Some(true)
                    && last_sample_pos_us > 0
                {
                    let elapsed_ref_us = (now_ref.saturating_sub(last_sample_ref_time) as f64
                        * state.rate as f64) as i64;
                    let expected_pos_us = last_sample_pos_us + elapsed_ref_us;
                    let diff_us = (state.position_us - expected_pos_us).abs();

                    if diff_us > 1_500_000 {
                        if self
                            .session
                            .check_and_consume_expected_seek(state.position_us)
                        {
                            tracing::debug!(
                                jump_ms = diff_us / 1000,
                                "Leader player position jump matches expected seek command; echo suppressed"
                            );
                        } else {
                            tracing::info!(
                                jump_ms = diff_us / 1000,
                                "Leader manual scrub detected in player, broadcasting immediate anchor and seek intent"
                            );
                            should_broadcast = true;

                            let intent = PlaybackIntent {
                                action: PlaybackAction::Seek {
                                    target_position_us: state.position_us,
                                },
                                target_ref_time: now_ref + 200_000,
                                position_us: state.position_us,
                                track_title: current_track.clone(),
                            };
                            let intent_env = Envelope {
                                sender,
                                payload: Message::Intent(intent),
                            };
                            if let Ok(bytes) = serialize(&intent_env) {
                                for addr in self.session.peer_socket_addrs() {
                                    let _ = socket.send_to(&bytes, addr).await;
                                }
                            }
                        }
                    }
                }

                last_sample_ref_time = now_ref;
                last_sample_pos_us = state.position_us;
                last_track = current_track;
                last_is_playing = Some(state.is_playing);
            }

            // Condition 3: Periodic heartbeat anchor (every anchor_broadcast_secs, default 1s)
            let broadcast_interval_us = self.config.anchor_broadcast_secs * 1_000_000;
            if should_broadcast
                || now_ref.saturating_sub(last_broadcast_ref_time) >= broadcast_interval_us
            {
                let _ = self.broadcast_once(&socket, sender).await;
                last_broadcast_ref_time = now_ref;
            }
        }
    }
}
