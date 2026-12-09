use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::UdpSocket;
use uuid::Uuid;

use crate::clock::sync::ClockSync;
use crate::error::{Result, SynkroError};
use crate::protocol::messages::{Envelope, Message, PeerInfo, deserialize, serialize};
use crate::session::SessionState;
use crate::sync::controller::PlaybackControl;
use crate::sync::evaluator::DriftEvaluator;
use crate::sync::scheduler::IntentScheduler;

use crate::protocol::messages::Role;
use crate::tui::AppEvent;
use tokio::sync::mpsc;

pub struct SessionMessageRuntime {
    session: Arc<SessionState>,
    playback: Option<Arc<dyn PlaybackControl>>,
    scheduler: Option<Arc<IntentScheduler>>,
    drift_evaluator: Option<Arc<DriftEvaluator>>,
    controller: Option<Arc<dyn crate::controller::MediaController>>,
    clock: Option<Arc<ClockSync>>,
    event_tx: Option<mpsc::UnboundedSender<AppEvent>>,
}

pub fn print_event(msg: &str) {
    println!("{msg}");
}

impl SessionMessageRuntime {
    pub fn new(session: Arc<SessionState>, _name: String) -> Self {
        Self {
            session,
            playback: None,
            scheduler: None,
            drift_evaluator: None,
            controller: None,
            clock: None,
            event_tx: None,
        }
    }

    pub fn with_event_tx(mut self, event_tx: mpsc::UnboundedSender<AppEvent>) -> Self {
        self.event_tx = Some(event_tx);
        self
    }

    pub fn with_playback(mut self, playback: Arc<dyn PlaybackControl>) -> Self {
        self.playback = Some(playback);
        self
    }

    pub fn with_scheduler(mut self, scheduler: Arc<IntentScheduler>) -> Self {
        self.scheduler = Some(scheduler);
        self
    }

    pub fn with_drift_evaluator(mut self, evaluator: Arc<DriftEvaluator>) -> Self {
        self.drift_evaluator = Some(evaluator);
        self
    }

    pub fn with_controller(
        mut self,
        controller: Arc<dyn crate::controller::MediaController>,
    ) -> Self {
        self.controller = Some(controller);
        self
    }

    pub fn with_clock(mut self, clock: Arc<ClockSync>) -> Self {
        self.clock = Some(clock);
        self
    }

    fn log_system(&self, msg: impl Into<String>) {
        let msg = msg.into();
        if let Some(tx) = &self.event_tx {
            let _ = tx.send(AppEvent::Log {
                source: "System".into(),
                text: msg,
            });
        } else {
            print_event(&msg);
        }
    }

    fn log_chat(&self, source: impl Into<String>, msg: impl Into<String>) {
        let source = source.into();
        let msg = msg.into();
        if let Some(tx) = &self.event_tx {
            let _ = tx.send(AppEvent::Log {
                source: source.clone(),
                text: msg.clone(),
            });
        } else {
            print_event(&format!("[{}]: {}", source, msg));
        }
    }

    fn self_peer_info(&self) -> PeerInfo {
        self.session.self_info()
    }

    pub fn process_message(&self, message: Message) -> Result<()> {
        match self.session.apply_message(message.clone()) {
            Ok(()) => {}
            Err(SynkroError::StaleQueue { .. }) => {}
            Err(err) => return Err(err),
        }

        Ok(())
    }

    pub fn process_envelope(&self, envelope: Envelope) -> Result<()> {
        self.process_message(envelope.payload)
    }

    async fn send_message(
        socket: &UdpSocket,
        sender: Uuid,
        addr: SocketAddr,
        message: Message,
    ) -> Result<()> {
        let envelope = Envelope {
            sender,
            payload: message,
        };
        let bytes = serialize(&envelope)?;
        socket.send_to(&bytes, addr).await?;
        Ok(())
    }

    async fn send_to_peers(&self, socket: &UdpSocket, message: Message) -> Result<()> {
        let envelope = Envelope {
            sender: self.session.self_id(),
            payload: message,
        };
        let bytes = serialize(&envelope)?;
        for addr in self.session.peer_socket_addrs() {
            let _ = socket.send_to(&bytes, addr).await;
        }
        Ok(())
    }

    pub async fn handle_incoming(
        &self,
        socket: &UdpSocket,
        src: SocketAddr,
        envelope: Envelope,
    ) -> Result<()> {
        if envelope.sender == self.session.self_id() {
            // Allow control messages from same device (CLI use case)
            let allowed = matches!(
                envelope.payload,
                Message::Pause { .. }
                    | Message::Resume { .. }
                    | Message::Play { .. }
                    | Message::QueueProposal(_)
                    | Message::Chat { .. }
                    | Message::TransferLeadership { .. }
            );
            if !allowed {
                return Ok(());
            }
        }

        let sender_role = self.session.get_peer_role(&envelope.sender);

        match envelope.payload {
            Message::JoinRequest { room_code, name } => {
                if !room_code.eq_ignore_ascii_case(self.session.room_code()) {
                    self.log_system(format!(
                        "[Warning] Rejected join from {} due to room code mismatch ({} != {})",
                        name,
                        room_code,
                        self.session.room_code()
                    ));
                    return Ok(());
                }

                // Assign Role: preserve existing role on retry; otherwise first joiner is Moderator.
                let assigned_role =
                    if let Some(existing_role) = self.session.get_peer_role(&envelope.sender) {
                        existing_role
                    } else if self.session.peer_ids().is_empty() {
                        Role::Moderator
                    } else {
                        Role::Listener
                    };

                let peer_info = PeerInfo {
                    device_id: envelope.sender,
                    name: name.clone(),
                    clock_offset_us: 0,
                    last_seen: 0,
                    role: assigned_role,
                    session_addr: Some(src),
                    clock_port: crate::cli::args::DEFAULT_CLOCK_PORT,
                };

                self.session.record_peer_heartbeat(peer_info.clone(), src);

                if !self.session.is_leader() {
                    return Ok(());
                }

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Peer joined: {} (Role: {:?})",
                        self.session.display_name(&envelope.sender),
                        assigned_role
                    ));
                }

                let current_anchor = self.session.current_anchor.read().unwrap().clone();
                let current_track = if let Some(ref controller) = self.controller {
                    controller.get_track_identity().await.ok().flatten()
                } else {
                    None
                };

                let mut peer_list = self.session.snapshot().peer_list;
                peer_list.push(self.self_peer_info());
                peer_list.sort_by_key(|peer| peer.device_id);

                let queue_state = self.session.queue_snapshot();
                Self::send_message(
                    socket,
                    self.session.self_id(),
                    src,
                    Message::JoinAccepted {
                        peer_list: peer_list.clone(),
                        queue_state: queue_state.clone(),
                        assigned_role,
                        current_anchor,
                        current_track,
                    },
                )
                .await?;

                // Broadcast PeerJoined to other peers so they add them to their registry immediately
                let joined_env = Envelope {
                    sender: self.session.self_id(),
                    payload: Message::PeerJoined(peer_info.clone()),
                };
                if let Ok(bytes) = serialize(&joined_env) {
                    for (peer_id, entry) in self.session.all_alive_peers() {
                        if peer_id != envelope.sender && peer_id != self.session.self_id() {
                            let _ = socket.send_to(&bytes, entry.addr).await;
                        }
                    }
                }

                // Notify other peers about the new arrival
                let notification_msg = format!("{} joined the room.", name);
                let notification_env = Envelope {
                    sender: self.session.self_id(),
                    payload: Message::Notification {
                        text: notification_msg,
                    },
                };
                if let Ok(bytes) = serialize(&notification_env) {
                    for (peer_id, entry) in self.session.all_alive_peers() {
                        if peer_id != envelope.sender && peer_id != self.session.self_id() {
                            let _ = socket.send_to(&bytes, entry.addr).await;
                        }
                    }
                }
                Ok(())
            }
            Message::JoinAccepted {
                peer_list,
                queue_state,
                assigned_role,
                current_anchor,
                current_track,
            } => {
                self.log_system("Joined room successfully.");
                self.session.accept_join_accepted(
                    envelope.sender,
                    src,
                    peer_list,
                    queue_state,
                    assigned_role,
                );
                if let Some(anchor) = current_anchor.clone() {
                    self.session.accept_sync_anchor(anchor);
                }

                // Initial Playback Reconciliation: if room has a current track or anchor, reconcile local playback
                if let Some(controller) = self.controller.as_ref().map(Arc::clone)
                    && (current_track.is_some() || current_anchor.is_some())
                {
                    let anchor_opt = current_anchor;
                    let clock_opt = self.clock.as_ref().map(Arc::clone);
                    let evaluator_opt = self.drift_evaluator.as_ref().map(Arc::clone);
                    let session_clone = Arc::clone(&self.session);
                    if let Some(ref evaluator) = evaluator_opt {
                        evaluator.enter_buffering(std::time::Duration::from_millis(2500));
                    }
                    if let Some(ref anchor) = anchor_opt {
                        self.session.expect_playback_state(
                            Some(anchor.is_playing),
                            Some(anchor.media_position_us),
                        );
                    }
                    tokio::spawn(async move {
                        if let Some(ref track) = current_track {
                            let _ = controller.load_track(track).await;
                        }
                        if let Some(anchor) = anchor_opt {
                            if anchor.is_playing {
                                session_clone.expect_playback_state(Some(true), None);
                                let _ = controller.play().await;
                                if let Some(clock) = clock_opt {
                                    let now = clock.reference_now();
                                    let elapsed_us = (now.saturating_sub(anchor.reference_time)
                                        as f64
                                        * anchor.playback_rate as f64)
                                        as i64;
                                    let target_pos = anchor.media_position_us + elapsed_us;
                                    session_clone.expect_playback_state(None, Some(target_pos));
                                    let _ = controller.seek_to(target_pos).await;
                                } else {
                                    session_clone.expect_playback_state(
                                        None,
                                        Some(anchor.media_position_us),
                                    );
                                    let _ = controller.seek_to(anchor.media_position_us).await;
                                }
                            } else {
                                session_clone.expect_playback_state(
                                    Some(false),
                                    Some(anchor.media_position_us),
                                );
                                let _ = controller.pause().await;
                                let _ = controller.seek_to(anchor.media_position_us).await;
                            }
                            if let Some(evaluator) = evaluator_opt {
                                evaluator.record_seek(Some(anchor));
                            }
                        }
                    });
                }
                Ok(())
            }
            Message::PeerJoined(info) => {
                if info.device_id != self.session.self_id() {
                    self.session.record_peer_seen(info.clone());
                    self.log_system(format!("{} joined the room.", info.name));
                }
                Ok(())
            }
            Message::PeerLeft(peer_id) => {
                let peer_name = self.session.display_name(&peer_id);
                self.log_system(format!("{} left the room.", peer_name));

                let was_leader = peer_id == self.session.leader_id();

                // If we were leader, forward PeerLeft to all other peers so they prune their registries too
                if self.session.is_leader() {
                    let env = Envelope {
                        sender: self.session.self_id(),
                        payload: Message::PeerLeft(peer_id),
                    };
                    if let Ok(bytes) = serialize(&env) {
                        for (p_id, entry) in self.session.all_alive_peers() {
                            if p_id != peer_id && p_id != self.session.self_id() {
                                let _ = socket.send_to(&bytes, entry.addr).await;
                            }
                        }
                    }
                }

                self.session.remove_peer(&peer_id);

                // If the departing peer was the leader, immediately appoint and elect a successor
                if was_leader && !self.session.is_leader() {
                    let live_infos: Vec<_> = self
                        .session
                        .all_alive_peers()
                        .into_iter()
                        .map(|(_, e)| e.info)
                        .collect();
                    let heir = crate::session::leader::appoint_successor(
                        &live_infos,
                        &self.session.self_info(),
                    );

                    if heir == self.session.self_id() {
                        self.session.promote_to_leader();
                        if let Some(clock) = &self.clock {
                            clock.reset_sync();
                        }
                        self.session.set_clock_offset(0);
                        self.log_system("Host has left. You have been elected as the new Leader!");
                        let envelope = Envelope {
                            sender: self.session.self_id(),
                            payload: Message::LeaderElected(heir),
                        };
                        if let Ok(bytes) = serialize(&envelope) {
                            for addr in self.session.peer_socket_addrs() {
                                let _ = socket.send_to(&bytes, addr).await;
                            }
                        }
                    } else {
                        self.session.recognize_leader(heir);
                        let name = self.session.display_name(&heir);
                        self.log_system(format!(
                            "Host has left. {} is elected as the new Leader.",
                            name
                        ));
                    }
                }

                Ok(())
            }
            Message::Heartbeat { room_code, info } => {
                if !room_code.eq_ignore_ascii_case(self.session.room_code()) {
                    return Ok(());
                }
                self.session
                    .record_peer_heartbeat_non_authoritative(info.clone(), src);
                if info.role == Role::Leader && sender_role != Some(Role::Listener) {
                    if self.session.is_leader() && envelope.sender != self.session.self_id() {
                        // Split-brain detected: two nodes claim to be Leader!
                        // Tie-break deterministically: lowest UUID wins leadership.
                        if envelope.sender < self.session.self_id() {
                            // Remote node has priority; demote local node to Moderator.
                            self.session.demote_from_leader(envelope.sender);
                            let remote_name = self.session.display_name(&envelope.sender);
                            self.log_system(format!(
                                "Dual-leader conflict resolved: recognized {} as Leader. Demoted to Moderator.",
                                remote_name
                            ));
                        } else {
                            // Local node has priority; ignore remote leader assertion.
                            tracing::info!(
                                remote_leader = %envelope.sender,
                                "Ignoring conflicting leader claim from higher UUID peer"
                            );
                        }
                    } else if !self.session.is_leader() {
                        let cur_leader = self.session.leader_id();
                        if cur_leader == envelope.sender {
                            self.session
                                .apply_role_assignment(envelope.sender, Role::Leader);
                        } else if !self.session.is_alive(&cur_leader)
                            || (sender_role != Some(Role::Listener) && envelope.sender < cur_leader)
                        {
                            self.session.recognize_leader(envelope.sender);
                        }
                    }
                }
                Ok(())
            }
            Message::LeaderElected(leader_id) => {
                let cur_leader = self.session.leader_id();
                let authorized = envelope.sender == cur_leader
                    || (envelope.sender == leader_id
                        && (!self.session.is_alive(&cur_leader)
                            || leader_id < cur_leader
                            || sender_role.is_some_and(|r| r >= Role::Moderator)));
                if !authorized {
                    tracing::warn!(
                        sender = %envelope.sender,
                        claimed = %leader_id,
                        "Rejected unauthorized LeaderElected message"
                    );
                    return Ok(());
                }

                if leader_id == self.session.self_id() {
                    self.session.promote_to_leader();
                    if let Some(clock) = &self.clock {
                        clock.reset_sync();
                    }
                    self.session.set_clock_offset(0);
                    self.log_system("You have been elected as the Leader!");
                } else {
                    self.session.recognize_leader(leader_id);
                    let name = self.session.display_name(&leader_id);
                    self.log_system(format!("{} is now the Leader.", name));
                }
                Ok(())
            }
            Message::TransferLeadership { to } => {
                if !self.session.is_leader() {
                    return Ok(());
                }
                if envelope.sender != self.session.self_id() && sender_role != Some(Role::Leader) {
                    tracing::warn!(
                        actor = %envelope.sender,
                        "Rejected unauthorized TransferLeadership request"
                    );
                    return Ok(());
                }
                if to == self.session.self_id() {
                    return Ok(());
                }
                self.session.demote_from_leader(to);
                let new_leader_name = self.session.display_name(&to);
                self.log_system(format!("Leadership transferred to {}", new_leader_name));
                self.send_to_peers(socket, Message::LeaderElected(to))
                    .await?;
                Ok(())
            }
            Message::AssignRole { target, new_role } => {
                if !self.session.is_leader() {
                    return Ok(());
                }
                if let Err(err) = self
                    .session
                    .can_assign_role(envelope.sender, target, new_role)
                {
                    tracing::warn!(
                        actor = %envelope.sender,
                        target = %target,
                        new_role = ?new_role,
                        error = %err,
                        "Unauthorized role assignment rejected"
                    );
                    return Ok(());
                }

                if new_role == Role::Leader {
                    // Leadership transfer
                    self.session.demote_from_leader(target);
                    let name = self.session.display_name(&target);
                    self.log_system(format!("Leadership transferred to {}", name));
                    self.send_to_peers(socket, Message::LeaderElected(target))
                        .await?;
                } else {
                    self.session.apply_role_assignment(target, new_role);
                    let target_name = self.session.display_name(&target);
                    let actor_name = self.session.display_name(&envelope.sender);
                    self.log_system(format!(
                        "{} assigned role [{:?}] to {}",
                        actor_name, new_role, target_name
                    ));

                    // Broadcast assignment to all peers
                    let role_assigned = Message::RoleAssigned {
                        target,
                        new_role,
                        actor: envelope.sender,
                    };
                    self.send_to_peers(socket, role_assigned).await?;
                }
                Ok(())
            }
            Message::RoleAssigned {
                target,
                new_role,
                actor,
            } => {
                if self.session.is_leader() || envelope.sender != self.session.leader_id() {
                    tracing::warn!(
                        sender = %envelope.sender,
                        target = %target,
                        "Rejected unauthorized RoleAssigned message from non-leader"
                    );
                    return Ok(());
                }
                if new_role == Role::Leader {
                    self.session.recognize_leader(target);
                } else {
                    self.session.apply_role_assignment(target, new_role);
                }
                let target_name = self.session.display_name(&target);
                let actor_name = self.session.display_name(&actor);
                self.log_system(format!(
                    "{} assigned role [{:?}] to {}",
                    actor_name, new_role, target_name
                ));
                Ok(())
            }
            Message::TrackTransition {
                track,
                target_ref_time,
                dispatch_ref_time,
            } => {
                // Followers accept track transition from current leader
                if !self.session.is_leader() && envelope.sender == self.session.leader_id() {
                    let title = track.title.clone();
                    let artist = track.artist.clone().unwrap_or_default();
                    self.log_system(format!("Leader changed track to: {} - {}", title, artist));

                    if let Some(scheduler) = &self.scheduler {
                        let scheduler = Arc::clone(scheduler);
                        tokio::spawn(async move {
                            let _ = scheduler
                                .execute_track_transition(
                                    &track,
                                    target_ref_time,
                                    dispatch_ref_time,
                                )
                                .await;
                        });
                    } else if let Some(controller) = &self.controller {
                        let controller = Arc::clone(controller);
                        tokio::spawn(async move {
                            let _ = controller.load_track(&track).await;
                        });
                    }
                }
                Ok(())
            }
            Message::QueueProposal(command) => {
                if !self.session.is_leader() {
                    return Ok(());
                }

                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    let _ = Self::send_message(
                        socket,
                        self.session.self_id(),
                        src,
                        Message::Notification {
                            text: "Permission Denied: Only Moderators can control the queue."
                                .into(),
                        },
                    )
                    .await;
                    return Ok(());
                }

                if envelope.sender != self.session.self_id() {
                    self.session.touch_peer(&envelope.sender, src);
                }

                let updated = self.session.handle_queue_proposal(command.clone())?;

                let action = match command {
                    crate::protocol::messages::QueueCommand::Add(_) => "queued a track",
                    crate::protocol::messages::QueueCommand::Skip => "skipped the current track",
                    crate::protocol::messages::QueueCommand::Remove { .. } => "removed a track",
                };
                let log_msg = format!("{} {}", self.session.display_name(&envelope.sender), action);
                if self.session.role() >= Role::Moderator {
                    self.log_system(&log_msg);
                }
                self.send_to_peers(socket, Message::SystemLog(format!("[System] {}", log_msg)))
                    .await?;

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Queue updated ({} upcoming)",
                        updated.upcoming.len()
                    ));
                }
                self.send_to_peers(socket, Message::QueueUpdate(updated))
                    .await?;
                Ok(())
            }
            Message::QueueUpdate(update) => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                let _ = self.session.accept_queue_update(update);
                Ok(())
            }
            Message::Pause { actor } => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }

                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can control playback."
                                    .into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if self.session.is_leader() && envelope.sender != self.session.self_id() {
                    self.session.touch_peer(&envelope.sender, src);
                }

                if let Some(playback) = &self.playback {
                    playback.pause()?;
                }

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Playback paused by {}",
                        self.session.display_name(&actor)
                    ));
                }

                if self.session.is_leader() {
                    self.send_to_peers(socket, Message::Pause { actor }).await?;
                }
                Ok(())
            }
            Message::Resume { actor } => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }

                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can control playback."
                                    .into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if self.session.is_leader() && envelope.sender != self.session.self_id() {
                    self.session.touch_peer(&envelope.sender, src);
                }

                if let Some(playback) = &self.playback {
                    playback.resume()?;
                }

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Playback resumed by {}",
                        self.session.display_name(&actor)
                    ));
                }

                if self.session.is_leader() {
                    self.send_to_peers(socket, Message::Resume { actor })
                        .await?;
                }
                Ok(())
            }
            Message::Play { actor } => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }

                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can control playback."
                                    .into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if self.session.is_leader() && envelope.sender != self.session.self_id() {
                    self.session.touch_peer(&envelope.sender, src);
                }

                if let Some(playback) = &self.playback {
                    playback.resume()?;
                }

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Playback started by {}",
                        self.session.display_name(&actor)
                    ));
                }

                if self.session.is_leader() {
                    self.send_to_peers(socket, Message::Play { actor }).await?;
                }
                Ok(())
            }
            Message::Skip => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can skip tracks.".into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if let Some(controller) = &self.controller {
                    controller.next_track().await?;
                }
                if self.session.is_leader() {
                    self.send_to_peers(
                        socket,
                        Message::NextTrack {
                            actor: envelope.sender,
                        },
                    )
                    .await?;
                }
                Ok(())
            }
            Message::NextTrack { actor } => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can skip tracks.".into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if let Some(controller) = &self.controller {
                    let _ = controller.next_track().await;
                }

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Next track requested by {}",
                        self.session.display_name(&actor)
                    ));
                }

                if self.session.is_leader() {
                    self.send_to_peers(socket, Message::NextTrack { actor })
                        .await?;
                }
                Ok(())
            }
            Message::PreviousTrack { actor } => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can change tracks."
                                    .into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if let Some(controller) = &self.controller {
                    let _ = controller.previous_track().await;
                }

                if self.session.role() >= Role::Moderator {
                    self.log_system(format!(
                        "Previous track requested by {}",
                        self.session.display_name(&actor)
                    ));
                }

                if self.session.is_leader() {
                    self.send_to_peers(socket, Message::PreviousTrack { actor })
                        .await?;
                }
                Ok(())
            }
            Message::SetVolume { volume, actor } => {
                if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                let role = sender_role.unwrap_or(Role::Listener);
                if role < Role::Moderator {
                    if self.session.is_leader() {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can adjust room volume."
                                    .into(),
                            },
                        )
                        .await;
                    }
                    return Ok(());
                }

                if let Some(controller) = &self.controller {
                    let _ = controller.set_volume(volume).await;
                }

                self.log_system(format!(
                    "Volume synced to {}% by {}",
                    volume,
                    self.session.display_name(&actor)
                ));

                if self.session.is_leader() {
                    self.send_to_peers(socket, Message::SetVolume { volume, actor })
                        .await?;
                }
                Ok(())
            }
            Message::Chat { sender, text, .. } => {
                if envelope.sender != self.session.self_id() {
                    self.session.touch_peer(&envelope.sender, src);
                }

                let display_name = self.session.display_name(&sender);

                if self.session.is_leader() {
                    // Leader formats and broadcasts to all peers
                    let broadcast = Message::ChatBroadcast {
                        sender,
                        display_name: display_name.clone(),
                        text: text.clone(),
                    };
                    self.send_to_peers(socket, broadcast).await?;
                    // Leader also logs locally if not self
                    if sender != self.session.self_id() {
                        self.log_chat(&display_name, &text);
                    }
                }
                Ok(())
            }
            Message::ChatBroadcast {
                sender,
                display_name,
                text,
            } => {
                if envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                // Skip if this broadcast was originally sent by us (we already logged it locally)
                if sender != self.session.self_id() {
                    self.log_chat(&display_name, &text);
                }
                Ok(())
            }
            Message::Notification { text } => {
                if envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                self.log_system(&text);
                Ok(())
            }
            Message::Intent(mut intent) => {
                if self.session.is_leader() && envelope.sender != self.session.self_id() {
                    let role = sender_role.unwrap_or(Role::Listener);
                    if role < Role::Moderator {
                        let _ = Self::send_message(
                            socket,
                            self.session.self_id(),
                            src,
                            Message::Notification {
                                text: "Permission Denied: Only Moderators can control playback."
                                    .into(),
                            },
                        )
                        .await;
                        return Ok(());
                    }

                    // Follower requested an intent! Leader schedules it for T+lead_time on the synced clock
                    let now = if let Some(clock) = &self.clock {
                        clock.reference_now()
                    } else {
                        intent.target_ref_time
                    };
                    intent.target_ref_time = now + crate::cli::args::DEFAULT_LEAD_TIME_US;

                    // If track_title or position is unset, sample the leader's active track
                    if let Some(controller) = &self.controller
                        && let Ok(state) = controller.get_playback_state().await
                    {
                        if intent.track_title.is_none() {
                            intent.track_title = state.metadata.map(|m| m.title);
                        }
                        if matches!(
                            intent.action,
                            crate::protocol::messages::PlaybackAction::Play
                        ) && intent.position_us == 0
                        {
                            intent.position_us = state.position_us;
                        }
                    }

                    // Broadcast scheduled intent to all room peers
                    let broadcast_env = Envelope {
                        sender: self.session.self_id(),
                        payload: Message::Intent(intent.clone()),
                    };
                    if let Ok(bytes) = serialize(&broadcast_env) {
                        for addr in self.session.peer_socket_addrs() {
                            let _ = socket.send_to(&bytes, addr).await;
                        }
                    }
                } else if !self.session.is_leader() && envelope.sender != self.session.leader_id() {
                    return Ok(());
                }

                if let Some(scheduler) = &self.scheduler {
                    let scheduler = Arc::clone(scheduler);
                    let evaluator_opt = self.drift_evaluator.as_ref().map(Arc::clone);
                    tokio::spawn(async move {
                        let _ = scheduler.execute_intent(&intent).await;
                        if let Some(evaluator) = evaluator_opt {
                            evaluator.trigger_immediate();
                        }
                    });
                } else if let Some(evaluator) = &self.drift_evaluator {
                    evaluator.trigger_immediate();
                }
                Ok(())
            }
            Message::SyncAnchor(anchor) => {
                // Leaders are the authoritative timeline reference and never ingest anchors;
                // followers strictly only accept anchors from the current elected leader.
                if self.session.is_leader() || envelope.sender != self.session.leader_id() {
                    return Ok(());
                }
                if !self.session.accept_sync_anchor(anchor.clone()) {
                    // Out-of-order anchor delayed in transit; drop to prevent timeline rewind
                    if let Some(clock) = &self.clock {
                        clock.record_stale_anchor_drop();
                    }
                    tracing::debug!(
                        ref_time = anchor.reference_time,
                        "Dropped out-of-order SyncAnchor packet"
                    );
                    return Ok(());
                }
                if let Some(evaluator) = &self.drift_evaluator {
                    evaluator.trigger_immediate();
                }
                Ok(())
            }
            Message::SystemLog(text) => {
                if self.session.is_leader() || envelope.sender == self.session.leader_id() {
                    self.log_system(text);
                }
                Ok(())
            }
            message => {
                // Best-effort application message handling. Stale queue updates should not
                // stop the receive loop.
                match self.session.apply_message(message) {
                    Ok(()) => {}
                    Err(SynkroError::StaleQueue { .. }) => {}
                    Err(err) => return Err(err),
                }

                Ok(())
            }
        }
    }

    pub async fn run_receive_loop(&self, socket: Arc<UdpSocket>) -> Result<()> {
        let mut buf = [0u8; 8 * 1024];
        loop {
            let (len, src) = socket.recv_from(&mut buf).await?;
            let Ok(envelope) = deserialize(&buf[..len]) else {
                continue;
            };

            // Never let a bad packet kill the runtime loop.
            let _ = self.handle_incoming(&socket, src, envelope).await;
        }
    }
}

pub use crate::session::broadcaster::LeaderAnchorBroadcaster;
