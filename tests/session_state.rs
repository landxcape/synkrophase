use std::sync::Arc;
use std::thread;
use std::time::Duration;

use synkrophase::protocol::messages::{
    Message, PeerInfo, QueueCommand, QueueState, SyncAnchor, Track,
};
use synkrophase::session::{SessionSnapshot, SessionState};
use synkrophase::sync::controller::PlaybackStatus;
use uuid::Uuid;

fn track(id: &str) -> Track {
    Track {
        id: id.into(),
        youtube_url: format!("https://youtube.com/watch?v={id}"),
        title: format!("Track {id}"),
        requested_by: Uuid::nil(),
    }
}

fn peer_info(id: Uuid) -> PeerInfo {
    PeerInfo {
        device_id: id,
        name: "TestUser".to_string(),
        clock_offset_us: 0,
        last_seen: 0,
        role: synkrophase::protocol::messages::Role::Listener,
        session_addr: None,
        clock_port: 5870,
    }
}

#[test]
fn join_accepted_initializes_peer_session() {
    let leader_id = Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap();
    let self_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap();
    let queue_state = QueueState {
        version: 4,
        current: Some(track("current")),
        upcoming: vec![track("next")],
    };

    let session = SessionState::from_join(
        "ROOM42".into(),
        self_id,
        "Self".into(),
        leader_id,
        "127.0.0.1:8080".parse().unwrap(),
        vec![peer_info(leader_id)],
        queue_state.clone(),
    );

    assert!(!session.is_leader());
    assert_eq!(session.leader_id(), leader_id);
    assert_eq!(session.queue_snapshot(), queue_state);
    assert_eq!(session.peer_ids(), vec![leader_id]);
}

#[test]
fn heartbeat_expiry_re_elects_lowest_live_peer() {
    let old_leader = Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap();
    let self_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let peer_two = Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap();

    let session = SessionState::from_join(
        "ROOM42".into(),
        self_id,
        "Self".into(),
        old_leader,
        "127.0.0.1:8080".parse().unwrap(),
        vec![peer_info(old_leader), peer_info(peer_two)],
        QueueState::default(),
    );

    thread::sleep(Duration::from_millis(50));
    session.record_peer_heartbeat(peer_info(peer_two), "127.0.0.1:8081".parse().unwrap());

    let (expired, heir) = session.prune_and_appoint(Duration::from_millis(20));

    assert_eq!(expired, vec![old_leader]);
    assert_eq!(heir, self_id);
}

#[test]
fn peer_registry_is_thread_safe_under_concurrent_updates() {
    let session = Arc::new(SessionState::new_leader(
        "ROOM42".into(),
        Uuid::new_v4(),
        "Leader".into(),
    ));

    let p1 = Uuid::new_v4();
    let p2 = Uuid::new_v4();

    let s1 = Arc::clone(&session);
    let h1 = thread::spawn(move || {
        for _ in 0..50 {
            s1.record_peer_heartbeat(peer_info(p1), "127.0.0.1:8001".parse().unwrap());
        }
    });

    let s2 = Arc::clone(&session);
    let h2 = thread::spawn(move || {
        for _ in 0..50 {
            s2.record_peer_heartbeat(peer_info(p2), "127.0.0.1:8002".parse().unwrap());
        }
    });

    h1.join().unwrap();
    h2.join().unwrap();

    let mut ids = session.peer_ids();
    ids.sort();

    let mut expected = vec![p1, p2];
    expected.sort();
    assert_eq!(ids, expected);
}

#[test]
fn queue_proposals_reject_non_leader_callers() {
    let self_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap();
    let session = SessionState::from_join(
        "ROOM42".into(),
        self_id,
        "Self".into(),
        Uuid::new_v4(),
        "127.0.0.1:8080".parse().unwrap(),
        vec![],
        QueueState::default(),
    );

    let result = session.handle_queue_proposal(QueueCommand::Add(track("one")));
    assert!(result.is_err());
}

#[test]
fn queue_proposals_succeed_for_leader() {
    let session = SessionState::new_leader("ROOM42".into(), Uuid::new_v4(), "Leader".into());
    let state = session
        .handle_queue_proposal(QueueCommand::Add(track("one")))
        .unwrap();

    assert_eq!(state.version, 1);
    assert_eq!(state.current.as_ref().map(|t| t.id.as_str()), Some("one"));
}

#[test]
fn concurrent_heartbeats_maintain_distinct_peers() {
    let session = Arc::new(SessionState::new_leader(
        "ROOM42".into(),
        Uuid::new_v4(),
        "Leader".into(),
    ));

    let mut handles = vec![];
    for name in ["one", "two"] {
        let s = Arc::clone(&session);
        handles.push(thread::spawn(move || {
            let info = PeerInfo {
                device_id: Uuid::new_v4(),
                name: name.to_string(),
                clock_offset_us: 0,
                last_seen: 0,
                role: synkrophase::protocol::messages::Role::Listener,
                session_addr: None,
                clock_port: 5870,
            };
            s.record_peer_heartbeat(info, "127.0.0.1:9000".parse().unwrap());
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let mut names: Vec<_> = session
        .all_alive_peers()
        .into_iter()
        .map(|(_, e)| e.info.name)
        .collect();
    names.sort();
    assert_eq!(names, vec!["one".to_string(), "two".to_string()]);
}

#[test]
fn leader_snapshot_preserves_last_queue_state_for_handoff() {
    let leader_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let session = SessionState::new_leader("ROOM42".into(), leader_id, "Leader".into());
    session
        .handle_queue_proposal(QueueCommand::Add(track("one")))
        .unwrap();

    let snapshot = session.snapshot();

    assert_eq!(
        snapshot,
        SessionSnapshot {
            room_code: "ROOM42".into(),
            leader_id,
            peer_list: vec![],
            queue_state: QueueState {
                version: 1,
                current: Some(track("one")),
                upcoming: vec![],
            },
        }
    );
}

#[test]
fn apply_message_updates_sync_anchor_state() {
    let self_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap();
    let leader_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let session = SessionState::from_join(
        "ROOM42".into(),
        self_id,
        "Self".into(),
        leader_id,
        "127.0.0.1:8080".parse().unwrap(),
        vec![],
        QueueState::default(),
    );

    let anchor = SyncAnchor {
        reference_time: 10_000,
        media_position_us: 20_000,
        playback_rate: 1.02,
        is_playing: true,
        track_title: None,
    };

    session
        .apply_message(Message::SyncAnchor(anchor.clone()))
        .unwrap();

    assert_eq!(session.latest_sync_anchor(), Some(anchor));
}

#[test]
fn leader_builds_sync_anchor_message_from_playback_status() {
    let leader_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let session = SessionState::new_leader("ROOM42".into(), leader_id, "TestUser".to_string());
    let status = PlaybackStatus {
        track_id: Some("track-1".into()),
        position_us: 111_000,
        rate: 0.98,
        is_playing: true,
    };

    let message = session.build_sync_anchor_message(123_000, &status).unwrap();
    assert_eq!(
        message,
        Message::SyncAnchor(SyncAnchor {
            reference_time: 123_000,
            media_position_us: 111_000,
            playback_rate: 0.98,
            is_playing: true,
            track_title: Some("track-1".into()),
        })
    );
}

#[tokio::test]
async fn test_dual_leader_demotes_higher_uuid() {
    let lower_leader = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let higher_leader = Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap();

    let session = std::sync::Arc::new(SessionState::new_leader(
        "ROOM42".into(),
        higher_leader,
        "HigherHost".into(),
    ));

    assert!(session.is_leader());

    let runtime = synkrophase::session::runtime::SessionMessageRuntime::new(
        session.clone(),
        "HigherHost".into(),
    );

    let socket = std::sync::Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());

    let heartbeat = synkrophase::protocol::messages::Envelope {
        sender: lower_leader,
        payload: Message::Heartbeat {
            room_code: "ROOM42".into(),
            info: synkrophase::protocol::messages::PeerInfo {
                device_id: lower_leader,
                name: "LowerHost".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: synkrophase::protocol::messages::Role::Leader,
                session_addr: None,
                clock_port: 5870,
            },
        },
    };

    let src = "127.0.0.1:9999".parse().unwrap();

    runtime
        .handle_incoming(&socket, src, heartbeat)
        .await
        .unwrap();

    // Higher UUID should have demoted itself to Moderator
    assert!(!session.is_leader());
    assert_eq!(
        session.role(),
        synkrophase::protocol::messages::Role::Moderator
    );
    assert_eq!(session.leader_id(), lower_leader);
}

#[test]
fn test_role_rbac_hierarchy_rules() {
    let leader_id = Uuid::new_v4();
    let mod_id = Uuid::new_v4();
    let listener_id = Uuid::new_v4();

    let session = SessionState::new_leader("ROOM42".into(), leader_id, "Leader".into());
    session.record_peer_heartbeat(peer_info(mod_id), "127.0.0.1:8001".parse().unwrap());
    session.apply_role_assignment(mod_id, synkrophase::protocol::messages::Role::Moderator);

    session.record_peer_heartbeat(peer_info(listener_id), "127.0.0.1:8002".parse().unwrap());
    session.apply_role_assignment(listener_id, synkrophase::protocol::messages::Role::Listener);

    // Rule 1: Leader can assign Moderator, Listener, or Leader
    assert!(
        session
            .can_assign_role(
                leader_id,
                listener_id,
                synkrophase::protocol::messages::Role::Moderator
            )
            .is_ok()
    );
    assert!(
        session
            .can_assign_role(
                leader_id,
                listener_id,
                synkrophase::protocol::messages::Role::Leader
            )
            .is_ok()
    );

    // Rule 2: Moderator can promote Listener to Moderator
    assert!(
        session
            .can_assign_role(
                mod_id,
                listener_id,
                synkrophase::protocol::messages::Role::Moderator
            )
            .is_ok()
    );

    // Rule 3: Moderator cannot assign Leader role
    assert!(
        session
            .can_assign_role(
                mod_id,
                listener_id,
                synkrophase::protocol::messages::Role::Leader
            )
            .is_err()
    );

    // Rule 4: Moderator cannot touch or demote the Leader
    assert!(
        session
            .can_assign_role(
                mod_id,
                leader_id,
                synkrophase::protocol::messages::Role::Listener
            )
            .is_err()
    );

    // Rule 5: Listener cannot assign any roles
    assert!(
        session
            .can_assign_role(
                listener_id,
                mod_id,
                synkrophase::protocol::messages::Role::Listener
            )
            .is_err()
    );
    assert!(
        session
            .can_assign_role(
                listener_id,
                listener_id,
                synkrophase::protocol::messages::Role::Moderator
            )
            .is_err()
    );
}

#[test]
fn test_leader_socket_addr_tracks_leader_promotion_and_change() {
    let session = SessionState::new_leader("ROOM1".into(), Uuid::new_v4(), "Host".into());
    assert!(session.leader_socket_addr().is_none());

    let remote_id = Uuid::new_v4();
    let remote_addr: std::net::SocketAddr = "192.168.1.50:5000".parse().unwrap();
    session.record_peer_heartbeat(
        synkrophase::protocol::messages::PeerInfo {
            device_id: remote_id,
            name: "Remote".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: synkrophase::protocol::messages::Role::Leader,
            session_addr: Some(remote_addr),
            clock_port: 5870,
        },
        remote_addr,
    );
    session.set_leader_id(remote_id);
    assert_eq!(session.leader_socket_addr(), Some(remote_addr));
}

#[tokio::test]
async fn test_leader_and_follower_anchor_rejection_rules() {
    use synkrophase::protocol::messages::Envelope;
    use synkrophase::session::runtime::SessionMessageRuntime;

    let host_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();

    // Case 1: Host receives an anchor from another peer -> must be rejected
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));
    let host_runtime = SessionMessageRuntime::new(host_session.clone(), "Host".into());

    let anchor = SyncAnchor {
        reference_time: 50_000,
        media_position_us: 10_000,
        playback_rate: 1.0,
        is_playing: true,
        track_title: None,
    };

    let fake_anchor_envelope = Envelope {
        sender: peer_id,
        payload: Message::SyncAnchor(anchor.clone()),
    };

    let tokio_socket = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let dummy_addr: std::net::SocketAddr = "127.0.0.1:9999".parse().unwrap();

    let _ = host_runtime
        .handle_incoming(&tokio_socket, dummy_addr, fake_anchor_envelope)
        .await;
    assert!(host_session.latest_sync_anchor().is_none());

    // Case 2: Follower receives an anchor from a non-leader peer -> must be rejected
    let follower_id = Uuid::new_v4();
    let follower_session = Arc::new(SessionState::from_join(
        "ROOM1".into(),
        follower_id,
        "Follower".into(),
        host_id,
        dummy_addr,
        vec![],
        QueueState::default(),
    ));
    let follower_runtime = SessionMessageRuntime::new(follower_session.clone(), "Follower".into());

    let non_leader_env = Envelope {
        sender: peer_id, // peer_id != host_id
        payload: Message::SyncAnchor(anchor.clone()),
    };

    let _ = follower_runtime
        .handle_incoming(&tokio_socket, dummy_addr, non_leader_env)
        .await;
    assert!(follower_session.latest_sync_anchor().is_none());

    // Case 3: Follower receives an anchor from the legitimate leader -> must be accepted
    let leader_env = Envelope {
        sender: host_id,
        payload: Message::SyncAnchor(anchor.clone()),
    };

    let _ = follower_runtime
        .handle_incoming(&tokio_socket, dummy_addr, leader_env)
        .await;
    assert_eq!(follower_session.latest_sync_anchor(), Some(anchor));
}

#[test]
fn test_leader_set_current_anchor_persists_live_anchor() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));
    assert!(host_session.latest_sync_anchor().is_none());

    let anchor = SyncAnchor {
        reference_time: 10_000_000,
        media_position_us: 45_000_000,
        playback_rate: 1.0,
        is_playing: true,
        track_title: Some("Numb".into()),
    };

    host_session.set_current_anchor(anchor.clone());
    assert_eq!(host_session.latest_sync_anchor(), Some(anchor));
}

#[test]
fn test_peer_info_session_addr_clock_port_roundtrip_and_defaults() {
    let legacy_json = serde_json::json!({
        "device_id": Uuid::new_v4(),
        "name": "LegacyPeer",
        "clock_offset_us": -42,
        "last_seen": 1000,
        "role": "Moderator"
    });
    let legacy_peer: PeerInfo = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(legacy_peer.session_addr, None);
    assert_eq!(legacy_peer.clock_port, 0);

    let addr: std::net::SocketAddr = "10.0.0.8:5871".parse().unwrap();
    let modern = PeerInfo {
        device_id: Uuid::new_v4(),
        name: "ModernPeer".into(),
        clock_offset_us: 125,
        last_seen: 2000,
        role: synkrophase::protocol::messages::Role::Moderator,
        session_addr: Some(addr),
        clock_port: 5970,
    };
    let encoded = serde_json::to_string(&modern).unwrap();
    let decoded: PeerInfo = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded.session_addr, Some(addr));
    assert_eq!(decoded.clock_port, 5970);
}

#[tokio::test]
async fn test_non_authoritative_heartbeat_preserves_roles_and_rbac_rejects_unauthorized() {
    use synkrophase::controller::MediaController;
    use synkrophase::controller::mock::MockMediaController;
    use synkrophase::protocol::messages::{Envelope, PlaybackAction, PlaybackIntent, Role};
    use synkrophase::session::runtime::SessionMessageRuntime;

    let listener_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let mod_id = Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap();
    let host_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap();

    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));
    let listener_addr: std::net::SocketAddr = "127.0.0.1:6101".parse().unwrap();
    let mod_addr: std::net::SocketAddr = "127.0.0.1:6102".parse().unwrap();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: listener_id,
            name: "ListenerPeer".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Listener,
            session_addr: Some(listener_addr),
            clock_port: 5870,
        },
        listener_addr,
    );
    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: mod_id,
            name: "ModPeer".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(mod_addr),
            clock_port: 5870,
        },
        mod_addr,
    );

    let controller = Arc::new(MockMediaController::new());
    controller.pause().await.unwrap();
    controller.set_volume(50).await.unwrap();
    let runtime = SessionMessageRuntime::new(host_session.clone(), "Host".into())
        .with_controller(controller.clone());
    let sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());

    // 1. Forged Heartbeat claiming Listener is Moderator/Leader must NOT elevate role
    let spoofed_hb = Envelope {
        sender: listener_id,
        payload: Message::Heartbeat {
            room_code: "ROOM1".into(),
            info: PeerInfo {
                device_id: listener_id,
                name: "ListenerPeer".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Leader,
                session_addr: Some(listener_addr),
                clock_port: 5870,
            },
        },
    };
    runtime
        .handle_incoming(&sock, listener_addr, spoofed_hb)
        .await
        .unwrap();
    let peer = host_session
        .peer_infos()
        .into_iter()
        .find(|p| p.device_id == listener_id)
        .unwrap();
    assert_eq!(peer.role, Role::Listener);

    // 2. Listener Play Intent, SetVolume, and non-leader RoleAssigned must be rejected
    let listener_intent = Envelope {
        sender: listener_id,
        payload: Message::Intent(PlaybackIntent {
            action: PlaybackAction::Play,
            target_ref_time: 0,
            position_us: 0,
            track_title: None,
        }),
    };
    runtime
        .handle_incoming(&sock, listener_addr, listener_intent)
        .await
        .unwrap();
    assert!(!controller.get_playback_state().await.unwrap().is_playing);

    let listener_vol = Envelope {
        sender: listener_id,
        payload: Message::SetVolume {
            volume: 90,
            actor: listener_id,
        },
    };
    runtime
        .handle_incoming(&sock, listener_addr, listener_vol)
        .await
        .unwrap();
    assert_eq!(controller.get_volume().await.unwrap(), 50);

    let non_leader_role_assigned = Envelope {
        sender: mod_id,
        payload: Message::RoleAssigned {
            target: listener_id,
            new_role: Role::Moderator,
            actor: mod_id,
        },
    };
    runtime
        .handle_incoming(&sock, mod_addr, non_leader_role_assigned)
        .await
        .unwrap();
    let after = host_session
        .peer_infos()
        .into_iter()
        .find(|p| p.device_id == listener_id)
        .unwrap();
    assert_eq!(after.role, Role::Listener);
}
