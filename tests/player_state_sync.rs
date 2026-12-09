#![allow(clippy::collapsible_if)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
use uuid::Uuid;

use synkrophase::clock::sync::ClockSync;
use synkrophase::config::SyncConfig;
use synkrophase::controller::MediaController;
use synkrophase::controller::mock::MockMediaController;
use synkrophase::protocol::messages::{
    Envelope, Message, PeerInfo, PlaybackAction, Role, deserialize,
};
use synkrophase::session::SessionState;
use synkrophase::session::broadcaster::LeaderAnchorBroadcaster;
use synkrophase::sync::controller::MediaControllerPlaybackAdapter;

#[tokio::test]
async fn test_leader_native_player_pause_broadcasts_intent_and_anchor() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let follower_addr: SocketAddr = follower_socket.local_addr().unwrap();
    let follower_id = Uuid::new_v4();

    // Register follower as an active peer in host's session
    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Follower".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let host_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let host_clock = Arc::new(ClockSync::new(
        host_clock_socket,
        SyncConfig::default(),
        host_id,
    ));

    let host_controller = Arc::new(MockMediaController::new());
    // Start with host playing
    host_controller.play().await.unwrap();
    host_controller.seek_to(10_000_000).await.unwrap();

    let host_playback = Arc::new(MediaControllerPlaybackAdapter::new(host_controller.clone()));
    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            host_session.clone(),
            host_clock.clone(),
            host_playback,
            SyncConfig::default(),
        )
        .with_controller(host_controller.clone()),
    );

    // Spawn broadcast loop
    let b = broadcaster.clone();
    let s = host_socket.clone();
    let loop_handle = tokio::spawn(async move {
        let _ = b.run_broadcast_loop(s, host_id).await;
    });

    // Allow initial poll loop to establish baseline
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Now, simulate user pausing in Spotify directly!
    host_controller.pause().await.unwrap();

    // The follower should receive a PlaybackAction::Pause Intent!
    let mut received_pause_intent = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) = tokio::time::timeout(
            Duration::from_millis(400),
            follower_socket.recv_from(&mut buf),
        )
        .await
        {
            if let Ok(Envelope {
                payload: Message::Intent(intent),
                ..
            }) = deserialize(&buf[..len])
            {
                if matches!(intent.action, PlaybackAction::Pause) {
                    received_pause_intent = true;
                    break;
                }
            }
        }
    }

    loop_handle.abort();
    assert!(
        received_pause_intent,
        "Follower should have received PlaybackAction::Pause intent when leader paused native player"
    );
}

#[tokio::test]
async fn test_leader_native_player_resume_broadcasts_play_intent() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let follower_addr: SocketAddr = follower_socket.local_addr().unwrap();
    let follower_id = Uuid::new_v4();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Follower".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let host_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let host_clock = Arc::new(ClockSync::new(
        host_clock_socket,
        SyncConfig::default(),
        host_id,
    ));

    let host_controller = Arc::new(MockMediaController::new());
    // Start paused
    host_controller.pause().await.unwrap();
    host_controller.seek_to(10_000_000).await.unwrap();

    let host_playback = Arc::new(MediaControllerPlaybackAdapter::new(host_controller.clone()));
    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            host_session.clone(),
            host_clock.clone(),
            host_playback,
            SyncConfig::default(),
        )
        .with_controller(host_controller.clone()),
    );

    let b = broadcaster.clone();
    let s = host_socket.clone();
    let loop_handle = tokio::spawn(async move {
        let _ = b.run_broadcast_loop(s, host_id).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Leader unpauses/plays directly in Spotify!
    host_controller.play().await.unwrap();

    let mut received_play_intent = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) = tokio::time::timeout(
            Duration::from_millis(400),
            follower_socket.recv_from(&mut buf),
        )
        .await
        {
            if let Ok(Envelope {
                payload: Message::Intent(intent),
                ..
            }) = deserialize(&buf[..len])
            {
                if matches!(intent.action, PlaybackAction::Play) {
                    received_play_intent = true;
                    break;
                }
            }
        }
    }

    loop_handle.abort();
    assert!(
        received_play_intent,
        "Follower should have received PlaybackAction::Play intent when leader resumed native player"
    );
}

#[tokio::test]
async fn test_leader_native_player_scrub_broadcasts_seek_intent() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let follower_addr: SocketAddr = follower_socket.local_addr().unwrap();
    let follower_id = Uuid::new_v4();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Follower".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let host_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let host_clock = Arc::new(ClockSync::new(
        host_clock_socket,
        SyncConfig::default(),
        host_id,
    ));

    let host_controller = Arc::new(MockMediaController::new());
    host_controller.play().await.unwrap();
    host_controller.seek_to(10_000_000).await.unwrap();

    let host_playback = Arc::new(MediaControllerPlaybackAdapter::new(host_controller.clone()));
    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            host_session.clone(),
            host_clock.clone(),
            host_playback,
            SyncConfig::default(),
        )
        .with_controller(host_controller.clone()),
    );

    let b = broadcaster.clone();
    let s = host_socket.clone();
    let loop_handle = tokio::spawn(async move {
        let _ = b.run_broadcast_loop(s, host_id).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Leader scrubs timeline forward by 30 seconds directly in Spotify!
    host_controller.seek_to(40_000_000).await.unwrap();

    let mut received_seek_intent = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) = tokio::time::timeout(
            Duration::from_millis(400),
            follower_socket.recv_from(&mut buf),
        )
        .await
        {
            if let Ok(Envelope {
                payload: Message::Intent(intent),
                ..
            }) = deserialize(&buf[..len])
            {
                if let PlaybackAction::Seek { target_position_us } = intent.action {
                    if target_position_us == 40_000_000 {
                        received_seek_intent = true;
                        break;
                    }
                }
            }
        }
    }

    loop_handle.abort();
    assert!(
        received_seek_intent,
        "Follower should have received PlaybackAction::Seek intent when leader scrubbed timeline"
    );
}

#[tokio::test]
async fn test_moderator_zero_touch_pause_proposes_intent_to_leader() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let host_addr = host_socket.local_addr().unwrap();

    let follower_id = Uuid::new_v4();
    let follower_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_addr = follower_socket.local_addr().unwrap();

    // Register follower as Moderator in host's session
    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Moderator".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let follower_session = Arc::new(SessionState::from_join(
        "ROOM1".into(),
        follower_id,
        "Moderator".into(),
        host_id,
        host_addr,
        vec![
            PeerInfo {
                device_id: host_id,
                name: "Host".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Leader,
                session_addr: Some(host_addr),
                clock_port: 5870,
            },
            PeerInfo {
                device_id: follower_id,
                name: "Moderator".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Moderator,
                session_addr: Some(follower_addr),
                clock_port: 5870,
            },
        ],
        Default::default(),
    ));
    follower_session.set_role(Role::Moderator);

    let follower_controller = Arc::new(MockMediaController::new());
    follower_controller.play().await.unwrap();

    let follower_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let follower_clock = Arc::new(ClockSync::new(
        follower_clock_socket,
        SyncConfig::default(),
        follower_id,
    ));

    let follower_scheduler = Arc::new(synkrophase::sync::scheduler::IntentScheduler::with_session(
        follower_clock.clone() as Arc<dyn synkrophase::sync::controller::ClockSource>,
        follower_controller.clone(),
        follower_session.clone(),
    ));

    let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (follower_engine, mut cmd_rx) = synkrophase::session::SynkroEngine::new(
        follower_session.clone(),
        follower_controller.clone(),
        follower_socket.clone(),
        Some(host_addr),
        follower_clock.clone(),
        follower_scheduler,
        event_tx,
        vec![],
    );
    let follower_engine = Arc::new(follower_engine);

    // Spawn command consumer
    let f_eng = follower_engine.clone();
    let cmd_task = tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            let _ = f_eng.execute_command(cmd).await;
        }
    });

    let monitor = synkrophase::daemon::FollowerZeroTouchMonitor::new(follower_engine.clone());
    let monitor_task = tokio::spawn(async move {
        let _ = monitor.run_monitor_loop().await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Moderator pauses local player!
    follower_controller.pause().await.unwrap();

    // Host socket should receive the proposed PlaybackAction::Pause Intent from the Moderator!
    let mut received_proposed_intent = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(400), host_socket.recv_from(&mut buf)).await
        {
            if let Ok(Envelope {
                sender,
                payload: Message::Intent(intent),
            }) = deserialize(&buf[..len])
            {
                if sender == follower_id && matches!(intent.action, PlaybackAction::Pause) {
                    received_proposed_intent = true;
                    break;
                }
            }
        }
    }

    cmd_task.abort();
    monitor_task.abort();
    assert!(
        received_proposed_intent,
        "Host should have received proposed Pause intent from Moderator"
    );
}

#[tokio::test]
async fn test_zero_touch_monitor_suppresses_expected_playback_command() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let host_addr = host_socket.local_addr().unwrap();

    let follower_id = Uuid::new_v4();
    let follower_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_addr = follower_socket.local_addr().unwrap();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Moderator".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let follower_session = Arc::new(SessionState::from_join(
        "ROOM1".into(),
        follower_id,
        "Moderator".into(),
        host_id,
        host_addr,
        vec![
            PeerInfo {
                device_id: host_id,
                name: "Host".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Leader,
                session_addr: Some(host_addr),
                clock_port: 5870,
            },
            PeerInfo {
                device_id: follower_id,
                name: "Moderator".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Moderator,
                session_addr: Some(follower_addr),
                clock_port: 5870,
            },
        ],
        synkrophase::protocol::messages::QueueState::default(),
    ));
    follower_session.set_role(Role::Moderator);

    let follower_controller = Arc::new(MockMediaController::new());
    follower_controller.play().await.unwrap();

    let follower_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let follower_clock = Arc::new(ClockSync::new(
        follower_clock_socket,
        SyncConfig::default(),
        follower_id,
    ));

    let follower_scheduler = Arc::new(synkrophase::sync::scheduler::IntentScheduler::with_session(
        follower_clock.clone() as Arc<dyn synkrophase::sync::controller::ClockSource>,
        follower_controller.clone(),
        follower_session.clone(),
    ));

    let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (follower_engine, mut cmd_rx) = synkrophase::session::SynkroEngine::new(
        follower_session.clone(),
        follower_controller.clone(),
        follower_socket.clone(),
        Some(host_addr),
        follower_clock.clone(),
        follower_scheduler,
        event_tx,
        vec![],
    );
    let follower_engine = Arc::new(follower_engine);

    let f_eng = follower_engine.clone();
    let cmd_task = tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            let _ = f_eng.execute_command(cmd).await;
        }
    });

    let monitor = synkrophase::daemon::FollowerZeroTouchMonitor::new(follower_engine.clone());
    let monitor_task = tokio::spawn(async move {
        let _ = monitor.run_monitor_loop().await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Simulate Synkrophase expecting a pause action (e.g. from an incoming leader intent)
    follower_session.expect_playback_state(Some(false), None);

    // Follower controller changes state to pause
    follower_controller.pause().await.unwrap();

    // Zero-touch monitor should SUPPRESS emitting any proposed intent
    let mut received_unexpected_intent = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(400), host_socket.recv_from(&mut buf)).await
        {
            if let Ok(Envelope {
                sender,
                payload: Message::Intent(_),
            }) = deserialize(&buf[..len])
            {
                if sender == follower_id {
                    received_unexpected_intent = true;
                    break;
                }
            }
        }
    }

    cmd_task.abort();
    monitor_task.abort();
    assert!(
        !received_unexpected_intent,
        "Zero-touch monitor must suppress echoing an expected playback action"
    );
}

#[tokio::test]
async fn test_zero_touch_monitor_suppresses_resume_echo_at_arbitrary_position() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let host_addr = host_socket.local_addr().unwrap();

    let follower_id = Uuid::new_v4();
    let follower_session = Arc::new(SessionState::from_join(
        "ROOM1".into(),
        follower_id,
        "Moderator".into(),
        host_id,
        host_addr,
        vec![],
        Default::default(),
    ));
    follower_session.mark_join_confirmed();
    follower_session.set_role(Role::Moderator);

    let follower_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_addr = follower_socket.local_addr().unwrap();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Moderator".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let follower_controller = Arc::new(MockMediaController::new());
    // Start paused at 45 seconds into track
    follower_controller.pause().await.unwrap();
    follower_controller.seek_to(45_000_000).await.unwrap();

    let follower_clock = Arc::new(ClockSync::new(
        UdpSocket::bind("127.0.0.1:0").await.unwrap(),
        SyncConfig::default(),
        follower_id,
    ));

    let follower_scheduler = Arc::new(synkrophase::sync::scheduler::IntentScheduler::with_session(
        follower_clock.clone() as Arc<dyn synkrophase::sync::controller::ClockSource>,
        follower_controller.clone(),
        follower_session.clone(),
    ));

    let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (follower_engine, mut cmd_rx) = synkrophase::session::SynkroEngine::new(
        follower_session.clone(),
        follower_controller.clone(),
        follower_socket.clone(),
        Some(host_addr),
        follower_clock.clone(),
        follower_scheduler,
        event_tx,
        vec![],
    );
    let follower_engine = Arc::new(follower_engine);

    let f_eng = follower_engine.clone();
    let cmd_task = tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            let _ = f_eng.execute_command(cmd).await;
        }
    });

    let monitor = synkrophase::daemon::FollowerZeroTouchMonitor::new(follower_engine.clone());
    let monitor_task = tokio::spawn(async move {
        let _ = monitor.run_monitor_loop().await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Simulate Synkrophase expecting a play action (with position_us: None, as set on Play resume)
    follower_session.expect_playback_state(Some(true), None);

    // Follower controller changes state to play (resumes from 45s)
    follower_controller.play().await.unwrap();

    // Zero-touch monitor should SUPPRESS emitting any proposed intent
    let mut received_unexpected_intent = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(400), host_socket.recv_from(&mut buf)).await
        {
            if let Ok(Envelope {
                sender,
                payload: Message::Intent(_),
            }) = deserialize(&buf[..len])
            {
                if sender == follower_id {
                    received_unexpected_intent = true;
                    break;
                }
            }
        }
    }

    cmd_task.abort();
    monitor_task.abort();
    assert!(
        !received_unexpected_intent,
        "Zero-touch monitor must suppress echoing play action at non-zero timeline positions"
    );
}

#[tokio::test]
async fn test_listener_intent_rejected_by_leader() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let host_addr = host_socket.local_addr().unwrap();

    let listener_id = Uuid::new_v4();
    let listener_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let listener_addr = listener_socket.local_addr().unwrap();

    // Register peer explicitly as Listener in host's session
    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: listener_id,
            name: "Listener".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Listener,
            session_addr: Some(listener_addr),
            clock_port: 5870,
        },
        listener_addr,
    );

    let host_runtime = Arc::new(synkrophase::session::runtime::SessionMessageRuntime::new(
        host_session.clone(),
        "Host".into(),
    ));

    // Spawn host runtime receive loop
    let hr = host_runtime.clone();
    let hs = host_socket.clone();
    let host_task = tokio::spawn(async move {
        let _ = hr.run_receive_loop(hs).await;
    });

    // Listener sends PlaybackAction::Play Intent directly to host
    let unauthorized_intent = Envelope {
        sender: listener_id,
        payload: Message::Intent(synkrophase::protocol::messages::PlaybackIntent {
            action: PlaybackAction::Play,
            target_ref_time: 0,
            position_us: 0,
            track_title: None,
        }),
    };
    let bytes = synkrophase::protocol::messages::serialize(&unauthorized_intent).unwrap();
    listener_socket.send_to(&bytes, host_addr).await.unwrap();

    // Listener should receive Permission Denied notification back from Leader
    let mut received_permission_denied = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();

    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) = tokio::time::timeout(
            Duration::from_millis(400),
            listener_socket.recv_from(&mut buf),
        )
        .await
        {
            if let Ok(Envelope {
                payload: Message::Notification { text },
                ..
            }) = deserialize(&buf[..len])
            {
                if text.contains("Permission Denied: Only Moderators can control playback.") {
                    received_permission_denied = true;
                    break;
                }
            }
        }
    }

    host_task.abort();
    assert!(
        received_permission_denied,
        "Leader should have replied with Permission Denied notification to Listener"
    );
}

#[tokio::test]
async fn test_join_accepted_synchronizes_follower_initial_playback() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));

    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let host_addr = host_socket.local_addr().unwrap();

    let host_controller = Arc::new(MockMediaController::new());
    host_controller.play().await.unwrap();
    host_controller.seek_to(25_000_000).await.unwrap();

    let host_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let host_clock = Arc::new(ClockSync::new(
        host_clock_socket,
        SyncConfig::default(),
        host_id,
    ));

    let host_playback = Arc::new(MediaControllerPlaybackAdapter::new(host_controller.clone()));
    let broadcaster = LeaderAnchorBroadcaster::new(
        host_session.clone(),
        host_clock.clone(),
        host_playback,
        SyncConfig::default(),
    )
    .with_controller(host_controller.clone());

    // Generate and persist current anchor on host
    let _ = broadcaster.build_anchor_envelope(host_id).await.unwrap();
    assert!(host_session.latest_sync_anchor().is_some());

    let host_runtime = Arc::new(
        synkrophase::session::runtime::SessionMessageRuntime::new(
            host_session.clone(),
            "Host".into(),
        )
        .with_controller(host_controller.clone()),
    );

    let hr = host_runtime.clone();
    let hs = host_socket.clone();
    let host_task = tokio::spawn(async move {
        let _ = hr.run_receive_loop(hs).await;
    });

    // Follower setup
    let follower_id = Uuid::new_v4();
    let follower_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());

    let follower_session = Arc::new(SessionState::from_join(
        "ROOM1".into(),
        follower_id,
        "Follower".into(),
        host_id,
        host_addr,
        vec![],
        Default::default(),
    ));

    let follower_controller = Arc::new(MockMediaController::new());
    let follower_clock_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let follower_clock = Arc::new(ClockSync::new(
        follower_clock_socket,
        SyncConfig::default(),
        follower_id,
    ));

    let follower_runtime = Arc::new(
        synkrophase::session::runtime::SessionMessageRuntime::new(
            follower_session.clone(),
            "Follower".into(),
        )
        .with_controller(follower_controller.clone())
        .with_clock(follower_clock.clone()),
    );

    let fr = follower_runtime.clone();
    let fs = follower_socket.clone();
    let follower_task = tokio::spawn(async move {
        let _ = fr.run_receive_loop(fs).await;
    });

    // Send JoinRequest to host
    let join_req = Envelope {
        sender: follower_id,
        payload: Message::JoinRequest {
            room_code: "ROOM1".into(),
            name: "Follower".into(),
        },
    };
    let bytes = synkrophase::protocol::messages::serialize(&join_req).unwrap();
    follower_socket.send_to(&bytes, host_addr).await.unwrap();

    // Allow exchange and reconciliation
    tokio::time::sleep(Duration::from_millis(500)).await;

    let follower_state = follower_controller.get_playback_state().await.unwrap();
    host_task.abort();
    follower_task.abort();

    assert!(
        follower_state.is_playing,
        "Follower should have started playing upon receiving JoinAccepted with active anchor"
    );
    assert!(
        follower_state.position_us >= 25_000_000,
        "Follower position should have synchronized to leader timeline (>= 25s), got {}",
        follower_state.position_us
    );
}

#[tokio::test]
async fn test_track_transition_does_not_emit_scrub_or_moderator_next_track() {
    use synkrophase::protocol::messages::TrackIdentity;

    // 1. Leader broadcaster on natural track transition emits TrackTransition and NOT Seek
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));
    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let follower_addr = follower_socket.local_addr().unwrap();
    let follower_id = Uuid::new_v4();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: follower_id,
            name: "Follower".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(follower_addr),
            clock_port: 5870,
        },
        follower_addr,
    );

    let host_clock = Arc::new(ClockSync::new(
        UdpSocket::bind("127.0.0.1:0").await.unwrap(),
        SyncConfig::default(),
        host_id,
    ));
    let host_controller = Arc::new(MockMediaController::new());
    host_controller
        .load_track(&TrackIdentity {
            title: "Track One".into(),
            artist: Some("Artist A".into()),
            album: None,
            spotify_uri: Some("spotify:track:one".into()),
            apple_music_id: None,
            duration_us: Some(180_000_000),
        })
        .await
        .unwrap();
    host_controller.seek_to(120_000_000).await.unwrap();
    host_controller.play().await.unwrap();

    let host_playback = Arc::new(MediaControllerPlaybackAdapter::new(host_controller.clone()));
    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            host_session.clone(),
            host_clock,
            host_playback,
            SyncConfig::default(),
        )
        .with_controller(host_controller.clone()),
    );
    let b = broadcaster.clone();
    let hs = host_socket.clone();
    let b_task = tokio::spawn(async move {
        let _ = b.run_broadcast_loop(hs, host_id).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Track changes and position resets from 120s -> 0s
    host_controller
        .load_track(&TrackIdentity {
            title: "Track Two".into(),
            artist: Some("Artist B".into()),
            album: None,
            spotify_uri: Some("spotify:track:two".into()),
            apple_music_id: None,
            duration_us: Some(200_000_000),
        })
        .await
        .unwrap();
    host_controller.seek_to(0).await.unwrap();

    let mut saw_transition = false;
    let mut saw_seek = false;
    let mut buf = [0u8; 4096];
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_millis(800) {
        if let Ok(Ok((len, _))) = tokio::time::timeout(
            Duration::from_millis(200),
            follower_socket.recv_from(&mut buf),
        )
        .await
            && let Ok(Envelope { payload, .. }) = deserialize(&buf[..len])
        {
            match payload {
                Message::TrackTransition { .. } => saw_transition = true,
                Message::Intent(intent) if matches!(intent.action, PlaybackAction::Seek { .. }) => {
                    saw_seek = true;
                }
                _ => {}
            }
        }
    }
    b_task.abort();
    assert!(saw_transition, "Leader should emit TrackTransition");
    assert!(
        !saw_seek,
        "Leader track transition must not also emit a Seek intent"
    );

    // 2. Moderator zero-touch monitor must NOT emit NextTrack or Seek when its local track changes
    let mod_id = Uuid::new_v4();
    let mod_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let mod_addr = mod_socket.local_addr().unwrap();
    let leader_rx_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let leader_addr = leader_rx_socket.local_addr().unwrap();

    let mod_session = Arc::new(SessionState::from_join(
        "ROOM1".into(),
        mod_id,
        "Mod".into(),
        host_id,
        leader_addr,
        vec![
            PeerInfo {
                device_id: host_id,
                name: "Host".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Leader,
                session_addr: Some(leader_addr),
                clock_port: 5870,
            },
            PeerInfo {
                device_id: mod_id,
                name: "Mod".into(),
                clock_offset_us: 0,
                last_seen: 0,
                role: Role::Moderator,
                session_addr: Some(mod_addr),
                clock_port: 5870,
            },
        ],
        Default::default(),
    ));
    mod_session.set_role(Role::Moderator);

    let mod_controller = Arc::new(MockMediaController::new());
    mod_controller
        .load_track(&TrackIdentity {
            title: "Song A".into(),
            artist: None,
            album: None,
            spotify_uri: None,
            apple_music_id: None,
            duration_us: Some(150_000_000),
        })
        .await
        .unwrap();
    mod_controller.seek_to(100_000_000).await.unwrap();
    mod_controller.play().await.unwrap();

    let mod_clock = Arc::new(ClockSync::new(
        UdpSocket::bind("127.0.0.1:0").await.unwrap(),
        SyncConfig::default(),
        mod_id,
    ));
    let mod_sched = Arc::new(synkrophase::sync::scheduler::IntentScheduler::with_session(
        mod_clock.clone(),
        mod_controller.clone(),
        mod_session.clone(),
    ));
    let (ev_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (mod_engine, mut mod_cmd_rx) = synkrophase::session::SynkroEngine::new(
        mod_session,
        mod_controller.clone(),
        mod_socket,
        Some(leader_addr),
        mod_clock,
        mod_sched,
        ev_tx,
        vec![],
    );
    let mod_engine = Arc::new(mod_engine);
    let me = mod_engine.clone();
    let cmd_task = tokio::spawn(async move {
        while let Some(cmd) = mod_cmd_rx.recv().await {
            let _ = me.execute_command(cmd).await;
        }
    });
    let monitor = synkrophase::daemon::FollowerZeroTouchMonitor::new(mod_engine);
    let m_task = tokio::spawn(async move {
        let _ = monitor.run_monitor_loop().await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Track switches and position jumps back to 0s
    mod_controller
        .load_track(&TrackIdentity {
            title: "Song B".into(),
            artist: None,
            album: None,
            spotify_uri: None,
            apple_music_id: None,
            duration_us: Some(160_000_000),
        })
        .await
        .unwrap();
    mod_controller.seek_to(0).await.unwrap();

    let mut mod_emitted_skip_or_seek = false;
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_millis(700) {
        if let Ok(Ok((len, _))) = tokio::time::timeout(
            Duration::from_millis(200),
            leader_rx_socket.recv_from(&mut buf),
        )
        .await
            && let Ok(Envelope { payload, .. }) = deserialize(&buf[..len])
        {
            match payload {
                Message::TrackTransition { .. } => {
                    mod_emitted_skip_or_seek = true;
                    break;
                }
                Message::Intent(intent)
                    if matches!(
                        intent.action,
                        PlaybackAction::NextTrack | PlaybackAction::Seek { .. }
                    ) =>
                {
                    mod_emitted_skip_or_seek = true;
                    break;
                }
                _ => {}
            }
        }
    }
    m_task.abort();
    cmd_task.abort();
    assert!(
        !mod_emitted_skip_or_seek,
        "Moderator zero-touch monitor must not emit NextTrack/Seek on track change"
    );
}

#[tokio::test]
async fn test_demoted_leader_stops_broadcasting() {
    let host_id = Uuid::new_v4();
    let host_session = Arc::new(SessionState::new_leader(
        "ROOM1".into(),
        host_id,
        "Host".into(),
    ));
    let host_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let peer_socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let peer_addr = peer_socket.local_addr().unwrap();
    let peer_id = Uuid::new_v4();

    host_session.record_peer_heartbeat(
        PeerInfo {
            device_id: peer_id,
            name: "Peer".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: Role::Moderator,
            session_addr: Some(peer_addr),
            clock_port: 5870,
        },
        peer_addr,
    );

    let host_clock = Arc::new(ClockSync::new(
        UdpSocket::bind("127.0.0.1:0").await.unwrap(),
        SyncConfig::default(),
        host_id,
    ));
    let host_controller = Arc::new(MockMediaController::new());
    host_controller.play().await.unwrap();
    let host_playback = Arc::new(MediaControllerPlaybackAdapter::new(host_controller.clone()));
    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            host_session.clone(),
            host_clock,
            host_playback,
            SyncConfig::default(),
        )
        .with_controller(host_controller.clone()),
    );

    let b = broadcaster.clone();
    let hs = host_socket.clone();
    let b_task = tokio::spawn(async move {
        let _ = b.run_broadcast_loop(hs, host_id).await;
    });

    tokio::time::sleep(Duration::from_millis(300)).await;
    host_controller.pause().await.unwrap();

    // Wait for initial Intent / SyncAnchor while host is Leader
    let mut buf = [0u8; 4096];
    let mut received_while_leader = false;
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_secs(2) {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(300), peer_socket.recv_from(&mut buf)).await
            && let Ok(Envelope {
                payload: Message::SyncAnchor(_) | Message::Intent(_),
                ..
            }) = deserialize(&buf[..len])
        {
            received_while_leader = true;
            break;
        }
    }
    assert!(
        received_while_leader,
        "Host must broadcast SyncAnchor/Intent while Leader"
    );

    // Demote host to Moderator via failover recognition
    host_session.recognize_leader(peer_id);
    assert!(!host_session.is_leader());

    // Drain any in-flight packets queued before demotion
    tokio::time::sleep(Duration::from_millis(250)).await;
    while peer_socket.try_recv_from(&mut buf).is_ok() {}

    // Mutate playback while demoted; demoted leader must remain silent
    host_controller.play().await.unwrap();
    host_controller.seek_to(15_000_000).await.unwrap();

    let mut received_after_demotion = false;
    let post_start = std::time::Instant::now();
    while post_start.elapsed() < Duration::from_millis(450) {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(150), peer_socket.recv_from(&mut buf)).await
            && let Ok(Envelope {
                payload: Message::SyncAnchor(_) | Message::Intent(_),
                ..
            }) = deserialize(&buf[..len])
        {
            received_after_demotion = true;
            break;
        }
    }
    b_task.abort();
    assert!(
        !received_after_demotion,
        "Demoted leader must cease broadcasting anchors and intents"
    );
}
