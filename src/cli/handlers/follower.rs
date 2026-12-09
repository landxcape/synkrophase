use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
use uuid::Uuid;

use super::common::{
    create_media_controller, perform_join_handshake, resolve_join_target_with_clock,
    run_heartbeat_loop, run_role_manager_loop, spawn_drift_and_clock_tasks,
};
use crate::clock::sync::ClockSync;
use crate::config::{DeviceConfig, SyncConfig};
use crate::error::Result;
use crate::protocol::messages::QueueState;
use crate::session::SessionState;
use crate::session::broadcaster::LeaderAnchorBroadcaster;
use crate::session::runtime::SessionMessageRuntime;
use crate::sync::controller::{NoopPlaybackControl, PlaybackControl};
use crate::sync::evaluator::DriftEvaluator;
use crate::sync::scheduler::IntentScheduler;

pub async fn run_join(
    device: DeviceConfig,
    sync_config: SyncConfig,
    room_code: String,
    leader_addr: Option<SocketAddr>,
    leader_id: Option<Uuid>,
    leader_clock_port: u16,
    session_port: u16,
) -> Result<()> {
    if let Ok(paths) = crate::daemon::DaemonPaths::default_paths()
        && paths.is_running()
    {
        let pid_str = paths
            .read_pid()
            .ok()
            .flatten()
            .map(|p| format!(" (PID {p})"))
            .unwrap_or_default();
        return Err(crate::error::SynkroError::Config(format!(
            "A Synkrophase daemon is already running{pid_str}. Run 'synkro attach' to open the interactive UI, or 'synkro daemon stop' first."
        )));
    }

    let (resolved_leader_addr, resolved_leader_id, discovered_clock_port) =
        resolve_join_target_with_clock(&room_code, leader_addr, leader_id)?;
    let effective_leader_clock_port = discovered_clock_port.unwrap_or(leader_clock_port);

    let clock_socket =
        UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))).await?;
    let local_clock_port = clock_socket
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(crate::cli::args::DEFAULT_CLOCK_PORT);
    let clock = Arc::new(ClockSync::new(
        clock_socket,
        sync_config.clone(),
        device.device_id,
    ));

    let session = Arc::new(SessionState::from_join(
        room_code.clone(),
        device.device_id,
        device.name.clone(),
        resolved_leader_id,
        resolved_leader_addr,
        vec![crate::protocol::messages::PeerInfo {
            device_id: resolved_leader_id,
            name: "Leader".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: crate::protocol::messages::Role::Leader,
            session_addr: Some(resolved_leader_addr),
            clock_port: effective_leader_clock_port,
        }],
        QueueState::default(),
    ));

    let leader_clock_addr = SocketAddr::new(resolved_leader_addr.ip(), effective_leader_clock_port);
    match clock.measure_offset(leader_clock_addr).await {
        Ok(_offset) => {
            session.set_clock_offset(clock.residual_offset());
        }
        Err(err) => {
            eprintln!("clock offset measurement failed: {err}");
        }
    }

    let session_socket = Arc::new({
        let socket = UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::UNSPECIFIED,
            session_port,
        )))
        .await?;
        socket.set_broadcast(true)?;
        socket
    });
    let bound_session_port = session_socket
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(session_port);
    let local_ip =
        local_ip_address::local_ip().unwrap_or(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST));
    session.set_local_endpoints(
        Some(SocketAddr::new(local_ip, bound_session_port)),
        local_clock_port,
    );

    let controller = create_media_controller();
    let scheduler = Arc::new(IntentScheduler::with_session(
        Arc::clone(&clock) as Arc<dyn crate::sync::controller::ClockSource>,
        Arc::clone(&controller),
        Arc::clone(&session),
    ));

    let drift_evaluator = Arc::new(DriftEvaluator::with_session(
        Arc::clone(&clock) as Arc<dyn crate::sync::controller::ClockSource>,
        Arc::clone(&controller),
        sync_config.zone1_threshold_ms * 1000,
        Arc::clone(&session),
    ));
    let playback: Arc<dyn PlaybackControl> = Arc::new(NoopPlaybackControl::default());

    let clock_task = {
        let clock = Arc::clone(&clock);
        tokio::spawn(async move { clock.run_responder().await })
    };

    let broadcaster = LeaderAnchorBroadcaster::new(
        Arc::clone(&session),
        Arc::clone(&clock),
        Arc::clone(&playback),
        sync_config.clone(),
    )
    .with_controller(Arc::clone(&controller));

    let broadcast_task = tokio::spawn({
        let socket = Arc::clone(&session_socket);
        let sender = device.device_id;
        async move { broadcaster.run_broadcast_loop(socket, sender).await }
    });

    let heartbeat_task = tokio::spawn({
        let session = Arc::clone(&session);
        let socket = Arc::clone(&session_socket);
        let sender = device.device_id;
        let cfg = sync_config.clone();
        let room = room_code.clone();
        let clock = Arc::clone(&clock);
        async move {
            run_heartbeat_loop(
                session,
                socket,
                sender,
                room,
                Some(resolved_leader_addr),
                cfg,
                Some(clock),
            )
            .await
        }
    });

    let role_manager_task = tokio::spawn({
        let session = Arc::clone(&session);
        let socket = Arc::clone(&session_socket);
        let sender = device.device_id;
        let cfg = sync_config.clone();
        let clock = Arc::clone(&clock);
        async move { run_role_manager_loop(session, socket, sender, cfg, Some(clock)).await }
    });

    let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();

    let mut abort_handles = spawn_drift_and_clock_tasks(
        Arc::clone(&session),
        Arc::clone(&clock),
        Arc::clone(&drift_evaluator),
        &sync_config,
        event_tx.clone(),
    );

    let runtime = SessionMessageRuntime::new(Arc::clone(&session), device.name.clone())
        .with_event_tx(event_tx.clone())
        .with_playback(Arc::clone(&playback))
        .with_controller(Arc::clone(&controller))
        .with_clock(Arc::clone(&clock))
        .with_scheduler(Arc::clone(&scheduler))
        .with_drift_evaluator(Arc::clone(&drift_evaluator));

    let receive_task = tokio::spawn({
        let socket = Arc::clone(&session_socket);
        async move { runtime.run_receive_loop(socket).await }
    });

    abort_handles.extend([
        clock_task.abort_handle(),
        broadcast_task.abort_handle(),
        heartbeat_task.abort_handle(),
        role_manager_task.abort_handle(),
        receive_task.abort_handle(),
    ]);

    if let Err(err) = perform_join_handshake(
        &session_socket,
        device.device_id,
        resolved_leader_addr,
        room_code.clone(),
        device.name.clone(),
        &session,
        5,
        Duration::from_millis(500),
    )
    .await
    {
        for h in &abort_handles {
            h.abort();
        }
        return Err(err);
    }

    let (engine, mut command_rx) = crate::session::SynkroEngine::new(
        Arc::clone(&session),
        Arc::clone(&controller),
        Arc::clone(&session_socket),
        Some(resolved_leader_addr),
        Arc::clone(&clock),
        Arc::clone(&scheduler),
        event_tx.clone(),
        abort_handles,
    );
    let engine = Arc::new(engine);

    // Zero-touch follower physical player monitor (for Moderators)
    let zero_touch_worker = {
        let monitor = crate::daemon::FollowerZeroTouchMonitor::new(Arc::clone(&engine));
        tokio::spawn(async move {
            let _ = monitor.run_monitor_loop().await;
        })
    };

    // Command dispatcher task
    let engine_cmd_worker = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            while let Some(cmd) = command_rx.recv().await {
                let _ = engine.execute_command(cmd).await;
            }
        })
    };

    let _ = event_tx.send(crate::tui::AppEvent::Log {
        source: "System".into(),
        text: format!("Joining room {room_code} via {resolved_leader_addr}"),
    });

    let tui_res = crate::tui::run_tui(
        Arc::clone(&engine),
        room_code,
        device.name,
        None,
        event_rx,
        event_tx,
    )
    .await;

    zero_touch_worker.abort();
    engine_cmd_worker.abort();
    let _ = engine.shutdown().await;

    tui_res
}
