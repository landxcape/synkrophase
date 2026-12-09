use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;

use tokio::net::UdpSocket;

use super::common::{
    create_media_controller, run_heartbeat_loop, run_role_manager_loop, spawn_drift_and_clock_tasks,
};
use crate::clock::sync::ClockSync;
use crate::config::{DeviceConfig, SyncConfig};
use crate::error::Result;
use crate::session::SessionState;
use crate::session::discovery::Discovery;
use crate::session::runtime::{LeaderAnchorBroadcaster, SessionMessageRuntime};
use crate::sync::controller::{NoopPlaybackControl, PlaybackControl};
use crate::sync::evaluator::DriftEvaluator;
use crate::sync::scheduler::IntentScheduler;

pub async fn run_host(
    device: DeviceConfig,
    sync_config: SyncConfig,
    room_code: String,
    clock_port: u16,
    session_port: u16,
    no_copy: bool,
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

    let clock_socket = UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(
        Ipv4Addr::UNSPECIFIED,
        clock_port,
    )))
    .await?;
    let session_socket = Arc::new(
        UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::UNSPECIFIED,
            session_port,
        )))
        .await?,
    );
    session_socket.set_broadcast(true)?;

    let local_clock_port = clock_socket
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(clock_port);
    let clock = Arc::new(ClockSync::new(
        clock_socket,
        sync_config.clone(),
        device.device_id,
    ));
    let session = Arc::new(SessionState::new_leader(
        room_code.clone(),
        device.device_id,
        device.name.clone(),
    ));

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

    let discovery = Discovery::new()?;
    discovery.register_session_with_clock_port(
        &room_code,
        device.device_id,
        session_port,
        local_clock_port,
    )?;

    let local_ip =
        local_ip_address::local_ip().unwrap_or(std::net::IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)));
    let leader_sock_addr = SocketAddr::new(local_ip, session_port);
    session.set_local_endpoints(Some(leader_sock_addr), local_clock_port);
    let invitation = crate::session::invitation::RoomInvitation::new(
        room_code.clone(),
        leader_sock_addr,
        session_port,
        local_clock_port,
    );

    let mut auto_copied = false;
    if !no_copy && invitation.copy_to_clipboard().is_ok() {
        auto_copied = true;
    }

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
        async move { run_heartbeat_loop(session, socket, sender, room, None, cfg, Some(clock)).await }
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
        .with_scheduler(Arc::clone(&scheduler))
        .with_drift_evaluator(Arc::clone(&drift_evaluator))
        .with_controller(Arc::clone(&controller))
        .with_clock(Arc::clone(&clock));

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

    let (engine, mut command_rx) = crate::session::SynkroEngine::new(
        Arc::clone(&session),
        Arc::clone(&controller),
        Arc::clone(&session_socket),
        None,
        Arc::clone(&clock),
        Arc::clone(&scheduler),
        event_tx.clone(),
        abort_handles,
    );
    let engine = Arc::new(engine);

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

    // Initial welcome log in TUI
    let _ = event_tx.send(crate::tui::AppEvent::Log {
        source: "System".into(),
        text: format!("Room: {room_code} | Session: {session_port} | Clock: {clock_port}"),
    });
    let _ = event_tx.send(crate::tui::AppEvent::Log {
        source: "System".into(),
        text: format!("Join: {}", invitation.cli_command()),
    });
    if auto_copied {
        let _ = event_tx.send(crate::tui::AppEvent::Log {
            source: "System".into(),
            text: "Join command copied to clipboard!".into(),
        });
    }

    let tui_res = crate::tui::run_tui(
        Arc::clone(&engine),
        room_code,
        device.name,
        Some(invitation),
        event_rx,
        event_tx,
    )
    .await;

    let _ = discovery.unregister();
    zero_touch_worker.abort();
    engine_cmd_worker.abort();
    let _ = engine.shutdown().await;

    tui_res
}
