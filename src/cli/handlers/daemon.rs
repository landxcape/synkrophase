use std::fs::File;
use std::io::{BufRead, BufReader};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

#[cfg(unix)]
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::UdpSocket;
#[cfg(unix)]
use tokio::net::UnixStream;
#[cfg(unix)]
use tokio::time::sleep;
use uuid::Uuid;

use crate::cli::args::{DEFAULT_CLOCK_PORT, DEFAULT_SESSION_PORT, DaemonCommands, DaemonRunMode};
use crate::cli::handlers::common::{
    create_media_controller, perform_join_handshake, resolve_join_target_with_clock,
    run_heartbeat_loop, run_role_manager_loop, spawn_drift_and_clock_tasks,
};
use crate::clock::sync::ClockSync;
use crate::config::{DeviceConfig, SyncConfig};
use crate::daemon::DaemonStatusSnapshot;
use crate::daemon::paths::DaemonPaths;
#[cfg(unix)]
use crate::daemon::protocol::{IpcRequest, IpcResponse};
use crate::daemon::{FollowerZeroTouchMonitor, IpcServer};
use crate::error::{Result, SynkroError};
use crate::protocol::messages::{QueueState, Role};
use crate::session::SessionState;
use crate::session::broadcaster::LeaderAnchorBroadcaster;
use crate::session::discovery::Discovery;
use crate::session::engine::SynkroEngine;
use crate::session::runtime::SessionMessageRuntime;
use crate::sync::evaluator::DriftEvaluator;
use crate::sync::scheduler::IntentScheduler;

pub async fn handle_daemon_command(
    cmd: DaemonCommands,
    device: DeviceConfig,
    sync_config: SyncConfig,
) -> Result<()> {
    handle_daemon_command_with_options(cmd, device, sync_config, false, false).await
}

pub async fn handle_daemon_command_with_options(
    cmd: DaemonCommands,
    device: DeviceConfig,
    sync_config: SyncConfig,
    ephemeral: bool,
    mock_controller: bool,
) -> Result<()> {
    let paths = DaemonPaths::default_paths()?;

    match cmd {
        DaemonCommands::Run { mode } => {
            let mode = mode.unwrap_or(DaemonRunMode::Host {
                room_code: None,
                clock_port: DEFAULT_CLOCK_PORT,
                session_port: DEFAULT_SESSION_PORT,
            });
            run_daemon_foreground(mode, device, sync_config, paths).await
        }
        DaemonCommands::Start { mode, no_copy } => {
            let mode = mode.unwrap_or(DaemonRunMode::Host {
                room_code: None,
                clock_port: DEFAULT_CLOCK_PORT,
                session_port: DEFAULT_SESSION_PORT,
            });
            start_daemon_background(mode, &paths, &device, no_copy, ephemeral, mock_controller)
        }
        DaemonCommands::Stop => stop_daemon(&paths).await,
        DaemonCommands::Attach => crate::tui::run_attached_tui(paths).await,
        DaemonCommands::Status { json } => status_daemon(&paths, json).await,
        DaemonCommands::Peers { json } => peers_daemon(&paths, json).await,
        DaemonCommands::Logs { follow } => view_daemon_logs(&paths, follow),
    }
}

async fn run_daemon_foreground(
    mode: DaemonRunMode,
    device: DeviceConfig,
    sync_config: SyncConfig,
    paths: DaemonPaths,
) -> Result<()> {
    if paths.is_running() {
        return Err(SynkroError::Config(
            "Another Synkrophase daemon is already running. Run 'synkro daemon stop' first."
                .to_string(),
        ));
    }

    paths.write_pid(std::process::id())?;
    tracing::info!(
        pid = std::process::id(),
        "Starting Synkrophase daemon in foreground"
    );

    let setup_res = match mode {
        DaemonRunMode::Host {
            room_code,
            clock_port,
            session_port,
        } => {
            setup_host_daemon(
                device,
                sync_config,
                room_code,
                clock_port,
                session_port,
                paths.clone(),
            )
            .await
        }
        DaemonRunMode::Join {
            room_code,
            leader_addr,
            leader_id,
            leader_clock_port,
            session_port,
        } => {
            setup_join_daemon(
                device,
                sync_config,
                room_code,
                leader_addr,
                leader_id,
                leader_clock_port,
                session_port,
                paths.clone(),
            )
            .await
        }
    };

    let (engine, ipc_server, discovery_opt, abort_handles) = match setup_res {
        Ok(res) => res,
        Err(err) => {
            paths.clean_pid();
            paths.clean_socket();
            return Err(err);
        }
    };

    let ipc_task = {
        let srv = Arc::clone(&ipc_server);
        tokio::spawn(async move {
            let _ = srv.run_server().await;
        })
    };

    let shutdown_notify = engine.shutdown_handle();

    // Listen for OS signals (SIGINT, SIGTERM) or IPC Shutdown command
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| SynkroError::Network(std::io::Error::other(e.to_string())))?;

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("Received Ctrl+C / SIGINT, stopping daemon");
        }
        _ = shutdown_notify.notified() => {
            tracing::info!("Received IPC shutdown request, stopping daemon");
        }
        _ = async {
            #[cfg(unix)]
            {
                sigterm.recv().await;
            }
            #[cfg(not(unix))]
            {
                std::future::pending::<()>().await;
            }
        } => {
            tracing::info!("Received SIGTERM, stopping daemon");
        }
    }

    if let Some(discovery) = discovery_opt {
        let _ = discovery.unregister();
    }
    ipc_task.abort();
    for h in abort_handles {
        h.abort();
    }
    let _ = engine.shutdown().await;

    paths.clean_pid();
    paths.clean_socket();
    tracing::info!("Daemon cleanly stopped");
    Ok(())
}

fn start_daemon_background(
    mode: DaemonRunMode,
    paths: &DaemonPaths,
    device: &DeviceConfig,
    no_copy: bool,
    ephemeral: bool,
    mock_controller: bool,
) -> Result<()> {
    if paths.is_running() {
        println!(
            "Synkrophase daemon is already running (PID: {}).",
            paths.read_pid()?.unwrap_or_default()
        );
        return Ok(());
    }

    paths.ensure_dir_exists()?;
    paths.clean_socket();
    paths.clean_pid();
    let exe = std::env::current_exe().map_err(|e| SynkroError::Config(e.to_string()))?;

    let mut host_info = None;
    let mut args = vec!["--name".to_string(), device.name.clone()];
    if ephemeral {
        args.push("--ephemeral".to_string());
    }
    let mock_env = std::env::var("SYNKRO_MOCK_CONTROLLER")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if mock_controller || mock_env {
        args.push("--mock-controller".to_string());
    }
    args.push("daemon".to_string());
    args.push("run".to_string());
    match mode {
        DaemonRunMode::Host {
            room_code,
            clock_port,
            session_port,
        } => {
            let room = room_code.unwrap_or_else(|| {
                format!("ROOM{}", device.device_id.to_string()[..4].to_uppercase())
            });
            args.push("host".to_string());
            args.push(room.clone());
            args.push("--clock-port".to_string());
            args.push(clock_port.to_string());
            args.push("--session-port".to_string());
            args.push(session_port.to_string());
            host_info = Some((room, session_port, clock_port));
        }
        DaemonRunMode::Join {
            room_code,
            leader_addr,
            leader_id,
            leader_clock_port,
            session_port,
        } => {
            args.push("join".to_string());
            args.push(room_code);
            if let Some(addr) = leader_addr {
                args.push("--leader-addr".to_string());
                args.push(addr.to_string());
            }
            if let Some(id) = leader_id {
                args.push("--leader-id".to_string());
                args.push(id.to_string());
            }
            args.push("--leader-clock-port".to_string());
            args.push(leader_clock_port.to_string());
            args.push("--session-port".to_string());
            args.push(session_port.to_string());
        }
    }

    let log_file = File::options()
        .create(true)
        .append(true)
        .open(&paths.log_path)
        .map_err(|e| SynkroError::Config(format!("Could not open log file: {e}")))?;
    let stdout_log = log_file
        .try_clone()
        .map_err(|e| SynkroError::Config(format!("Could not clone log file handle: {e}")))?;

    let mut child = Command::new(exe)
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_log))
        .stderr(Stdio::from(log_file))
        .spawn()
        .map_err(|e| SynkroError::Config(format!("Failed to spawn daemon process: {e}")))?;

    // Verify IPC readiness by polling child liveness and attempting a socket connect
    let start_wait = std::time::Instant::now();
    let mut socket_ready = false;
    while start_wait.elapsed() < Duration::from_millis(3500) {
        if let Ok(Some(status)) = child.try_wait() {
            let tail = read_log_tail(&paths.log_path, 15);
            return Err(SynkroError::Config(if tail.is_empty() {
                format!("Synkrophase daemon exited immediately ({status})")
            } else {
                format!("Synkrophase daemon exited immediately ({status}):\n{tail}")
            }));
        }
        #[cfg(unix)]
        let ready = paths.socket_path.exists()
            && std::os::unix::net::UnixStream::connect(&paths.socket_path).is_ok();
        #[cfg(not(unix))]
        let ready = paths.socket_path.exists();
        if ready {
            socket_ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    println!(
        "Synkrophase daemon started in background (PID: {}).",
        child.id()
    );
    if let Some((room, session_port, clock_port)) = host_info {
        let lan_ip = local_ip_address::local_ip()
            .ok()
            .and_then(|ip| match ip {
                std::net::IpAddr::V4(v4) if !v4.is_loopback() => Some(ip),
                _ => None,
            })
            .unwrap_or(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST));
        let leader_addr = SocketAddr::new(lan_ip, session_port);
        let invitation = crate::session::invitation::RoomInvitation::new(
            room,
            leader_addr,
            session_port,
            clock_port,
        );
        let cmd = invitation.cli_command();
        if !no_copy && invitation.copy_to_clipboard().is_ok() {
            println!("Room Invitation Command (Copied to clipboard!):\n  {cmd}");
        } else {
            println!("Room Invitation Command:\n  {cmd}");
        }
    }
    println!("Logs: {:?}", paths.log_path);
    if socket_ready {
        println!("Socket: {:?} (Ready)", paths.socket_path);
    } else {
        println!(
            "Socket: {:?} (Initializing — check {:?} if slow)",
            paths.socket_path, paths.log_path
        );
    }
    Ok(())
}

fn read_log_tail(path: &std::path::Path, max_lines: usize) -> String {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return String::new();
    };
    let lines: Vec<&str> = contents.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join("\n").trim().to_string()
}

async fn stop_daemon(paths: &DaemonPaths) -> Result<()> {
    if !paths.is_running() {
        println!("No running Synkrophase daemon found.");
        paths.clean_pid();
        paths.clean_socket();
        return Ok(());
    }

    // Try IPC shutdown first
    #[cfg(unix)]
    if let Ok(mut stream) = UnixStream::connect(&paths.socket_path).await {
        let req = IpcRequest {
            id: Some(1),
            method: "shutdown".to_string(),
            params: serde_json::Value::Null,
        };
        let mut msg = serde_json::to_string(&req).unwrap_or_default();
        msg.push('\n');
        let _ = stream.write_all(msg.as_bytes()).await;
        sleep(Duration::from_millis(300)).await;
    }

    if let Ok(Some(pid)) = paths.read_pid() {
        #[cfg(unix)]
        {
            if unsafe { libc::kill(pid as libc::pid_t, 0) == 0 } {
                unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
                sleep(Duration::from_millis(500)).await;
            }
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
        }
    }

    paths.clean_pid();
    paths.clean_socket();
    println!("Synkrophase daemon stopped.");
    Ok(())
}

async fn status_daemon(paths: &DaemonPaths, json: bool) -> Result<()> {
    if !paths.is_running() {
        if json {
            println!("{}", serde_json::json!({"running": false}));
        } else {
            println!("Synkrophase daemon is not running.");
        }
        return Ok(());
    }

    #[cfg(not(unix))]
    {
        if json {
            println!(
                "{}",
                serde_json::json!({"running": true, "note": "IPC status inspection is only supported on Unix systems"})
            );
        } else {
            println!(
                "Synkrophase daemon is running (PID: {:?}). IPC socket inspection is only supported on Unix.",
                paths.read_pid()?
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    {
        let Ok(mut stream) = UnixStream::connect(&paths.socket_path).await else {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"running": false, "error": "Cannot connect to IPC socket"})
                );
            } else {
                println!(
                    "Synkrophase daemon is running (PID: {:?}), but IPC socket is unresponsive.",
                    paths.read_pid()?
                );
            }
            return Ok(());
        };

        let req = IpcRequest {
            id: Some(1),
            method: "status".to_string(),
            params: serde_json::Value::Null,
        };
        let mut msg = serde_json::to_string(&req).unwrap_or_default();
        msg.push('\n');
        stream.write_all(msg.as_bytes()).await?;

        let (reader, _) = stream.into_split();
        let mut lines = TokioBufReader::new(reader).lines();
        let line_res = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .map_err(|_| {
                SynkroError::Network(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Timed out waiting for daemon status response",
                ))
            })??;
        let Some(line) = line_res else {
            return Err(SynkroError::Network(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "Daemon closed IPC connection before sending status",
            )));
        };
        let resp: IpcResponse =
            serde_json::from_str(&line).map_err(|e| SynkroError::Deserialization(e.to_string()))?;
        if let Some(err) = resp.error {
            return Err(SynkroError::PermissionDenied(err.message));
        }
        if let Some(res) = resp.result {
            if json {
                println!("{}", serde_json::to_string_pretty(&res).unwrap_or_default());
            } else {
                let snapshot: DaemonStatusSnapshot = serde_json::from_value(res)
                    .map_err(|e| SynkroError::Deserialization(e.to_string()))?;
                println!("\n=== Synkrophase Daemon Status ===");
                println!("  Room Code:      {}", snapshot.room_code);
                println!("  Role:           {:?}", snapshot.role);
                println!("  Device Name:    {}", snapshot.device_name);
                println!(
                    "  Is Playing:     {}",
                    if snapshot.is_playing { "Yes" } else { "No" }
                );
                if let Some(title) = snapshot.track_title {
                    let artist = snapshot.track_artist.unwrap_or_else(|| "Unknown".into());
                    println!("  Track:          {} - {}", title, artist);
                }
                println!("  Position:       {:.2}s", snapshot.position_sec);
                println!(
                    "  Clock Offset:   {:+0.2}ms",
                    (snapshot.clock_offset_us as f64) / 1000.0
                );
                println!(
                    "  Drift Status:   {} ({:+0.2}ms)",
                    snapshot.drift_status,
                    (snapshot.drift_offset_us as f64) / 1000.0
                );
                println!("  Peers Online:   {}", snapshot.peers.len());
                for peer in snapshot.peers {
                    println!(
                        "    - {} ({:?}) offset: {:+0.2}ms",
                        peer.name,
                        peer.role,
                        (peer.clock_offset_us as f64) / 1000.0
                    );
                }
                println!();
            }
        }

        Ok(())
    }
}

async fn peers_daemon(paths: &DaemonPaths, json: bool) -> Result<()> {
    if !paths.is_running() {
        if json {
            println!("{}", serde_json::json!({"running": false, "peers": []}));
        } else {
            println!("Synkrophase daemon is not running.");
        }
        return Ok(());
    }

    if let Ok(Some(res)) =
        crate::daemon::IpcClient::send_command_with_paths(paths, "status", serde_json::Value::Null)
            .await
        && let Ok(snapshot) = serde_json::from_value::<DaemonStatusSnapshot>(res)
    {
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&snapshot.peers).unwrap_or_default()
            );
        } else {
            println!("\n=== Connected Peers ({}) ===", snapshot.peers.len());
            println!("  * {} ({:?}) [self]", snapshot.device_name, snapshot.role);
            for peer in snapshot.peers {
                if peer.name != snapshot.device_name {
                    println!(
                        "  - {} ({:?}) offset: {:+0.2}ms",
                        peer.name,
                        peer.role,
                        (peer.clock_offset_us as f64) / 1000.0
                    );
                }
            }
            println!();
        }
    } else {
        println!("Could not retrieve peers from active daemon.");
    }

    Ok(())
}

fn view_daemon_logs(paths: &DaemonPaths, follow: bool) -> Result<()> {
    if !paths.log_path.exists() {
        println!("No log file found at {:?}", paths.log_path);
        return Ok(());
    }

    if follow {
        #[cfg(unix)]
        {
            let _ = Command::new("tail").arg("-f").arg(&paths.log_path).status();
        }
    } else {
        let file = File::open(&paths.log_path).map_err(|e| SynkroError::Config(e.to_string()))?;
        let reader = BufReader::new(file);
        for line in reader.lines().map_while(std::result::Result::ok) {
            println!("{line}");
        }
    }
    Ok(())
}

// Host & Join setup helpers for daemon mode
#[allow(clippy::too_many_arguments)]
async fn setup_host_daemon(
    device: DeviceConfig,
    sync_config: SyncConfig,
    room_code: Option<String>,
    clock_port: u16,
    session_port: u16,
    paths: DaemonPaths,
) -> Result<(
    Arc<SynkroEngine>,
    Arc<IpcServer>,
    Option<Arc<Discovery>>,
    Vec<tokio::task::AbortHandle>,
)> {
    let room = room_code
        .unwrap_or_else(|| format!("ROOM{}", device.device_id.to_string()[..4].to_uppercase()));
    let clock_socket = UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(
        Ipv4Addr::UNSPECIFIED,
        clock_port,
    )))
    .await?;
    let local_clock_port = clock_socket
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(clock_port);
    let session_socket = Arc::new({
        let s = UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::UNSPECIFIED,
            session_port,
        )))
        .await?;
        s.set_broadcast(true)?;
        s
    });
    let bound_session_port = session_socket
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(session_port);
    let local_ip =
        local_ip_address::local_ip().unwrap_or(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST));

    let clock = Arc::new(ClockSync::new(
        clock_socket,
        sync_config.clone(),
        device.device_id,
    ));
    let session = Arc::new(SessionState::new_leader(
        room.clone(),
        device.device_id,
        device.name.clone(),
    ));
    session.set_local_endpoints(
        Some(SocketAddr::new(local_ip, bound_session_port)),
        local_clock_port,
    );
    let controller = create_media_controller();
    let scheduler = Arc::new(IntentScheduler::with_session(
        Arc::clone(&clock) as _,
        Arc::clone(&controller),
        Arc::clone(&session),
    ));
    let drift_evaluator = Arc::new(DriftEvaluator::with_session(
        Arc::clone(&clock) as _,
        Arc::clone(&controller),
        sync_config.zone1_threshold_ms * 1000,
        Arc::clone(&session),
    ));
    let playback: Arc<dyn crate::sync::controller::PlaybackControl> =
        Arc::new(crate::sync::controller::NoopPlaybackControl::default());
    let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();

    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            Arc::clone(&session),
            Arc::clone(&clock),
            Arc::clone(&playback),
            sync_config.clone(),
        )
        .with_controller(Arc::clone(&controller)),
    );

    let discovery = Arc::new(Discovery::new()?);
    let _ = discovery.register_session_with_clock_port(
        &room,
        device.device_id,
        bound_session_port,
        local_clock_port,
    );

    let clock_task = tokio::spawn({
        let c = Arc::clone(&clock);
        async move { c.run_responder().await }
    });

    let broadcast_task = tokio::spawn({
        let b = Arc::clone(&broadcaster);
        let s = Arc::clone(&session_socket);
        let id = device.device_id;
        async move { b.run_broadcast_loop(s, id).await }
    });

    let heartbeat_task = tokio::spawn({
        let sess = Arc::clone(&session);
        let sock = Arc::clone(&session_socket);
        let id = device.device_id;
        let r = room.clone();
        let cfg = sync_config.clone();
        let clk = Arc::clone(&clock);
        async move { run_heartbeat_loop(sess, sock, id, r, None, cfg, Some(clk)).await }
    });

    let role_task = tokio::spawn({
        let sess = Arc::clone(&session);
        let sock = Arc::clone(&session_socket);
        let id = device.device_id;
        let cfg = sync_config.clone();
        let clk = Arc::clone(&clock);
        async move { run_role_manager_loop(sess, sock, id, cfg, Some(clk)).await }
    });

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

    let recv_task = tokio::spawn({
        let sock = Arc::clone(&session_socket);
        async move { runtime.run_receive_loop(sock).await }
    });

    abort_handles.extend([
        clock_task.abort_handle(),
        broadcast_task.abort_handle(),
        heartbeat_task.abort_handle(),
        role_task.abort_handle(),
        recv_task.abort_handle(),
    ]);

    let (engine, mut command_rx) = SynkroEngine::new(
        Arc::clone(&session),
        Arc::clone(&controller),
        Arc::clone(&session_socket),
        None,
        Arc::clone(&clock),
        Arc::clone(&scheduler),
        event_tx.clone(),
        abort_handles.clone(),
    );
    let engine = Arc::new(engine);

    let zero_touch_monitor = FollowerZeroTouchMonitor::new(Arc::clone(&engine));
    let zero_touch_task = tokio::spawn(async move {
        let _ = zero_touch_monitor.run_monitor_loop().await;
    });

    // Command receiver loop
    let cmd_task = {
        let eng = Arc::clone(&engine);
        tokio::spawn(async move {
            while let Some(cmd) = command_rx.recv().await {
                let _ = eng.execute_command(cmd).await;
            }
        })
    };

    let (ipc_server, _) = IpcServer::new(paths, Arc::clone(&engine));
    let ipc_server = Arc::new(ipc_server);

    // Event forwarder to IPC
    let fwd_task = {
        let srv = Arc::clone(&ipc_server);
        tokio::spawn(async move {
            while let Some(event) = event_rx.recv().await {
                srv.broadcast_app_event(&event);
            }
        })
    };

    abort_handles.extend([
        zero_touch_task.abort_handle(),
        cmd_task.abort_handle(),
        fwd_task.abort_handle(),
    ]);

    Ok((engine, ipc_server, Some(discovery), abort_handles))
}

#[allow(clippy::too_many_arguments)]
async fn setup_join_daemon(
    device: DeviceConfig,
    sync_config: SyncConfig,
    room_code: String,
    leader_addr: Option<SocketAddr>,
    leader_id: Option<Uuid>,
    leader_clock_port: u16,
    session_port: u16,
    paths: DaemonPaths,
) -> Result<(
    Arc<SynkroEngine>,
    Arc<IpcServer>,
    Option<Arc<Discovery>>,
    Vec<tokio::task::AbortHandle>,
)> {
    let (resolved_leader_addr, resolved_leader_id, discovered_clock_port) =
        resolve_join_target_with_clock(&room_code, leader_addr, leader_id)?;
    let effective_leader_clock_port = discovered_clock_port.unwrap_or(leader_clock_port);

    let clock_socket =
        UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))).await?;
    let local_clock_port = clock_socket
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(DEFAULT_CLOCK_PORT);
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
            role: Role::Leader,
            session_addr: Some(resolved_leader_addr),
            clock_port: effective_leader_clock_port,
        }],
        QueueState::default(),
    ));

    let leader_clock_addr = SocketAddr::new(resolved_leader_addr.ip(), effective_leader_clock_port);
    if clock.measure_offset(leader_clock_addr).await.is_ok() {
        session.set_clock_offset(clock.residual_offset());
    }

    let session_socket = Arc::new({
        let s = UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::UNSPECIFIED,
            session_port,
        )))
        .await?;
        s.set_broadcast(true)?;
        s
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
        Arc::clone(&clock) as _,
        Arc::clone(&controller),
        Arc::clone(&session),
    ));
    let drift_evaluator = Arc::new(DriftEvaluator::with_session(
        Arc::clone(&clock) as _,
        Arc::clone(&controller),
        sync_config.zone1_threshold_ms * 1000,
        Arc::clone(&session),
    ));
    let playback: Arc<dyn crate::sync::controller::PlaybackControl> =
        Arc::new(crate::sync::controller::NoopPlaybackControl::default());
    let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();

    let clock_task = tokio::spawn({
        let c = Arc::clone(&clock);
        async move { c.run_responder().await }
    });

    let broadcaster = Arc::new(
        LeaderAnchorBroadcaster::new(
            Arc::clone(&session),
            Arc::clone(&clock),
            Arc::clone(&playback),
            sync_config.clone(),
        )
        .with_controller(Arc::clone(&controller)),
    );

    let broadcast_task = tokio::spawn({
        let b = Arc::clone(&broadcaster);
        let s = Arc::clone(&session_socket);
        let id = device.device_id;
        async move { b.run_broadcast_loop(s, id).await }
    });

    let mut abort_handles = spawn_drift_and_clock_tasks(
        Arc::clone(&session),
        Arc::clone(&clock),
        Arc::clone(&drift_evaluator),
        &sync_config,
        event_tx.clone(),
    );

    let heartbeat_task = tokio::spawn({
        let sess = Arc::clone(&session);
        let sock = Arc::clone(&session_socket);
        let id = device.device_id;
        let r = room_code.clone();
        let cfg = sync_config.clone();
        let clk = Arc::clone(&clock);
        async move {
            run_heartbeat_loop(
                sess,
                sock,
                id,
                r,
                Some(resolved_leader_addr),
                cfg,
                Some(clk),
            )
            .await
        }
    });

    let role_task = tokio::spawn({
        let sess = Arc::clone(&session);
        let sock = Arc::clone(&session_socket);
        let id = device.device_id;
        let cfg = sync_config.clone();
        let clk = Arc::clone(&clock);
        async move { run_role_manager_loop(sess, sock, id, cfg, Some(clk)).await }
    });

    let runtime = SessionMessageRuntime::new(Arc::clone(&session), device.name.clone())
        .with_event_tx(event_tx.clone())
        .with_playback(Arc::clone(&playback))
        .with_controller(Arc::clone(&controller))
        .with_clock(Arc::clone(&clock))
        .with_scheduler(Arc::clone(&scheduler))
        .with_drift_evaluator(Arc::clone(&drift_evaluator));

    let recv_task = tokio::spawn({
        let sock = Arc::clone(&session_socket);
        async move { runtime.run_receive_loop(sock).await }
    });

    abort_handles.extend([
        clock_task.abort_handle(),
        broadcast_task.abort_handle(),
        heartbeat_task.abort_handle(),
        role_task.abort_handle(),
        recv_task.abort_handle(),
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

    let (engine, mut command_rx) = SynkroEngine::new(
        Arc::clone(&session),
        Arc::clone(&controller),
        Arc::clone(&session_socket),
        Some(resolved_leader_addr),
        Arc::clone(&clock),
        Arc::clone(&scheduler),
        event_tx.clone(),
        abort_handles.clone(),
    );
    let engine = Arc::new(engine);

    // Command receiver loop
    let cmd_task = {
        let eng = Arc::clone(&engine);
        tokio::spawn(async move {
            while let Some(cmd) = command_rx.recv().await {
                let _ = eng.execute_command(cmd).await;
            }
        })
    };

    // Follower zero-touch monitor for Moderator local player changes
    let zero_touch_monitor = FollowerZeroTouchMonitor::new(Arc::clone(&engine));
    let zero_touch_task = tokio::spawn(async move {
        let _ = zero_touch_monitor.run_monitor_loop().await;
    });

    let (ipc_server, _) = IpcServer::new(paths, Arc::clone(&engine));
    let ipc_server = Arc::new(ipc_server);

    // Event forwarder to IPC
    let fwd_task = {
        let srv = Arc::clone(&ipc_server);
        tokio::spawn(async move {
            while let Some(event) = event_rx.recv().await {
                srv.broadcast_app_event(&event);
            }
        })
    };

    abort_handles.extend([
        cmd_task.abort_handle(),
        zero_touch_task.abort_handle(),
        fwd_task.abort_handle(),
    ]);

    Ok((engine, ipc_server, None, abort_handles))
}
