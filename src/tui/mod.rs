pub mod app;
pub mod attached;
pub mod backend;
pub mod event;
pub mod ui;

use std::io::stdout;
use std::sync::Arc;
use std::time::Duration;

use crossterm::{
    event::{Event, EventStream},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures::StreamExt;
use ratatui::{Terminal, backend::CrosstermBackend};
use tokio::sync::mpsc;

use crate::error::Result;
use crate::session::engine::SynkroEngine;
pub use app::{AppEvent, TuiApp};
pub use attached::run_attached_tui;
pub use backend::{IpcBackend, LocalEngineBackend, TuiBackend};

pub(super) struct TerminalGuard(bool);

impl TerminalGuard {
    pub(super) fn enter() -> Result<Self> {
        enable_raw_mode()?;
        if let Err(e) = execute!(stdout(), EnterAlternateScreen) {
            let _ = disable_raw_mode();
            return Err(e.into());
        }
        Ok(Self(true))
    }

    pub(super) fn finish(mut self) -> Result<()> {
        if self.0 {
            self.0 = false;
            disable_raw_mode()?;
            execute!(stdout(), LeaveAlternateScreen, crossterm::cursor::Show)?;
        }
        Ok(())
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if self.0 {
            let _ = disable_raw_mode();
            let _ = execute!(stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
        }
    }
}

pub async fn run_tui(
    engine: Arc<SynkroEngine>,
    room_code: String,
    device_name: String,
    invitation: Option<crate::session::invitation::RoomInvitation>,
    mut event_rx: mpsc::UnboundedReceiver<AppEvent>,
    event_tx: mpsc::UnboundedSender<AppEvent>,
) -> Result<()> {
    let terminal_guard = TerminalGuard::enter()?;
    let crossterm_backend = CrosstermBackend::new(stdout());
    let mut terminal = Terminal::new(crossterm_backend)?;

    let session = engine.session();
    let controller = engine.controller();
    let self_id = session.self_id();
    let role = session.role();

    let mut app = TuiApp::new(
        room_code,
        device_name,
        self_id,
        role,
        session,
        Arc::clone(&controller),
        event_tx.clone(),
    );
    app.invitation = invitation;

    let backend = LocalEngineBackend::new(Arc::clone(&engine));

    // Initial state query
    if let Ok(state) = controller.get_playback_state().await {
        app.playback = state;
    }

    // Terminal keyboard event reader task
    let mut reader = EventStream::new();
    let event_tx_keys = event_tx.clone();
    let key_task = tokio::spawn(async move {
        while let Some(Ok(event)) = reader.next().await {
            if let Event::Key(key) = event {
                let _ = event_tx_keys.send(AppEvent::Key(key));
            }
        }
    });

    // Tick loop for periodic UI updates, player position polling, and network stats
    let event_tx_tick = event_tx.clone();
    let controller_poll = Arc::clone(&controller);
    let clock_poll = engine.clock();
    let tick_task = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if let Ok(state) = controller_poll.get_playback_state().await {
                let _ = event_tx_tick.send(AppEvent::PlaybackUpdate(state));
            }
            let _ = event_tx_tick.send(AppEvent::NetworkUpdate(clock_poll.network_stats()));
            let _ = event_tx_tick.send(AppEvent::Tick);
        }
    });

    while !app.should_quit {
        // Update peer list and role dynamically from session registry if local
        if let Some(sess) = &app.session {
            let mut members: Vec<_> = sess
                .all_alive_peers()
                .into_iter()
                .map(|(_, e)| e.info)
                .collect();
            members.push(sess.self_info());
            // Deduplicate in case self was somehow recorded in peers
            members.sort_by_key(|p| p.device_id);
            members.dedup_by_key(|p| p.device_id);
            app.peers = members;
            app.role = sess.role();
            app.is_leader = sess.is_leader();
        }

        terminal.draw(|f| ui::render(f, &app))?;

        if let Some(event) = event_rx.recv().await {
            match event {
                AppEvent::Tick => {}
                AppEvent::Key(key) => {
                    if let Err(e) = event::handle_key_event(&mut app, key, &backend).await {
                        app.add_log("Error".to_string(), e.to_string());
                    }
                }
                AppEvent::Log { source, text } => {
                    app.add_log(source, text);
                }
                AppEvent::PlaybackUpdate(state) => {
                    app.playback = state;
                }
                AppEvent::DriftUpdate(offset_us, zone, status) => {
                    app.drift.offset_us = offset_us;
                    app.drift.zone = zone;
                    app.drift.status = status;
                }
                AppEvent::NetworkUpdate(stats) => {
                    app.network = stats;
                }
                AppEvent::PeerListUpdate(peers) => {
                    app.update_peer_list(peers);
                }
                AppEvent::RoleUpdate(role) => {
                    if app.role != role {
                        app.add_log(
                            "System".to_string(),
                            format!("Role updated: {:?} -> {:?}", app.role, role),
                        );
                        app.role = role;
                        app.is_leader = matches!(role, crate::protocol::messages::Role::Leader);
                    }
                }
            }
        }
    }

    key_task.abort();
    tick_task.abort();
    terminal_guard.finish()?;

    Ok(())
}
