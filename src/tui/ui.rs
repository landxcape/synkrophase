use ratatui::{
    Frame,
    layout::{Alignment, Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, List, ListItem, Paragraph, Row, Table},
};

use super::app::{InputMode, TuiApp};

pub fn render(frame: &mut Frame, app: &TuiApp) {
    let main_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // Header / Room Bar
            Constraint::Length(4), // Now Playing & Sleek Timeline
            Constraint::Min(8),    // Split: Peers & Clock (left) + Log & Activity (right)
            Constraint::Length(3), // Command & Input bar
        ])
        .split(frame.area());

    render_header(frame, app, main_layout[0]);
    render_playback(frame, app, main_layout[1]);
    render_middle_panel(frame, app, main_layout[2]);
    render_command_bar(frame, app, main_layout[3]);

    if app.show_help {
        render_help_modal(frame, frame.area());
    }
}

fn render_header(frame: &mut Frame, app: &TuiApp, area: ratatui::layout::Rect) {
    let role_span = match app.role {
        crate::protocol::messages::Role::Leader => Span::styled(
            " [LEADER] ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        crate::protocol::messages::Role::Moderator => Span::styled(
            " [MODERATOR] ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Blue)
                .add_modifier(Modifier::BOLD),
        ),
        crate::protocol::messages::Role::Listener => Span::styled(
            " [LISTENER] ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
    };

    let header_line = Line::from(vec![
        Span::styled(
            " Synkrophase ",
            Style::default()
                .fg(Color::Magenta)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("• Room: "),
        Span::styled(
            &app.room_code,
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" • Role: "),
        role_span,
        Span::raw(" • Device: "),
        Span::styled(&app.device_name, Style::default().fg(Color::White)),
    ]);

    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(Color::DarkGray));

    let paragraph = Paragraph::new(header_line)
        .block(block)
        .alignment(Alignment::Left);
    frame.render_widget(paragraph, area);
}

fn render_playback(frame: &mut Frame, app: &TuiApp, area: ratatui::layout::Rect) {
    let border_color = if app.playback.is_playing {
        Color::Green
    } else {
        Color::Yellow
    };

    let block = Block::default()
        .title(" Now Playing ")
        .title_style(
            Style::default()
                .fg(border_color)
                .add_modifier(Modifier::BOLD),
        )
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(Color::DarkGray));

    let inner_area = block.inner(area);
    frame.render_widget(block, area);

    if inner_area.height < 2 {
        return;
    }

    let sub_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(1), Constraint::Length(1)])
        .split(inner_area);

    // Row 1: Track Metadata & Status
    let (icon, state_text) = if app.playback.is_playing {
        ("[Playing] ", "Playing")
    } else {
        ("[Paused] ", "Paused")
    };

    let title = app
        .playback
        .metadata
        .as_ref()
        .map(|m| m.title.as_str())
        .unwrap_or("No track active");

    let artist_album = app
        .playback
        .metadata
        .as_ref()
        .map(|m| {
            let mut s = String::new();
            if let Some(artist) = &m.artist {
                s.push_str(artist);
            }
            if let Some(album) = &m.album {
                if !s.is_empty() {
                    s.push_str(" • ");
                }
                s.push_str(album);
            }
            s
        })
        .unwrap_or_default();

    let meta_line = Line::from(vec![
        Span::styled(
            format!(" {icon}"),
            Style::default()
                .fg(border_color)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            title,
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        ),
        if !artist_album.is_empty() {
            Span::styled(
                format!("   {artist_album}"),
                Style::default().fg(Color::DarkGray),
            )
        } else {
            Span::raw("")
        },
        Span::styled(
            format!("  [{state_text}]"),
            Style::default().fg(border_color),
        ),
    ]);
    frame.render_widget(Paragraph::new(meta_line), sub_layout[0]);

    // Row 2: Sleek Unicode Timeline Slider
    let pos_sec = (app.playback.position_us as f64) / 1_000_000.0;
    let dur_sec = app
        .playback
        .metadata
        .as_ref()
        .and_then(|m| m.duration_us)
        .map(|d| (d as f64) / 1_000_000.0)
        .unwrap_or(0.0);

    let cur_str = format!(
        "{:02}:{:02}",
        (pos_sec / 60.0) as i64,
        (pos_sec % 60.0) as i64
    );
    let total_str = if dur_sec > 0.0 {
        format!(
            "{:02}:{:02}",
            (dur_sec / 60.0) as i64,
            (dur_sec % 60.0) as i64
        )
    } else {
        "--:--".to_string()
    };

    // Calculate slider width available
    let total_width = sub_layout[1].width as usize;

    let (sync_badge_str, sync_color) = if app.is_leader {
        ("   (Leader)".to_string(), Color::Green)
    } else {
        let color = match app.drift.zone {
            1 => Color::Green,
            2 => Color::Yellow,
            _ => Color::Red,
        };
        let formatted = crate::clock::format_offset_smart(app.drift.offset_us);
        (format!("   ({} sync)", formatted), color)
    };

    // Overhead: " " (1) + cur_str (5) + " [" (2) + "] " (2) + total_str (5) + sync_badge_str (~16) = ~31
    let overhead = 18 + sync_badge_str.len();
    let bar_width = total_width.saturating_sub(overhead).max(10);
    let ratio = app.progress_ratio().clamp(0.0, 1.0);
    let filled_chars = ((ratio * bar_width as f64).round() as usize).min(bar_width);
    let unfilled_chars = bar_width.saturating_sub(filled_chars);

    let filled_part: String = if filled_chars > 0 {
        format!("{}●", "━".repeat(filled_chars.saturating_sub(1)))
    } else {
        "●".to_string()
    };
    let unfilled_part: String =
        "─".repeat(unfilled_chars.saturating_sub(if filled_chars == 0 { 1 } else { 0 }));

    let slider_color = if app.playback.is_playing {
        Color::Cyan
    } else {
        Color::Yellow
    };

    let timeline_line = Line::from(vec![
        Span::raw(" "),
        Span::styled(cur_str, Style::default().fg(Color::White)),
        Span::styled(" [", Style::default().fg(Color::DarkGray)),
        Span::styled(
            filled_part,
            Style::default()
                .fg(slider_color)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(unfilled_part, Style::default().fg(Color::Rgb(60, 60, 60))),
        Span::styled("] ", Style::default().fg(Color::DarkGray)),
        Span::styled(total_str, Style::default().fg(Color::DarkGray)),
        Span::styled(sync_badge_str, Style::default().fg(sync_color)),
    ]);
    frame.render_widget(Paragraph::new(timeline_line), sub_layout[1]);
}

fn render_middle_panel(frame: &mut Frame, app: &TuiApp, area: ratatui::layout::Rect) {
    let middle_layout = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
        .split(area);

    // Left Panel: Peers & Drift
    let left_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(4), Constraint::Length(5)])
        .split(middle_layout[0]);

    // Peer Table
    let rows: Vec<Row> = app
        .peers
        .iter()
        .map(|p| {
            let is_self = p.device_id == app.self_id;
            let role_str = match p.role {
                crate::protocol::messages::Role::Leader => "Leader",
                crate::protocol::messages::Role::Moderator => "Moderator",
                crate::protocol::messages::Role::Listener => "Listener",
            };
            let offset_str = if is_self {
                if app.is_leader {
                    "Local (Ref)".to_string()
                } else {
                    crate::clock::format_offset_smart(p.clock_offset_us)
                }
            } else if p.role == crate::protocol::messages::Role::Leader {
                "Reference".to_string()
            } else {
                crate::clock::format_offset_smart(p.clock_offset_us)
            };
            let name_display = if is_self {
                format!("{} (You)", p.name)
            } else {
                p.name.clone()
            };
            let short_id = p.device_id.to_string()[..8].to_string();

            Row::new(vec![
                Span::styled(short_id, Style::default().fg(Color::DarkGray)),
                Span::styled(
                    name_display,
                    if is_self {
                        Style::default().fg(Color::Cyan)
                    } else {
                        Style::default()
                    },
                ),
                Span::raw(role_str),
                Span::styled(offset_str, Style::default().fg(Color::Yellow)),
            ])
        })
        .collect();

    let peer_table = Table::new(
        rows,
        [
            Constraint::Length(9),
            Constraint::Percentage(40),
            Constraint::Percentage(25),
            Constraint::Percentage(35),
        ],
    )
    .header(
        Row::new(vec!["ID", "Peer", "Role", "Offset"]).style(
            Style::default()
                .fg(Color::DarkGray)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(
        Block::default()
            .title(" Room Members ")
            .title_style(
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            )
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(Color::DarkGray)),
    );

    frame.render_widget(peer_table, left_layout[0]);

    // Drift & Network Health
    let drift_color = match app.drift.zone {
        1 => Color::Green,
        2 => Color::Yellow,
        _ => Color::Red,
    };
    let drift_line = Line::from(vec![
        Span::raw("Sync: "),
        Span::styled(
            &app.drift.status,
            Style::default()
                .fg(drift_color)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" | Offset: "),
        Span::styled(
            format!("{:+0.2}ms", (app.drift.offset_us as f64) / 1000.0),
            Style::default().fg(Color::White),
        ),
    ]);

    let rtt_ms = (app.network.srtt_us as f64) / 1000.0;
    let jitter_ms = (app.network.rttvar_us as f64) / 1000.0;
    let rto_ms = (app.network.rto_us as f64) / 1000.0;

    let mut net_spans = vec![
        Span::raw("RTT: "),
        Span::styled(format!("{:.1}ms", rtt_ms), Style::default().fg(Color::Cyan)),
        Span::raw(" | Jitter: "),
        Span::styled(
            format!("{:.1}ms", jitter_ms),
            Style::default().fg(Color::Cyan),
        ),
        Span::raw(" | RTO: "),
        Span::styled(
            format!("{:.0}ms", rto_ms),
            Style::default().fg(Color::Yellow),
        ),
    ];

    if app.network.stale_anchors_dropped > 0 {
        net_spans.push(Span::raw(" | Stale Discarded: "));
        net_spans.push(Span::styled(
            format!("{}", app.network.stale_anchors_dropped),
            Style::default().fg(Color::LightRed),
        ));
    }

    let net_line = Line::from(net_spans);

    let drift_block = Block::default()
        .title(" Clock & Network Health ")
        .title_style(Style::default().fg(drift_color))
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(Color::DarkGray));
    frame.render_widget(
        Paragraph::new(vec![drift_line, net_line]).block(drift_block),
        left_layout[1],
    );

    // Right Panel: Activity Log & Chat (Chronological with scrollback and auto-scroll)
    let available_height = middle_layout[1].height.saturating_sub(2) as usize;
    app.log_viewport_height
        .store(available_height, std::sync::atomic::Ordering::Relaxed);
    let total_logs = app.logs.len();
    let (visible_logs, clamped_offset) = if available_height > 0 && total_logs > available_height {
        let max_scroll = total_logs.saturating_sub(available_height);
        let offset = app.log_scroll_offset.min(max_scroll);
        let end = total_logs.saturating_sub(offset);
        let start = end.saturating_sub(available_height);
        (&app.logs[start..end], offset)
    } else {
        (&app.logs[..], 0)
    };

    let log_items: Vec<ListItem> = visible_logs
        .iter()
        .map(|entry| {
            let src_color = match entry.source.as_str() {
                "System" => Color::Magenta,
                "Leader" => Color::Green,
                _ => Color::Cyan,
            };
            ListItem::new(Line::from(vec![
                Span::styled(
                    format!("[{}] ", entry.timestamp),
                    Style::default().fg(Color::DarkGray),
                ),
                Span::styled(
                    format!("[{}] ", entry.source),
                    Style::default().fg(src_color).add_modifier(Modifier::BOLD),
                ),
                Span::raw(&entry.text),
            ]))
        })
        .collect();

    let (title_str, title_style, border_color) = if clamped_offset > 0 {
        (
            format!(" Activity & Room Chat [↑ +{clamped_offset}] "),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
            Color::Yellow,
        )
    } else {
        (
            " Activity & Room Chat ".to_string(),
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
            Color::DarkGray,
        )
    };

    let logs_list = List::new(log_items).block(
        Block::default()
            .title(title_str)
            .title_style(title_style)
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(border_color)),
    );

    frame.render_widget(logs_list, middle_layout[1]);
}

fn render_command_bar(frame: &mut Frame, app: &TuiApp, area: ratatui::layout::Rect) {
    match app.input_mode {
        InputMode::Normal => {
            let help_line = Line::from(vec![
                Span::styled(
                    "[?] ",
                    Style::default()
                        .fg(Color::Magenta)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Help  • "),
                Span::styled(
                    "[Space] ",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Play/Pause  • "),
                Span::styled(
                    "[←/→] ",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Seek ±5s  • "),
                Span::styled(
                    "[↑/↓] ",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Scroll  • "),
                Span::styled(
                    "[n/p] ",
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Next/Prev  • "),
                Span::styled(
                    "[v] ",
                    Style::default()
                        .fg(Color::Green)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("VolSync  • "),
                Span::styled(
                    "[c] ",
                    Style::default()
                        .fg(Color::Green)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Copy  • "),
                Span::styled(
                    "[/] ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("Chat/Cmd  • "),
                Span::styled(
                    "[q] ",
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                ),
                Span::raw("Quit"),
            ]);

            let block = Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(Color::DarkGray));
            frame.render_widget(
                Paragraph::new(help_line)
                    .block(block)
                    .alignment(Alignment::Center),
                area,
            );
        }
        InputMode::Editing => {
            let input_line = Line::from(vec![
                Span::styled(
                    "Input: ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(&app.input_buffer, Style::default().fg(Color::White)),
                Span::styled("█", Style::default().fg(Color::Yellow)),
            ]);

            let block = Block::default()
                .title(" Send Message or Command (Enter to submit, Esc to cancel) ")
                .title_style(Style::default().fg(Color::Cyan))
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(Color::Cyan));
            frame.render_widget(Paragraph::new(input_line).block(block), area);
        }
    }
}

fn render_help_modal(frame: &mut Frame, area: ratatui::layout::Rect) {
    let popup_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage(15),
            Constraint::Percentage(70),
            Constraint::Percentage(15),
        ])
        .split(area);

    let center_layout = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(20),
            Constraint::Percentage(60),
            Constraint::Percentage(20),
        ])
        .split(popup_layout[1]);

    let modal_area = center_layout[1];

    frame.render_widget(ratatui::widgets::Clear, modal_area);

    let help_text = vec![
        Line::from(vec![Span::styled(
            "Hotkeys (Normal Mode):",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        )]),
        Line::from(vec![
            Span::styled("  [Space]     ", Style::default().fg(Color::Cyan)),
            Span::raw("Toggle Play / Pause"),
        ]),
        Line::from(vec![
            Span::styled("  [← / →]     ", Style::default().fg(Color::Cyan)),
            Span::raw("Micro-seek backward / forward ±5s"),
        ]),
        Line::from(vec![
            Span::styled("  [↑ / ↓]     ", Style::default().fg(Color::Cyan)),
            Span::raw("Scroll activity & chat up / down (or [k / j])"),
        ]),
        Line::from(vec![
            Span::styled("  [PgUp/PgDn] ", Style::default().fg(Color::Cyan)),
            Span::raw("Scroll activity & chat page up / down ([Home/End])"),
        ]),
        Line::from(vec![
            Span::styled("  [n]         ", Style::default().fg(Color::Cyan)),
            Span::raw("Next track (Spotify / Apple Music)"),
        ]),
        Line::from(vec![
            Span::styled("  [p]         ", Style::default().fg(Color::Cyan)),
            Span::raw("Previous track (Spotify / Apple Music)"),
        ]),
        Line::from(vec![
            Span::styled("  [v]         ", Style::default().fg(Color::Cyan)),
            Span::raw("One-shot volume sync (broadcast host volume to room)"),
        ]),
        Line::from(vec![
            Span::styled("  [c]         ", Style::default().fg(Color::Cyan)),
            Span::raw("Copy room invitation / join command to clipboard"),
        ]),
        Line::from(vec![
            Span::styled("  [/] or [i]  ", Style::default().fg(Color::Cyan)),
            Span::raw("Open Chat & Slash Command input prompt"),
        ]),
        Line::from(vec![
            Span::styled("  [?] or [h]  ", Style::default().fg(Color::Cyan)),
            Span::raw("Toggle this Help Dialog"),
        ]),
        Line::from(vec![
            Span::styled("  [q]         ", Style::default().fg(Color::Red)),
            Span::raw("Leave room and quit"),
        ]),
        Line::raw(""),
        Line::from(vec![Span::styled(
            "Slash Commands (Input Mode):",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        )]),
        Line::from(vec![
            Span::styled("  /play, /pause ", Style::default().fg(Color::Green)),
            Span::raw("Control playback across all peers"),
        ]),
        Line::from(vec![
            Span::styled("  /next, /prev  ", Style::default().fg(Color::Green)),
            Span::raw("Skip to next or previous track"),
        ]),
        Line::from(vec![
            Span::styled("  /seek <sec>   ", Style::default().fg(Color::Green)),
            Span::raw("Jump to absolute timeline position (e.g. /seek 90)"),
        ]),
        Line::from(vec![
            Span::styled("  /vol [0-100]  ", Style::default().fg(Color::Green)),
            Span::raw("Sync room volume (e.g. /vol 80 or /vol to mirror self)"),
        ]),
        Line::from(vec![
            Span::styled("  /sync         ", Style::default().fg(Color::Green)),
            Span::raw("Display clock synchronization health and offset"),
        ]),
        Line::from(vec![
            Span::styled("  /copy, /share ", Style::default().fg(Color::Green)),
            Span::raw("Copy room invitation / join command to clipboard"),
        ]),
        Line::from(vec![
            Span::styled("  /transfer <p> ", Style::default().fg(Color::Green)),
            Span::raw("Transfer leadership to peer name or UUID prefix"),
        ]),
        Line::from(vec![
            Span::styled("  /role <p> <r> ", Style::default().fg(Color::Green)),
            Span::raw("Assign role (leader, moderator, listener) to peer"),
        ]),
        Line::from(vec![
            Span::styled("  /shutdown     ", Style::default().fg(Color::Red)),
            Span::raw("Terminate daemon and stop session (attached mode)"),
        ]),
        Line::from(vec![
            Span::styled("  /help         ", Style::default().fg(Color::Green)),
            Span::raw("Toggle this help popup"),
        ]),
        Line::from(vec![
            Span::styled("  /quit, /exit  ", Style::default().fg(Color::Green)),
            Span::raw("Gracefully disconnect / detach"),
        ]),
        Line::raw(""),
        Line::from(vec![Span::styled(
            "Press [?] or [Esc] to close this help window.",
            Style::default().fg(Color::DarkGray),
        )]),
    ];

    let block = Block::default()
        .title(" Synkrophase Quick Reference ")
        .title_style(
            Style::default()
                .fg(Color::Magenta)
                .add_modifier(Modifier::BOLD),
        )
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(Color::Magenta));

    frame.render_widget(Paragraph::new(help_text).block(block), modal_area);
}
