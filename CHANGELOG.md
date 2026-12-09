# Changelog

All notable changes to Synkrophase are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.9.0] - 2026-12-09

### Added
- **Peer Endpoint Wire Metadata (`PeerInfo`)**: Extended `PeerInfo` with serde-defaulted `session_addr` and `clock_port` fields, propagating non-default clock ports via mDNS TXT records, `RoomInvitation`, and IPC `"invite"` responses so peers can dynamically resolve leader endpoints across failover.
- **IPC Peer Lookup & Leader Promotion**: Added `resolve_target_uuid` supporting full UUIDs, UUID prefixes, and peer name/prefix lookup across `"transfer"` and `"assign_role"`, and enabled `"Leader"` role assignment via IPC.
- **Live Diagnostic Probes (`synkro doctor`)**: Upgraded `check_multicast` to run an active UDP multicast loopback send/receive probe on `224.0.0.251`, added Unix IPC socket responsiveness verification for running daemons, and added stale PID file detection/cleanup in `synkro doctor --fix`.
- **Simulation Live Mock Controller (`MockMediaController::with_live_clock`)**: Preserved deterministic static positioning for unit tests while enabling elapsed playback advancement, persistent volume, and track transitions for `--mock-controller` CLI/daemon testing.

### Changed
- **Moderator Zero-Touch Scoping**: Kept Leader zero-touch control full (`Play`, `Pause`, `Scrub`, `TrackTransition`), while scoping Moderator zero-touch monitoring to `Play`/`Pause` and large scrubs (`> 1.5s`), eliminating spurious `NextTrack` proposals on natural song completion. Moderator track skips remain available via CLI, TUI, and GUI.
- **Sync Timing & Hybrid Pre-Dispatch**: Updated `SyncConfig` defaults (`zone1_threshold_ms: 80`, `clock_refresh_secs: 10`, `sync_eval_interval_ms: 500`), upgraded `TimelineTracer::wait_until_deadline` to hybrid coarse-sleep + micro-poll with frozen-clock safety, and isolated read-only `DriftEvaluator::evaluate_drift` from control-loop state.
- **Daemon Launch & Status Hardening**: Forwarded global `--name`, `--ephemeral`, and `--mock-controller` (`SYNKRO_MOCK_CONTROLLER`) flags through `synkro daemon start` to `synkro daemon run`, polling child liveness (surfacing tail logs on immediate exit) and actual Unix socket connectability up to 3.5s, plus added 3s read timeouts and error propagation in `status_daemon` and `IpcClient`.

### Fixed
- **Multi-Slot Echo Suppression & Track-Change Guards**: Converted `ExpectedPlayerState` to independent per-dimension slots (`playing_set_at`, `position_set_at`), pre-registered expectations before async OS commands, skipped redundant resume seeks within 300ms, and suppressed scrub echo detection during track transitions.
- **Failover, Clock Reset, & Case-Insensitive Rooms**: Enforced case-insensitive `room_code` matching across joins and heartbeats, reset PTP sync state (`ClockSync::reset_sync`) on leadership transitions, demoted prior leaders cleanly to `Moderator` while preserving `Listener` peers (`recognize_leader`), and dynamically tracked `current_leader_addr()`.
- **Platform Media Controllers (macOS, Linux, Windows)**: Escaped AppleScript strings (`escape_applescript_str`), validated/normalized Spotify URIs, switched macOS position/duration parsing to integer ms with locale comma-decimal handling and `-1743` error surfacing, cached macOS state for 100ms, canonicalized Linux Spotify web URLs and fixed MPRIS `Seek` fallback, and fixed Windows GSMTC session priority ordering and rate-scaled position extrapolation.
- **TUI & IPC Resilience**: Added RAII `TerminalGuard` cleanup and non-fatal key error logging in foreground and attached TUI loops, synced `AppEvent::RoleUpdate`, validated `/seek` and `/vol` slash commands, clamped log scroll to viewport height, handled broadcast `RecvError::Lagged`, and included self in `DaemonStatusSnapshot.peers`.

### Security
- **Strict RBAC & Non-Authoritative Heartbeats**: Prevented heartbeats from mutating existing peer roles, ignored `LeaderElected` / `TransferLeadership` / `AssignRole` / `RoleAssigned` messages from unauthorized or non-leader senders, enforced role checks on `SetVolume` and playback intents, and verified room split-brain resolution deterministically by lowest UUID.

## [0.8.5] - 2026-11-07

### Added
- **Balanced macOS Active Player Detection**: Overhauled `MacOsMediaController` across `query_active_player`, `action_script`, `get_track_identity`, and `load_track` to dynamically detect and follow whichever player (Spotify or Apple Music) is actively playing, has a loaded track, or is frontmost, completely removing the legacy static bias toward Spotify.
- **Zero-Friction Cross-Player Track Loading**: Updated `load_track` to respect the local follower's active media player. Followers on Apple Music now search and play tracks in Apple Music by title and artist, even when receiving incoming Spotify URIs from peers, avoiding disruptive player hijacks.
- **Pre-Deadline Echo Cancellation**: `IntentScheduler::execute_intent` now pre-registers expected player states before entering pre-dispatch deadline sleeps, preventing zero-touch monitors from catching pre-actuated peer states and emitting feedback loops during the 200–300ms lead-time window.
- **Decoupled Play/Pause and Seek Expectation Consumption**: Added `check_and_consume_expected_play_pause` and `check_and_consume_expected_seek` to `SessionState`, preventing track resume offsets from invalidating play/pause echo suppression.

### Fixed
- **Play/Pause and Scrub Echo Oscillation Loop**: Resolved an infinite feedback loop where zero-touch OS player state polling (`FollowerZeroTouchMonitor` and `LeaderAnchorBroadcaster`) misidentified Synkrophase's own scheduled commands as unprompted manual user actions.
- **Decoupled Seek-from-Resume Deadband Guard**: Updated `IntentScheduler` to avoid issuing disruptive `seek_to` commands during resume actions when the local media position is already within a 300ms deadband of the target.
- **State-Transition Settling Window**: Integrated a 1,500ms buffering grace period into `DriftEvaluator` triggered upon leader play/pause transitions to suppress premature micro-seeks while decoders prime.
- **Drift Reconciliation Echo Suppression**: Wired `SessionState` into `DriftEvaluator` via `with_session`, ensuring pause, resume, and micro-seek commands executed during drift correction pre-register expectations to suppress echoes.

## [0.8.4] - 2026-11-02

### Fixed
- **Join Handshake & State Confirmation Guardrail**: Added `is_join_confirmed` state tracking in `SessionState` and implemented `perform_join_handshake` with automatic retries (5 attempts, 500ms intervals). Unconfirmed joiners are strictly barred from participating in failover elections, preventing joining nodes from erroneously promoting themselves to Leader and opening phantom rooms when packets are dropped or delayed.
- **Follower Port Collision Resolution**: Changed default follower `session_port` to `0` (ephemeral allocation). Follower binds a dynamic port while the leader replies to packet source addresses (`src`), resolving `EADDRINUSE` port collisions when multiple instances run on the same network or host.
- **Same-Machine Audio & State Loop Isolation**: Prevented multi-instance acoustic and timeline feedback loops by adding a simulated mock media controller engine (`--mock-controller`) and transient device identity generation (`--ephemeral`).

### Added
- **Daemon Start Room Invitation Clipboard Copy**: `synkro daemon start host` now pre-generates the room code, resolves the primary LAN IPv4 socket address, outputs the canonical invitation command to the terminal, and copies `synkro join <ROOM> --leader-addr <IP:PORT>` directly to the system clipboard upon launch (respects `--no-copy`).
- **Dedicated `synkro peers` CLI Command**: Introduced a first-class `synkro peers` top-level command and `synkro daemon peers` alias to display online peers, roles, and clock offsets without verbose status data.

## [0.8.3] - 2026-10-25

### Added
- **Explicit LAN IPv4 mDNS Advertisement**: `Discovery::register_session` now resolves and publishes the primary routable LAN IPv4 address instead of an empty string, preventing mDNS from advertising loopback or virtual interface addresses.
- **Targeted Fast-Path Session Discovery**: Introduced `find_session_by_room` to immediately return upon resolving the target room code, eliminating the 2.0-second blocking timeout on discovery attempts.
- **Port Auto-Defaulting on `--leader-addr`**: Added `parse_socket_addr_with_default_port` accepting standalone IPv4/IPv6 addresses (e.g. `192.168.1.50`) and automatically defaulting session traffic to port `5871`.
- **Leader Address IPC Exposure**: `DaemonStatusSnapshot` now populates `leader_addr` for the active leader session, allowing connected clients and GUIs to format and share complete invite commands.

## [0.8.2] - 2026-10-19

### Added
- **Diagnostic and Auto-Repair Suite (`synkro doctor`)**: Integrated a comprehensive pre-flight verification and remediation command:
  - **Media Controller & Permissions Check**: Verifies active media players (Spotify / Apple Music) and measures controller round-trip latency. Detects macOS AppleScript TCC automation permission denials (`-1743`) with direct remediation advice.
  - **Network & Monotonic Clock Check**: Inspects primary LAN IPv4 interfaces and measures high-resolution hardware monotonic timer granularity ($< 50\text{ns}$).
  - **Port Availability Check**: Probes UDP ports `5870` (PTP Clock Sync) and `5871` (Session traffic). Intelligently recognizes when ports are occupied by an active Synkrophase background daemon, preventing false-positive conflicts.
  - **Multicast Discovery Check**: Verifies UDP multicast loopback capabilities for mDNS peer discovery (`224.0.0.251:5353`), noting manual `--leader-addr` fallbacks.
  - **Daemon & IPC Health Check**: Detects orphaned socket files (`synkro.sock`) and dead PID references when the background daemon terminates abruptly.
- **Auto-Repair Engine (`synkro doctor --fix`)**: Automatically and safely resolves detected fixable environment issues, unlinking stale sockets, clearing orphaned PID locks, ensuring the daemon base directory exists, and launching media players.
- **Machine-Readable Diagnostics (`synkro doctor --json`)**: Exports complete diagnostic check structures in formatted JSON for shell scripting, status bars (Waybar / SketchyBar), and automated CI pipelines.

## [0.8.1] - 2026-10-18

### Fixed
- **Dynamic Role Updates in TUI**: Added `TuiApp::update_peer_list` to dynamically re-evaluate and update `self.role` and `self.is_leader` upon receiving peer updates, fixing stale role badges after leadership transfers or promotions in attached and foreground runners.
- **Volume Range Validation at IPC Boundary**: Enforced strict `0..=100` range validation on the `"volume"` IPC command handler, rejecting out-of-range values with `400 Bad Request` and preventing integer wrap-around.
- **Attached TUI Disconnection Feedback**: Emitted a prominent warning in the activity log when the daemon IPC connection terminates or drops, preventing the dashboard from silently idling.

### Added
- **Positional Room Code for Host**: `synkro host` now supports passing room codes positionally (`synkro host MYROOM`) as well as via `--room-code MYROOM` or generating a random code when omitted.

### Documentation
- **Platform Capability Matrix**: Added an explicit capability matrix distinguishing full cross-platform player sync and interactive TUI (macOS, Linux, Windows) from Unix-only background daemon IPC.
- **Acoustic Deadband Nuance**: Refined summary descriptions to emphasize targeted playback deadband alignment rather than sample-accurate phase lock.

## [0.8.0] - 2026-10-18

### Added
- **Interactive TUI Daemon Attachment (`synkro attach`)**: Added `synkro attach` and `synkro daemon attach` commands to attach the full interactive Ratatui dashboard to a running background daemon over Unix domain socket IPC (`synkro.sock`).
- **Unified TUI Abstraction (`TuiBackend`)**: Unified command dispatch across in-process foreground sessions (`LocalEngineBackend`) and attached daemon sessions (`IpcBackend`), sharing identical widgets, keybindings, progress tracking, and chat buffer.
- **IPC Real-Time Event Streaming**: Extended `IpcServer` with `broadcast_app_event` to stream `playback_update`, `peer_update`, `drift_update`, `network_update`, and room `log`/chat messages to connected subscribers. Periodic 200ms status polling activates only when subscribers are connected.
- **Clean Detach Lifecycle**: Pressing `q` or `Esc` in attached mode detaches cleanly, leaving the background daemon running undisturbed. An explicit `/shutdown` slash command allows remote daemon shutdown.
- **Role-Gated Bidirectional Native Player State Synchronization**: Native player controls (play, pause, scrub) initiated in Spotify or Apple Music by the `Leader` or `Moderator` propagate room-wide as scheduled `PlaybackIntent`s and authoritative `SyncAnchor`s. Read-only `Listener` nodes are rejected by leader RBAC.
- **Active Daemon Guardrails**: `synkro host` and `synkro join` detect running background daemons on startup and abort with an informative message pointing to `synkro attach`.

### Fixed
- **Windows MSVC Compilation**: Fixed cross-platform target builds by removing Unix-only gating on `DaemonPaths` in `IpcClient` and properly gating terminal I/O imports in the attached runner.
- **Play/Pause Anchor Reconciliation**: `DriftEvaluator` now pauses the local player when the incoming anchor is paused, resumes when playing, and aligns paused playback position discrepancies exceeding 200ms.
- **Joiner Initial Playback State**: Leader persists its authoritative `SyncAnchor` in `SessionState` so newly joined followers synchronize track and play/pause status immediately upon `JoinAccepted`.

## [0.7.4] - 2026-10-15

### Added
- **Closed-Loop Seek Priming Compensation**: Added `default_seek_priming_lead_us()` to `MediaController` trait with a 120ms baseline across macOS, Linux, and Windows controllers (0ms for Mock). Seeks pre-compensate for decoder flush and DAC ring buffer fill delay (`target_seek_position_us = expected_position_us + actuation_delay_us + priming_lead_us`).
- **Post-Settling Residual Auto-Calibration**: `DriftEvaluator` measures residual drift on the first steady-state sample following the 2,500ms post-seek settling window, adjusting the priming lead by residual error ($e_{\text{residual}}$) clamped within $0\text{--}350\text{ms}$.
- **Discontinuity Protection**: Manual scrubs and track transitions disarm pending seek calibration to prevent false lead adjustments.

## [0.7.3] - 2026-10-15

### Fixed
- **Zone 1 Deadband Threshold**: Widened the Zone 1 deadband from $50\text{ms}$ to $80\text{ms}$ to prevent acoustic micro-seek thrashing on players that lack rate-scaling capabilities.
- **Fixed-Rate Player Zone 2 Persistence Gate**: In Zone 2 ($80\text{ms}\text{--}\text{Adaptive Threshold}$), controllers without rate control must persist in Zone 2 continuously for $\ge 3.0\text{s}$ before escalating to seek, filtering out transient network or playback jitter.
- **Time-Bounded Rate Nudging**: Active rate nudging ($0.99\times / 1.01\times$) on rate-capable players is capped at a $3.5\text{s}$ hard deadline; if playback does not re-enter Zone 1 within this window, the engine restores the rate to $1.0\times$ and falls through to a corrective micro-seek.
- **Extended Post-Seek Settling Window**: Increased the post-seek grace settling window from $1,500\text{ms}$ to $2,500\text{ms}$ to accommodate slow player buffer priming before evaluating subsequent drift.

## [0.7.2] - 2026-10-15

### Fixed
- **Linux MPRIS Metadata & Track Recognition**: Implemented recursive D-Bus variant unwrapping in `LinuxMediaController` to properly unpack `a{sv}` metadata dictionaries. Fixes an issue where song titles and artists appeared unrecognized or empty on Linux.
- **Linux Drift Settling & Seek Execution**: In `seek_to()`, dynamically extract the player's active `mpris:trackid` from metadata rather than using a static fallback path. Fixes a bug where Spotify silently dropped `SetPosition` commands due to mismatched track identifiers, leaving Linux followers permanently drifting in Zone 3 (+500ms).
- **Linux Flatpak/Snap Player Prioritization**: Matched player service bus names using `.contains("spotify")` instead of `.ends_with(".spotify")`, ensuring instances running under Flatpak or Snap are prioritized correctly.

## [0.7.1] - 2026-10-15

### Fixed
- **Host Anchor Filtering**: Enforced strict anchor acceptance rules in `SessionMessageRuntime`. Leaders now unconditionally reject incoming `SyncAnchor` envelopes from peers, and followers strictly reject anchors from any node other than the active leader. Prevents desynchronization if demoted hosts or rogue peers broadcast sync anchors.

### Documentation
- **Clock Precision vs. Audible Sound Grounding**: Clarified the technical distinction between PTP-lite control-plane clock sync (<1ms precision) and physical acoustic output bounded by the ~50ms perceptual deadband (`Zone 1`), external player IPC latencies, and native OS audio buffer queues.
- **Partition Consistency Model**: Documented the eventual-convergence model via role hierarchy (`Leader > Moderator > Listener`) and lowest-UUID tie-breaks on network reconnection, explaining the intentional omission of distributed consensus (Raft/Paxos).

## [0.7.0] - 2026-10-15

### Fixed
- **Windows GSMTC Timeline Position Extrapolation**: Extrapolate live playback positions from `timeline.LastUpdatedTime()` in `windows.rs`. Resolves an issue where Windows followers remained permanently stuck in settling or drifting states due to WinRT returning a static position snapshot.
- **Failover Drift Evaluation Suppression**: Followers promoted to host immediately halt active drift tasks and emit `Leader (Ref)` to prevent self-evaluating against departed leaders.
- **Dynamic Leader Address Resolution in Clock Refresh**: The follower clock refresh loop now dynamically queries the active leader's network address and clears residual offsets upon host promotion, preventing RTO probe timeouts and exponential backoff after failover.
- **Spec-Driven Rate Capability Detection & Drift Fallback**: Added `supports_rate_control()` to `MediaController`. On Linux, the controller dynamically inspects MPRIS `MinimumRate` and `MaximumRate` D-Bus properties to detect fixed-rate players. If rate control is unsupported or unconfirmed, drift evaluation proceeds directly to the outlier-confirmed seek tier rather than stalling.

### Changed
- **Legacy Controller Pruning**: Removed orphaned `SyncController`, `FollowerSyncRuntime`, and uninvoked sync hooks in `SessionMessageRuntime`, standardizing all drift evaluation on `DriftEvaluator`.

## [0.6.9] - 2026-10-12

### Fixed
- **Timeline Synchronization Across Leader Transitions**: Fixed an issue where followers could stop synchronizing after a host departed or leadership changed, caused by stale packet filters rejecting valid timestamps from the new leader.
- **Drift Recovery Responsiveness**: Capped the adaptive seek threshold under noisy network conditions to prevent prolonged recovery delays during high jitter.

### Added
- **Failover Simulation Coverage**: Extended the chaos simulation suite to verify seamless re-synchronization across dynamic host transitions.

## [0.6.8] - 2026-10-12

### Added
- **RFC-6298 Adaptive Clock Timeout**: Dynamic retransmission and probe timeouts (`RTO`) based on smoothed round-trip time (`SRTT`) and variance (`RTTVAR`), scaling between a 50ms baseline floor on low-latency LANs and 1,500ms on congested networks.
- **Monotonic Packet Sequencing**: Reference-time watermark checking in `SessionState` to discard stale, out-of-order anchor packets delayed in transit.
- **Adaptive Drift Thresholding**: Dynamic Zone 3 micro-seek boundaries scaled with measured network variance to prevent false seek cuts during transient jitter bursts.
- **Live Network Telemetry**: Integrated real-time tracking of `RTT`, `Jitter`, `RTO`, and discarded stale packet counts into `NetworkStats`, displayed in the TUI health panel and `synkro status`.
- **Sustained Simulation Benchmark Suite**: Added 11 automated real-world chaos benchmarks in `tests/simulation.rs`, including 40-cycle sustained hardware crystal PPM drift and 30-anchor continuous noisy Wi-Fi streaming.

## [0.6.7] - 2026-10-11

### Fixed
- **Resilient Playback-Rate Restoration**: The evaluator now retains adjusted-rate state and retries resetting the player's rate to 1.0 if the media controller encounters a transient failure, ensuring the player is never permanently stranded at $0.99\times$ or $1.01\times$.
- **Clock UDP Receiver Error Resilience**: Converted the clock synchronization receiver task into an error-resilient loop that logs warnings and backs off on transient socket errors rather than terminating permanently.
- **Rate-Aware Scrub Detection**: Multiplied elapsed reference time by the active playback rate when predicting expected leader media position, eliminating false scrub detection alarms during non-$1.0\times$ playback.

## [0.6.6] - 2026-10-11

### Fixed
- **Clock Sync Socket Contention**: Replaced multiple concurrent `recv_from()` calls on the clock UDP socket with a single dedicated receiver loop in `ClockSync` that dispatches incoming requests and broadcasts responses to callers.
- **Clock Sync Exact Target Matching**: Fixed `measure_offset` packet filtering to compare exact `SocketAddr` (`src == target_addr`) rather than port-only matching, eliminating response cross-contamination across peers.
- **Clock Reference Underflow Guard**: Replaced raw casting in `reference_now()` with `now.saturating_add(self.offset()).max(0) as u64` to prevent negative offsets from overflowing to `u64::MAX`.
- **Post-Seek Settling Grace Period**: Introduced `is_timeline_discontinuity()` to distinguish continuous periodic anchors from true player disruptions (scrubs, track switches, state changes), ensuring routine 1-second anchors honor the 1500ms post-seek settling window without re-seeking.
- **Playback Rate Restoration**: Tracked active rate adjustments in `DriftEvaluator` and automatically restored the player rate to 1.0 upon returning to Zone 1 (`Locked`) or initiating a micro-seek.
- **Unified Drift Smoothing & Reconciler Hysteresis**: Consolidated separate display and reconciliation history buffers into a single shared median window. Applied full hysteresis banding (+25ms release margin for Zone 1) to `evaluate_and_reconcile()`, preventing rate flapping around the 50ms boundary.
- **Broadcaster Pause/Resume Trajectory Tracking**: Added `last_is_playing` tracking to immediately broadcast anchors on play/pause transitions and reset sample baselines on resume, eliminating false scrub detection alarms after pauses.
- **Instant Anchor Notification Waking**: Updated follower and background daemon drift loops to listen to `notify_event`, executing drift evaluations immediately upon anchor arrival over UDP.

### Added
- **CI Quality Gate**: Added automated `cargo test --all-targets`, `cargo clippy --all-targets -- -D warnings`, and `cargo fmt --check` pre-requisite verification to the GitHub Actions release workflow.

## [0.6.5] - 2026-10-11

### Added
- **TUI Activity & Chat Scrollback**: Added interactive history navigation using `↑`/`↓`, `k`/`j`, `PageUp`/`PageDown`, `Home`, and `End`, with a dynamic header badge (`Activity & Room Chat [↑ +N]`) and border highlight.
- **TUI Auto-Scroll Boundary Management**: Chronological message ordering with bounded auto-scroll that docks recent messages inside panel borders.
- **Documentation**: Expanded README with complete CLI command listings, port specifications (`5870/UDP`, `5871/UDP`), clipboard behavior, and OS permission requirements.

## [0.6.4] - 2026-10-10

### Added
- **Join Track Reconciliation**: When joining a room, followers receive the host's active track in `JoinAccepted` and automatically load the track, mirror play/pause state, and seek to the current playback position.
- **Windows GSMTC Adaptive Convergence**: Replaced fixed startup delays with an adaptive polling loop that repeatedly checks WinRT media state and calls `TryPlayAsync` until playback starts.

## [0.6.3] - 2026-10-10

### Changed
- **Decoupled Internal Timeline Offset from Displayed Clock Difference**: Preserved the internal monotonic timeline offset for playback calculations, while reporting the real-time residual clock difference in microseconds/milliseconds in the peer table.

## [0.6.2] - 2026-10-10

### Fixed
- **Monotonic Clock Alignment**: Replaced system wall-clock timestamps (`SystemTime`) in the clock synchronization engine with monotonic elapsed time (`Instant`), eliminating NTP and timezone skews between macOS and Windows machines.
- **Windows Auto-Play**: Dispatched `TryPlayAsync` following Spotify URI launch commands on Windows.

## [0.6.0] - 2026-10-10

### Added
- **Cross-Platform Controllers**:
  - Linux native MPRIS D-Bus media controller (`zbus`).
  - Windows native GSMTC media controller (`windows` WinRT crate).

## [0.5.0] - 2026-10-10

### Added
- **Background Daemon Mode**: Added `synkro daemon` command to run synchronization as a background service.
- **Local IPC Socket**: Unix domain socket at `~/.synkrophase/synkro.sock` accepting newline-delimited JSON commands.
- **Direct CLI Controls**: Commands like `synkro play`, `synkro pause`, `synkro next`, and `synkro volume` communicate directly with the local daemon.

## [0.4.2] - 2026-10-10

### Added
- **Automatic Track Mirroring**: Followers automatically load the host's active track when the host changes songs in Spotify or Apple Music.
- **Role Hierarchy**: Added permissions for Leader, Moderator, and Listener roles (`/role` and `/transfer`).

## [0.3.4] - 2026-10-09

### Added
- **Drift Management**: Three-zone drift decider (In-Sync `<50ms`, Rate Adjustment `50–200ms`, Micro-seek `>200ms`).
- **TimelineTracer**: Wait until reference deadlines using clock-aligned scheduling.

## [0.3.0] - 2026-10-08

### Added
- **Interactive Terminal UI**: Ratatui dashboard displaying playback progress, member list, clock offset, drift state, and room chat.
- **Track & Volume Controls**: Next/previous track navigation and room volume synchronization.

## [0.2.0] - 2026-10-08

### Added
- **External Media Controller Architecture**: Scrapped the initial in-app audio streaming engine (`rodio`, `cpal`, `tiny_http`) and pivoted to an external control plane synchronizer.
- macOS AppleScript controller bridge for Spotify and Apple Music.
- Intent scheduler with exact value-skip compensation.

## [0.1.0] - 2026-05-07

### Added
- Initial prototype exploring raw LAN audio streaming via internal HTTP server and local audio sink decoding.
- PTP-lite UDP clock synchronization engine.
- mDNS local network room discovery.
