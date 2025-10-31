use anyhow::{Context, Result};
use argh::FromArgs;
use crossterm::{
    event::{self, Event, KeyCode, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, ListState, Paragraph, Wrap},
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, io, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::AsyncBufReadExt,
    process::Command,
    sync::{RwLock, mpsc},
    task::JoinHandle,
};

// ==================== CLI Args ====================

#[derive(FromArgs)]
/// A lightweight, fast process manager built with ratatui
struct Args {
    /// path to the config file (default: mprocs.yaml)
    #[argh(positional)]
    config: Option<String>,

    /// print version and exit
    #[argh(switch, short = 'v')]
    version: bool,
}

// ==================== Config Structs ====================

#[derive(Debug, Deserialize, Serialize)]
struct Config {
    procs: HashMap<String, ProcConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct ProcConfig {
    cwd: Option<String>,
    shell: String,
}

// ==================== Process Management ====================

#[derive(Debug, Clone, PartialEq)]
enum ProcessStatus {
    Starting,
    Running,
    Failed,
    Stopped,
}

impl ProcessStatus {
    fn to_string(&self) -> &str {
        match self {
            ProcessStatus::Starting => "STARTING",
            ProcessStatus::Running => "UP",
            ProcessStatus::Failed => "FAILED",
            ProcessStatus::Stopped => "DOWN",
        }
    }

    fn color(&self) -> Color {
        match self {
            ProcessStatus::Starting => Color::Yellow,
            ProcessStatus::Running => Color::Green,
            ProcessStatus::Failed => Color::Red,
            ProcessStatus::Stopped => Color::Gray,
        }
    }
}

struct ProcessInfo {
    name: String,
    config: ProcConfig,
    status: ProcessStatus,
    output: Vec<String>,
    handle: Option<JoinHandle<()>>,
    kill_tx: Option<mpsc::Sender<()>>,
    should_auto_restart: bool, // Prevent auto-restart during manual restart
}

impl ProcessInfo {
    fn new(name: String, config: ProcConfig) -> Self {
        Self {
            name,
            config,
            status: ProcessStatus::Stopped,
            output: Vec::new(),
            handle: None,
            kill_tx: None,
            should_auto_restart: true,
        }
    }

    fn add_output(&mut self, line: String) {
        self.output.push(line);
        // Keep only last 10000 lines
        if self.output.len() > 10000 {
            self.output.drain(0..1000);
        }
    }
}

type ProcessMap = Arc<RwLock<HashMap<String, ProcessInfo>>>;

async fn spawn_process(
    name: String,
    config: ProcConfig,
    processes: ProcessMap,
    mut kill_rx: mpsc::Receiver<()>,
) {
    let name_clone = name.clone();
    let processes_clone = processes.clone();

    // Set status to starting
    {
        let mut procs = processes.write().await;
        if let Some(proc) = procs.get_mut(&name) {
            proc.status = ProcessStatus::Starting;
        }
    }

    // Parse shell command
    let shell_parts: Vec<&str> = config.shell.split_whitespace().collect();
    let mut cmd = Command::new(shell_parts[0]);

    if shell_parts.len() > 1 {
        cmd.args(&shell_parts[1..]);
    }

    if let Some(cwd) = &config.cwd {
        cmd.current_dir(cwd);
    }

    cmd.stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .env("FORCE_COLOR", "1")
        .env("CLICOLOR_FORCE", "1");

    match cmd.spawn() {
        Ok(mut child) => {
            // Update status to running
            {
                let mut procs = processes_clone.write().await;
                if let Some(proc) = procs.get_mut(&name_clone) {
                    proc.status = ProcessStatus::Running;
                    proc.add_output(format!("[prox] Started {}", name_clone));
                }
            }

            let stdout = child.stdout.take().unwrap();
            let stderr = child.stderr.take().unwrap();

            let name_clone2 = name_clone.clone();
            let processes_clone2 = processes_clone.clone();

            // Spawn task to read stdout
            let stdout_task = tokio::spawn(async move {
                let reader = tokio::io::BufReader::new(stdout);
                let mut lines = reader.lines();

                while let Ok(Some(line)) = lines.next_line().await {
                    let mut procs = processes_clone2.write().await;
                    if let Some(proc) = procs.get_mut(&name_clone2) {
                        proc.add_output(line);
                    }
                }
            });

            let name_clone3 = name_clone.clone();
            let processes_clone3 = processes_clone.clone();

            // Spawn task to read stderr
            let stderr_task = tokio::spawn(async move {
                let reader = tokio::io::BufReader::new(stderr);
                let mut lines = reader.lines();

                while let Ok(Some(line)) = lines.next_line().await {
                    let mut procs = processes_clone3.write().await;
                    if let Some(proc) = procs.get_mut(&name_clone3) {
                        proc.add_output(format!("[stderr] {}", line));
                    }
                }
            });

            // Wait for process to exit or kill signal
            let status = tokio::select! {
                status = child.wait() => {
                    Some(status)
                }
                _ = kill_rx.recv() => {
                    // Kill signal received - kill and wait for it to actually die
                    let _ = child.kill().await;
                    let _ = child.wait().await;  // Wait for process to fully terminate
                    None
                }
            };

            // Wait for output tasks to complete
            let _ = tokio::join!(stdout_task, stderr_task);

            // Update status based on exit code
            {
                let mut procs = processes_clone.write().await;
                if let Some(proc) = procs.get_mut(&name_clone) {
                    match status {
                        Some(Ok(exit_status)) => {
                            if exit_status.success() {
                                proc.status = ProcessStatus::Stopped;
                                proc.add_output("[prox] Process exited successfully".to_string());
                            } else {
                                proc.status = ProcessStatus::Failed;
                                proc.add_output(format!(
                                    "[prox] Process exited with code: {:?}",
                                    exit_status.code()
                                ));
                            }
                        }
                        Some(Err(e)) => {
                            proc.status = ProcessStatus::Failed;
                            proc.add_output(format!("[prox] Process error: {}", e));
                        }
                        None => {
                            // Killed by user
                            proc.status = ProcessStatus::Stopped;
                            proc.add_output("[prox] Process killed".to_string());
                            return; // Don't auto-restart if killed
                        }
                    }
                }
            }

            // Auto-restart after 2 seconds (if allowed)
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Check if we should auto-restart
            let should_restart = {
                let procs = processes_clone.read().await;
                procs
                    .get(&name_clone)
                    .map(|p| p.should_auto_restart)
                    .unwrap_or(false)
            };

            if should_restart {
                // Create new kill channel for restart
                let (new_kill_tx, new_kill_rx) = mpsc::channel(1);
                {
                    let mut procs = processes_clone.write().await;
                    if let Some(proc) = procs.get_mut(&name_clone) {
                        proc.kill_tx = Some(new_kill_tx);
                    }
                }

                Box::pin(spawn_process(
                    name_clone,
                    config,
                    processes_clone,
                    new_kill_rx,
                ))
                .await;
            }
        }
        Err(e) => {
            let mut procs = processes_clone.write().await;
            if let Some(proc) = procs.get_mut(&name_clone) {
                proc.status = ProcessStatus::Failed;
                proc.add_output(format!("[prox] Failed to start: {}", e));
            }
        }
    }
}

// ==================== UI ====================

#[derive(Clone, Copy)]
enum InputMode {
    Normal,
    Search,
}

struct App {
    processes: ProcessMap,
    process_names: Vec<String>,
    selected_index: usize,
    list_state: ListState,
    should_quit: bool,
    scroll_offset: usize,
    tail_mode: bool, // true = auto-scroll to bottom
    search_term: String,
    input_mode: InputMode,
    fullscreen: bool,
}

impl App {
    fn new(processes: ProcessMap, process_names: Vec<String>) -> Self {
        let mut list_state = ListState::default();
        if !process_names.is_empty() {
            list_state.select(Some(0));
        }

        Self {
            processes,
            process_names,
            selected_index: 0,
            list_state,
            should_quit: false,
            scroll_offset: 0,
            tail_mode: true,
            search_term: String::new(),
            input_mode: InputMode::Normal,
            fullscreen: false,
        }
    }

    async fn handle_key(&mut self, key: KeyCode, modifiers: KeyModifiers) {
        match self.input_mode {
            InputMode::Search => match key {
                KeyCode::Esc => {
                    self.input_mode = InputMode::Normal;
                }
                KeyCode::Enter => {
                    self.input_mode = InputMode::Normal;
                }
                KeyCode::Backspace => {
                    self.search_term.pop();
                    self.tail_mode = true;
                    self.scroll_offset = 0;
                }
                KeyCode::Char(c) => {
                    self.search_term.push(c);
                    self.tail_mode = true;
                    self.scroll_offset = 0;
                }
                _ => {}
            },
            InputMode::Normal => {
                match (key, modifiers) {
                    (KeyCode::Char('q'), _) => self.should_quit = true,
                    (KeyCode::Char('/'), _) => {
                        self.input_mode = InputMode::Search;
                        self.search_term.clear();
                    }
                    (KeyCode::Char('c'), KeyModifiers::CONTROL) => {
                        // Kill selected process
                        if let Some(name) = self.process_names.get(self.selected_index) {
                            let handle_to_wait = {
                                let mut procs = self.processes.write().await;
                                if let Some(proc) = procs.get_mut(name) {
                                    // Disable auto-restart when manually killed
                                    proc.should_auto_restart = false;
                                    // Send kill signal to the process
                                    if let Some(kill_tx) = proc.kill_tx.take() {
                                        let _ = kill_tx.send(()).await;
                                    }
                                    proc.status = ProcessStatus::Stopped;
                                    proc.add_output("[prox] Killed by user".to_string());
                                    // Take the handle so we can wait for it
                                    proc.handle.take()
                                } else {
                                    None
                                }
                            };

                            // Wait for the process task to complete (with timeout)
                            if let Some(handle) = handle_to_wait {
                                let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
                            }
                        }
                    }
                    (KeyCode::Char('c'), _) => {
                        // Clear output
                        if let Some(name) = self.process_names.get(self.selected_index) {
                            let mut procs = self.processes.write().await;
                            if let Some(proc) = procs.get_mut(name) {
                                proc.output.clear();
                                proc.add_output("[prox] Output cleared".to_string());
                            }
                        }
                        self.tail_mode = true;
                        self.scroll_offset = 0;
                    }
                    (KeyCode::Char('r'), _) => {
                        // Restart selected process
                        if let Some(name) = self.process_names.get(self.selected_index) {
                            let (name_clone, config) = {
                                let procs = self.processes.read().await;
                                if let Some(proc) = procs.get(name) {
                                    (name.clone(), proc.config.clone())
                                } else {
                                    return;
                                }
                            };

                            // Disable auto-restart and kill existing process
                            let handle_to_wait = {
                                let mut procs = self.processes.write().await;
                                if let Some(proc) = procs.get_mut(&name_clone) {
                                    // Disable auto-restart to prevent race condition
                                    proc.should_auto_restart = false;
                                    // Send kill signal
                                    if let Some(kill_tx) = proc.kill_tx.take() {
                                        let _ = kill_tx.send(()).await;
                                    }
                                    // Take the handle so we can wait for it
                                    proc.handle.take()
                                } else {
                                    None
                                }
                            };

                            // Wait for the old process task to complete (with timeout)
                            if let Some(handle) = handle_to_wait {
                                let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
                            }

                            // Additional delay to ensure process is fully dead
                            tokio::time::sleep(Duration::from_millis(500)).await;

                            // Create new kill channel and spawn new process
                            let (kill_tx, kill_rx) = mpsc::channel(1);
                            let processes_clone = self.processes.clone();
                            let name_for_spawn = name_clone.clone();
                            let handle = tokio::spawn(async move {
                                spawn_process(name_for_spawn, config, processes_clone, kill_rx)
                                    .await;
                            });

                            {
                                let mut procs = self.processes.write().await;
                                if let Some(proc) = procs.get_mut(&name_clone) {
                                    proc.handle = Some(handle);
                                    proc.kill_tx = Some(kill_tx);
                                    proc.should_auto_restart = true; // Re-enable auto-restart
                                    proc.add_output("[prox] Restarting process".to_string());
                                }
                            }
                        }
                        self.tail_mode = true;
                        self.scroll_offset = 0;
                    }
                    (KeyCode::Up | KeyCode::Char('k'), _) => {
                        if self.selected_index > 0 {
                            self.selected_index -= 1;
                            self.list_state.select(Some(self.selected_index));
                            self.tail_mode = true;
                            self.scroll_offset = 0;
                        }
                    }
                    (KeyCode::Down | KeyCode::Char('j'), _) => {
                        if self.selected_index < self.process_names.len() - 1 {
                            self.selected_index += 1;
                            self.list_state.select(Some(self.selected_index));
                            self.tail_mode = true;
                            self.scroll_offset = 0;
                        }
                    }
                    (KeyCode::Char('u'), KeyModifiers::CONTROL) | (KeyCode::PageUp, _) => {
                        // Scroll up (increase distance from bottom)
                        self.tail_mode = false;
                        self.scroll_offset = self.scroll_offset.saturating_add(10);
                    }
                    (KeyCode::Char('d'), KeyModifiers::CONTROL) | (KeyCode::PageDown, _) => {
                        // Scroll down (decrease distance from bottom)
                        self.tail_mode = false;
                        self.scroll_offset = self.scroll_offset.saturating_sub(10);
                        if self.scroll_offset == 0 {
                            self.tail_mode = true; // Back to tail mode at bottom
                        }
                    }
                    (KeyCode::Char('g'), _) => {
                        // Go to top
                        self.tail_mode = false;
                        self.scroll_offset = usize::MAX; // Very far from bottom = top
                    }
                    (KeyCode::Char('G'), KeyModifiers::SHIFT) => {
                        // Go to bottom (tail mode)
                        self.tail_mode = true;
                        self.scroll_offset = 0;
                    }
                    (KeyCode::Char('f'), _) | (KeyCode::Tab, _) => {
                        // Toggle fullscreen
                        self.fullscreen = !self.fullscreen;
                    }
                    _ => {}
                }
            }
        }
    }

    async fn draw(&mut self, f: &mut Frame<'_>) {
        let procs = self.processes.read().await;

        if self.fullscreen {
            // Fullscreen mode - show only output
            if let Some(selected_name) = self.process_names.get(self.selected_index)
                && let Some(proc) = procs.get(selected_name) {
                    // Reserve 1 line for help at bottom
                    let output_area = ratatui::layout::Rect {
                        x: f.area().x,
                        y: f.area().y,
                        width: f.area().width,
                        height: f.area().height.saturating_sub(1),
                    };
                    let height = output_area.height as usize;

                    self.render_output(f, proc, selected_name, output_area, height);
                }
        } else {
            // Normal mode - split pane
            let chunks = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(20), Constraint::Percentage(80)])
                .split(f.area());

            // Left panel - process list
            let items: Vec<ListItem> = self
                .process_names
                .iter()
                .map(|name| {
                    let proc = procs.get(name).unwrap();
                    let status_color = proc.status.color();
                    let status_text = proc.status.to_string();

                    let line = Line::from(vec![
                        Span::styled(format!("{:12}", name), Style::default().fg(Color::White)),
                        Span::styled(
                            status_text,
                            Style::default()
                                .fg(status_color)
                                .add_modifier(Modifier::BOLD),
                        ),
                    ]);

                    ListItem::new(line)
                })
                .collect();

            let list = List::new(items)
                .block(Block::default().borders(Borders::ALL).title("Processes"))
                .highlight_style(
                    Style::default()
                        .bg(Color::DarkGray)
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("> ");

            f.render_stateful_widget(list, chunks[0], &mut self.list_state);

            // Right panel - output
            if let Some(selected_name) = self.process_names.get(self.selected_index)
                && let Some(proc) = procs.get(selected_name) {
                    let height = chunks[1].height.saturating_sub(2) as usize; // Account for borders
                    self.render_output(f, proc, selected_name, chunks[1], height);
                }
        }

        // Help text at bottom
        let help_text = if self.fullscreen {
            match self.input_mode {
                InputMode::Normal => {
                    "  [FULLSCREEN] q: Quit  f/Tab: Exit fullscreen  j/k: Navigate  /: Search  Press 'f' or Tab to exit fullscreen".to_string()
                }
                InputMode::Search => {
                    format!(
                        "  [FULLSCREEN] Search: {}█  (ESC to cancel, Enter to confirm)",
                        self.search_term
                    )
                }
            }
        } else {
            match self.input_mode {
                InputMode::Normal => {
                    "  q: Quit  j/k: Navigate  r: Restart  c: Clear  C-c: Kill  /: Search  f/Tab: Fullscreen  C-u/C-d: Scroll  g/G: Top/Bottom".to_string()
                }
                InputMode::Search => {
                    format!("  Search: {}█  (ESC to cancel, Enter to confirm)", self.search_term)
                }
            }
        };
        let help = Paragraph::new(help_text).style(Style::default().fg(Color::DarkGray));
        let help_area = ratatui::layout::Rect {
            x: 0,
            y: f.area().height.saturating_sub(1),
            width: f.area().width,
            height: 1,
        };
        f.render_widget(help, help_area);
    }

    fn render_output(
        &self,
        f: &mut Frame<'_>,
        proc: &ProcessInfo,
        selected_name: &str,
        area: ratatui::layout::Rect,
        height: usize,
    ) {
        // Filter output based on search term
        let filtered_output: Vec<&String> = if self.search_term.is_empty() {
            proc.output.iter().collect()
        } else {
            proc.output
                .iter()
                .filter(|line| {
                    line.to_lowercase()
                        .contains(&self.search_term.to_lowercase())
                })
                .collect()
        };

        // Calculate scroll bounds
        let total_lines = filtered_output.len();

        // Calculate start position based on mode
        // scroll_offset now represents "lines from bottom" when not in tail mode
        let start = if self.tail_mode {
            // Tail mode: show bottom
            total_lines.saturating_sub(height)
        } else {
            // Scroll mode: scroll_offset is distance from bottom
            // start = (total - height) - offset, but clamped to [0, total-height]
            let bottom_start = total_lines.saturating_sub(height);
            bottom_start.saturating_sub(self.scroll_offset)
        };
        let end = (start + height).min(total_lines);

        let visible_lines = if total_lines > 0 {
            &filtered_output[start..end]
        } else {
            &[]
        };

        // Create lines with highlighting and ANSI color support
        let lines: Vec<Line> = visible_lines
            .iter()
            .map(|s| {
                if self.search_term.is_empty() {
                    // Parse ANSI codes and convert to Line
                    match ansi_to_tui::IntoText::into_text(s) {
                        Ok(text) => text
                            .lines
                            .into_iter()
                            .next()
                            .unwrap_or_else(|| Line::from("")),
                        Err(_) => Line::from(s.as_str()),
                    }
                } else {
                    // Highlight search term
                    let lower_line = s.to_lowercase();
                    let lower_search = self.search_term.to_lowercase();
                    let mut spans = Vec::new();
                    let mut last_end = 0;

                    for (idx, _) in lower_line.match_indices(&lower_search) {
                        if idx > last_end {
                            spans.push(Span::raw(&s[last_end..idx]));
                        }
                        spans.push(Span::styled(
                            &s[idx..idx + self.search_term.len()],
                            Style::default()
                                .bg(Color::Yellow)
                                .fg(Color::Black)
                                .add_modifier(Modifier::BOLD),
                        ));
                        last_end = idx + self.search_term.len();
                    }
                    if last_end < s.len() {
                        spans.push(Span::raw(&s[last_end..]));
                    }
                    Line::from(spans)
                }
            })
            .collect();

        let title = if self.search_term.is_empty() {
            if self.tail_mode {
                format!(
                    "Terminal - {} [{} lines] [LIVE]",
                    selected_name, total_lines
                )
            } else {
                format!(
                    "Terminal - {} [{}-{}/{}] [SCROLL MODE - Press 'G' for live]",
                    selected_name,
                    start + 1,
                    end,
                    total_lines
                )
            }
        } else {
            format!(
                "Terminal - {} [Search: '{}'] [{} matches]{}",
                selected_name,
                self.search_term,
                total_lines,
                if self.tail_mode { "" } else { " [SCROLL MODE]" }
            )
        };

        let paragraph = if self.fullscreen {
            // In fullscreen mode, no borders
            Paragraph::new(lines).wrap(Wrap { trim: false })
        } else {
            // Normal mode, with borders and title
            Paragraph::new(lines)
                .block(Block::default().borders(Borders::ALL).title(title))
                .wrap(Wrap { trim: false })
        };

        f.render_widget(paragraph, area);
    }
}

// ==================== Main ====================

#[tokio::main]
async fn main() -> Result<()> {
    let args: Args = argh::from_env();

    // Handle version flag
    if args.version {
        println!("prox {}", env!("PROX_VERSION"));
        return Ok(());
    }

    // Load config
    let config_path = args.config.unwrap_or_else(|| "mprocs.yaml".to_string());

    let config_content =
        std::fs::read_to_string(&config_path).context("Failed to read config file")?;

    let config: Config = serde_yaml::from_str(&config_content).context("Failed to parse config")?;

    // Initialize processes
    let processes: ProcessMap = Arc::new(RwLock::new(HashMap::new()));
    let mut process_names: Vec<String> = config.procs.keys().cloned().collect();
    process_names.sort();

    // Create process info structures
    {
        let mut procs = processes.write().await;
        for (name, proc_config) in config.procs {
            procs.insert(name.clone(), ProcessInfo::new(name, proc_config));
        }
    }

    // Spawn all processes
    for name in &process_names {
        let procs = processes.read().await;
        let config = procs.get(name).unwrap().config.clone();
        drop(procs);

        // Create kill channel
        let (kill_tx, kill_rx) = mpsc::channel(1);

        let processes_clone = processes.clone();
        let name_clone = name.clone();

        let handle = tokio::spawn(async move {
            spawn_process(name_clone.clone(), config, processes_clone, kill_rx).await;
        });

        let mut procs = processes.write().await;
        if let Some(proc) = procs.get_mut(name) {
            proc.handle = Some(handle);
            proc.kill_tx = Some(kill_tx);
        }
    }

    // Setup terminal
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    // Create app
    let mut app = App::new(processes.clone(), process_names);

    // Main loop
    loop {
        terminal.draw(|f| {
            let app_clone = app.processes.clone();
            let mut app_mut = App {
                processes: app_clone,
                process_names: app.process_names.clone(),
                selected_index: app.selected_index,
                list_state: app.list_state.clone(),
                should_quit: app.should_quit,
                scroll_offset: app.scroll_offset,
                tail_mode: app.tail_mode,
                search_term: app.search_term.clone(),
                input_mode: app.input_mode,
                fullscreen: app.fullscreen,
            };

            // We need to block on the async draw
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    app_mut.draw(f).await;
                })
            });
        })?;

        if app.should_quit {
            break;
        }

        // Handle events with timeout
        if event::poll(Duration::from_millis(100))?
            && let Event::Key(key) = event::read()? {
                app.handle_key(key.code, key.modifiers).await;
            }
    }

    // Cleanup
    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    // Kill all processes
    {
        let mut procs = processes.write().await;
        for (_, proc) in procs.iter_mut() {
            // Send kill signal to each process
            if let Some(kill_tx) = proc.kill_tx.take() {
                let _ = kill_tx.send(()).await;
            }
            if let Some(handle) = proc.handle.take() {
                handle.abort();
            }
        }
    }

    Ok(())
}
