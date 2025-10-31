# prox

A lightweight, fast process manager built with [ratatui](https://github.com/ratatui/ratatui) - an experimental spike inspired by [mprocs](https://github.com/pvolok/mprocs).

## Features

- **Split-pane UI**: Process list on the left, terminal output on the right
- **Real-time output**: Captures stdout/stderr from all processes
- **Auto-restart**: Processes automatically restart after crashes
- **Keyboard controls**: Vim-style navigation (j/k or arrow keys)
- **Process management**: Kill, restart, and monitor processes
- **Output scrolling**: PageUp/PageDown or Ctrl-u/Ctrl-d to scroll through output
- **Search & filter**: Live search with highlighting (press `/` to search)
- **Clear output**: Clear terminal output for any process (press `c`)
- **Fast & responsive**: Built with async Rust and optimized for performance

## Building

```bash
cargo build --release
```

The binary will be available at `target/release/prox`.

## Usage

Create a config file (YAML format):

```yaml
procs:
  timer:
    shell: bash -c "while true; do date; sleep 1; done"
  counter:
    shell: bash -c "for i in {1..100}; do echo Count $i; sleep 0.5; done"
  ls:
    cwd: /tmp
    shell: ls -la
```

Then run:

```bash
./target/release/prox path/to/config.yaml
# or just use default mprocs.yaml
./target/release/prox
```

## Keyboard Controls

### Navigation

- `j` / `↓` - Select next process
- `k` / `↑` - Select previous process

### Process Management

- `r` - Restart selected process
- `Ctrl-C` - Kill selected process
- `c` - Clear output for selected process

### Output Viewing

- `Ctrl-u` / `PageUp` - Scroll up (10 lines)
- `Ctrl-d` / `PageDown` - Scroll down (10 lines)
- `g` - Jump to top of output
- `G` - Jump to bottom of output

### Search

- `/` - Enter search mode
- Type to search (case-insensitive, with highlighting)
- `Enter` / `Esc` - Exit search mode
- `Backspace` - Delete search character

### General

- `q` - Quit application

## Architecture

- **Process Management**: Tokio async tasks for each process
- **Output Buffering**: Ring buffer (10,000 lines max per process)
- **UI Rendering**: Ratatui with crossterm backend
- **Auto-restart**: 2-second delay after process exit

## Differences from mprocs

- **Simpler codebase**: ~600 lines of Rust vs mprocs' larger codebase
- **Faster rendering**: Direct async integration with ratatui
- **Better scrolling**: Smooth output scrolling with Vim-style keybindings
- **Live search**: Real-time search with highlighted matches
- **Clear output**: Easily clear terminal output without restarting
- **Minimal dependencies**: Only essential crates

## Example Config

An example config is included at `example.yaml`:

```bash
./target/release/prox example.yaml
```

This runs a few simple demo processes (timer, counter, ls).
