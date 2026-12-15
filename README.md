# emacs-dired-transfer-queue

TeraCopy-style asynchronous, crash-resilient file transfer queue for Emacs Dired (Emacs 29.1+).

![emacs-dired-transfer-queue demo](demo.gif)

## Features

- **Transparent Dired Integration & Staging Cart** — Intercepts standard Dired `C` (copy), `R` (move), `D`/`x` (delete), and Trash Undo (`C-u C-u` bypasses; same-volume `R` stays instant O(1)). Collect files across directories with a multi-directory staging cart.
- **Per-Host & Per-Volume Scheduling** — Parallelizes transfers across distinct targets (`ssh:<host>`, `rclone:<remote>`, `vol:<volume>`, `local`) while serializing jobs targeting the same host or volume.
- **Throughput Optimization & Adaptive Compression** — Disables SSH compression (`-T -x -o Compression=no`), uses `--whole-file` where beneficial, supports multi-threaded `rsync` sharding (`dtq-rsync-parallel-threads`), and adapts compression from host locality, file extensions, EWMA throughput, and LAN detection.
- **Crash-Safe Persistence & Non-Freezing UI** — Atomic `0600` state & Trash undo persistence (`cache/dired-transfer-queue.eld`); interrupted jobs recover as `RESUMABLE`. Live `%`, `Remain`, `Speed`, and `ETA` in `*Dired Transfer Queue*`, mode-line, and throttled echo area, with a sticky top command bar and full Evil (`normal`/`motion`) support.
- **Zero-Reauth Secret Bridge** — `0700` `SSH_ASKPASS` helper for SSH (`gopass` / `auth-source-pass`) and per-invocation `RCLONE_CONFIG_<REMOTE>_*` env projection from `gopass` without writing secrets to `rclone.conf`.

### 3-Tier Transfer Routing

| Tier | Backends | Scope & Behavior |
|------|----------|------------------|
| **Tier 1** | `rsync` / `rsync-remote` / `blitcp` | Local, cross-volume, SSH/SCP/RSYNC/RPC, multi-hop TRAMP (`ssh -J`), and direct/tunneled `hostA -> hostB`. Optional local `blitcp` fast-path (`nil` / `'large` >= 32 MiB / `t`) with automatic `rsync` fallback. |
| **Tier 2** | `rclone` / Containers | Direct `rclone copy/move` for `/rclone:<remote>:/path` and CLI transfers for `docker`, `podman`, `incus`, and `lxd`. |
| **Tier 3** | `tramp-worker` | Async `emacs -Q --batch` fallback preserving TRAMP proxies, `auth-source-pass`, and `tramp-rpc`; automatically promotes back to `rsync`/`rclone` when connectivity recovers. |

## Requirements

- **Required**: Emacs 29.1+, `rsync`
- **Optional**: `rclone`, `blitcp`, `docker`/`podman`/`incus`/`lxd`, `gopass` / `auth-source-pass`, `evil`

## Installation

### Elpaca (`use-package`)

```elisp
(use-package dired-transfer-queue
  :ensure (:host github
           :repo "hwiorn/emacs-dired-transfer-queue"
           :files ("dired-transfer-queue.el"))
  :after dired
  :demand t
  :bind (:map dired-mode-map
              ("C-c q"   . dired-transfer-queue-open)
              ("C-c o"   . dired-transfer-queue-options)
              ("C-c C-a" . dtq-stage-add)
              ("C-c C-d" . dtq-stage-remove)
              ("C-c C-k" . dtq-stage-clear)
              ("C-c C-v" . dtq-stage-dispatch-copy)
              ("C-c C-m" . dtq-stage-dispatch-move))
  :config
  (dired-transfer-queue-mode 1))
```

## Usage

1. **Standard Dired operations**: Mark files and press `C` (copy), `R` (move), or `D`/`x` (delete) as usual — jobs are queued asynchronously. Use `C-u C-u` to bypass the queue.
2. **Multi-directory staging cart**: Press `C-c C-a` in one or more Dired buffers to stage files (`C-c C-d` to remove, `C-c C-k` to clear), then switch to the destination Dired buffer and press `C-c C-v` (copy) or `C-c C-m` (move).
3. **Queue & options**: Open `*Dired Transfer Queue*` with `C-c q`, or open the Transient options menu with `C-c o` (`O` inside the queue buffer).

## Queue Keybindings

Active in `*Dired Transfer Queue*` (both Emacs and Evil `normal`/`motion` states):

| Key | Action |
|-----|--------|
| `p` / `r` / `R` | Pause / Resume / Resume all |
| `x` / `d` / `c` | Cancel / Delete / Clear finished |
| `K` / `J` | Move priority up / down |
| `P` / `V` | Cycle conflict policy / Toggle checksum |
| `t` | Set parallel `rsync` threads |
| `u` / `D` | Undo last Trash / Detach handoff |
| `a` | Re-authenticate |
| `O` | Open Transient options menu (`rsync` / `blitcp` / queue) |
| `RET` / `o` | Open transfer log |
| `g` (`gr` in Evil) | Refresh |
| `q` | Quit window |

## Key Options

| Variable | Default | Purpose |
|----------|---------|---------|
| `dtq-max-concurrent-local` | `4` | Max concurrent local/volume transfers (isolated from remote pool) |
| `dtq-max-concurrent-remote` | `6` | Max concurrent remote transfers (SSH/rclone/TRAMP/etc.) |
| `dtq-machine-concurrency-alist` | `local:1, vol::1, *:2` | Per-machine and per-volume concurrency limits |
| `dtq-rsync-parallel-threads` | `1` | Parallel `rsync` shards for multi-source/directory jobs |
| `dtq-compress-bandwidth-threshold-mbps` | `25.0` | EWMA throughput threshold for adaptive compression |
| `dtq-rsync-checksum-mode` | `'strict` | `'strict` (`-c`) or `'fast` (copy only; move/backup always `-c`) |
| `dtq-prefer-blitcp-local` | `nil` | Local `blitcp` mode: `nil`, `'large` (`>= 32 MiB`), or `t` |
| `dtq-echo-area-progress` | `t` | Throttled non-blocking echo-area progress (`%`, ETA, remaining) |
| `dtq-rclone-pass-prefix` | `"rclone/"` | `gopass` prefix for `rclone` projection (`pass://entry[#field]`) |
| `dtq-rclone-pass-entry-alist` | `nil` | Explicit `(remote . "existing/entry")` mapping without duplicating secrets |
| `dtq-rclone-auth-source-fallback` | `t` | Fall back to `auth-source-pass` via `host`/`user` from `gopass` or `rclone.conf` |

## Development & Testing

```sh
make compile test clean
```

## License

[MIT](LICENSE)
