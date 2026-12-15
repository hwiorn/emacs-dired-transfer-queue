# emacs-dired-transfer-queue

TeraCopy-style asynchronous, crash-resilient file transfer queue for Emacs Dired (Emacs 29.1+).

## Features

- **3-Tier Routing + Remote-to-Remote & Auto-Promotion**
  - **Tier 1 (`rsync` / `rsync-remote` / `blitcp`)**: Local, cross-volume, SSH/SCP/RSYNC/RPC, multi-hop TRAMP (`ssh -J`), and direct/tunneled `hostA -> hostB` transfers. Optional local `blitcp` fast-path (`nil` / `'large` >= 32 MiB / `t`) with automatic `rsync` fallback.
  - **Tier 2 (`rclone` / Containers)**: Direct `rclone copy/move` for `/rclone:<remote>:/path` and CLI transfers for `docker`/`podman`/`incus`/`lxd`.
  - **Tier 3 (`tramp-worker`)**: Async `emacs -Q --batch` fallback preserving TRAMP proxies, `auth-source-pass`, and `tramp-rpc`, automatically promoting back to `rsync`/`rclone` when connectivity recovers.
- **Speed & Adaptive Compression**: Disables SSH compression (`-T -x -o Compression=no`), uses `--whole-file` where beneficial, supports multi-threaded `rsync` sharding (`dtq-rsync-parallel-threads`), and decides compression adaptively from host locality, file extensions, EWMA throughput, and LAN detection.
- **Per-Machine & Per-Volume Scheduling**: Parallelizes transfers across distinct hosts/volumes (`ssh:<host>`, `rclone:<remote>`, `vol:<volume>`, `local`) while serializing jobs on the same target.
- **Zero-Reauth Secret Bridge (`gopass` / `auth-source-pass`)**: `0700` `SSH_ASKPASS` helper for SSH; per-invocation `RCLONE_CONFIG_<REMOTE>_*` env projection from `gopass` (`rclone/<remote>`) without writing secrets to `rclone.conf`.
- **Crash-Safe Persistence & Non-Freezing Progress**: Atomic `0600` state & Trash undo persistence (`cache/dired-transfer-queue.eld`); interrupted jobs resume as `RESUMABLE`. Live `%`, `Remain`, `Speed`, and `ETA` in `*Dired Transfer Queue*`, mode-line, and throttled echo-area.
- **Dired Integration, Staging Cart & Evil UI**: Transparently queues Dired `C`/`R`/`D`/`x` and Trash Undo (`C-u C-u` bypasses; same-volume `R` stays instant O(1)), multi-directory staging cart, sticky top command bar, and full Evil (`normal`/`motion`) bindings.

## Installation (Elpaca)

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

## Queue Keybindings (`*Dired Transfer Queue*`, Emacs & Evil)

| Key | Action | Key | Action |
|-----|--------|-----|--------|
| `p` / `r` / `R` | Pause / Resume / Resume all | `P` / `V` | Cycle conflict policy / Toggle checksum |
| `x` / `d` / `c` | Cancel / Delete / Clear finished | `t` | Set parallel `rsync` threads |
| `K` / `J` | Move priority up / down | `u` / `D` | Undo last Trash / Detach handoff |
| `a` | Re-authenticate | `O` | Transient options menu (`rsync`/`blitcp`/queue) |
| `g` (`gr` Evil) | Refresh | `RET` / `o` | Open transfer log |
| `q` | Quit window | | |

## Key Options

| Variable | Default | Purpose |
|----------|---------|---------|
| `dtq-max-concurrent-local` | `4` | Local/volume pool max concurrent transfers (isolated from remote) |
| `dtq-max-concurrent-remote` | `6` | Remote pool max concurrent transfers (SSH/rclone/TRAMP/etc.) |
| `dtq-machine-concurrency-alist` | `local:1, vol::1, *:2` | Per-machine/volume concurrency limits |
| `dtq-rsync-parallel-threads` | `1` | Parallel `rsync` shards for multi-source/dir jobs |
| `dtq-compress-bandwidth-threshold-mbps` | `25.0` | EWMA throughput threshold for adaptive compression |
| `dtq-rsync-checksum-mode` | `'strict` | `'strict` (`-c`) or `'fast` (copy only; move/backup always `-c`) |
| `dtq-prefer-blitcp-local` | `nil` | Local `blitcp` mode: `nil`, `'large` (`>= 32 MiB`), or `t` |
| `dtq-echo-area-progress` | `t` | Throttled non-blocking echo-area progress (`%`, ETA, remaining) |
| `dtq-rclone-pass-prefix` | `"rclone/"` | `gopass` prefix for `rclone` projection (supports `pass://entry[#field]`) |
| `dtq-rclone-pass-entry-alist` | `nil` | Explicit `(remote . "existing/entry")` mapping without duplicating secrets |
| `dtq-rclone-auth-source-fallback` | `t` | Fall back to `auth-source-pass` via `host`/`user` from `gopass` or `rclone.conf` |

## Development & Testing

```sh
make compile test clean
```
