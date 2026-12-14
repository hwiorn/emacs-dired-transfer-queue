# emacs-dired-transfer-queue

TeraCopy-style asynchronous, crash-resilient file transfer queue for Emacs Dired with per-machine concurrency scheduling, 3-tier TRAMP/rsync/rclone/container routing, `gopass`/`auth-source-pass` secret projection, and queued Trash/Delete/Undo support.

## Features

- **Per-Machine & Per-Volume Concurrency Scheduler**: Runs transfers to different hosts or mounted volumes (`ssh:<host>`, `rclone:<remote>`, `vol:<volume>`, `local`) in parallel while serializing jobs targeting the same host or disk.
- **3-Tier TRAMP Router + Fast-Path Promotion**:
  - **Tier 1 (`rsync`)**: Local, cross-volume, SSH/SCP/RSYNC/RPC, and multi-hop TRAMP paths (`tramp-compute-multi-hops` -> `ssh -J`). Auto-disables compression on same-machine transfers and enables `-z --skip-compress=...` on remote/multi-hop transfers. Auto-detects GNU rsync 3.1+ vs macOS `openrsync`.
  - **Tier 2 (`rclone` & Containers)**: Direct `rclone copy/move` for `/rclone:<remote>:/path` and container CLIs for `docker`/`podman`/`incus`/`lxd`.
  - **Tier 3 (`tramp-worker`)**: Async `emacs -Q --batch` fallback with serialized `tramp-default-proxies-alist`, `tramp-connection-properties`, `auth-source-pass`, and `tramp-rpc` load-path. Automatically probes and promotes back to `rsync`/`rclone` when connectivity recovers.
- **Zero-Reauth Secret Bridge (`auth-source-pass` + `gopass`)**:
  - SSH subprocesses use a `0700` `SSH_ASKPASS` helper (`gopass` -> `pass` fallback).
  - `rclone` remotes project `gopass` entries (`rclone/<remote>`) directly into `RCLONE_CONFIG_<REMOTE>_*` env vars (obscuring `pass` via stdin) and `RCLONE_CONFIG_PASS` on each invocation so secret rotations take effect immediately without storing secrets in `rclone.conf`.
- **Crash-Safe Atomic Persistence**: Persists queue state and Trash undo stack atomically (`0600`) to `cache/dired-transfer-queue.eld`. Interrupted `RUNNING` jobs recover cleanly as `RESUMABLE` on Emacs restart.
- **Dired `C`/`R`/`D`/`x`/Undo Integration & Staging Cart**:
  - Same-machine/same-volume `R` stays instant O(1) rename; cross-volume `R`, all `C`, `D`/`x` (Trash or permanent Delete), and Trash Undo route through the queue (`C-u C-u` bypasses).
  - Multi-directory staging cart (`dtq-stage-add` / `dtq-stage-dispatch-copy` / `dtq-stage-dispatch-move`).
- **Dedicated `*Dired Transfer Queue*` UI**: Sticky top command bar (`header-line-format`) + full Evil (`normal`/`motion`) keybindings.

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
              ("C-c C-a" . dtq-stage-add)
              ("C-c C-d" . dtq-stage-remove)
              ("C-c C-k" . dtq-stage-clear)
              ("C-c C-v" . dtq-stage-dispatch-copy)
              ("C-c C-m" . dtq-stage-dispatch-move))
  :config
  (dired-transfer-queue-mode 1))
```

## Testing

```sh
make compile test clean
```
