;;; dired-transfer-queue.el --- TeraCopy-style async Dired transfer queue -*- lexical-binding: t; -*-

;; Author: hwiorn
;; Version: 0.1.0
;; Package-Requires: ((emacs "29.1"))
;; Keywords: files, dired, tramp, tools
;; URL: https://github.com/hwiorn/emacs-dired-transfer-queue

;;; Commentary:
;; Standalone, crash-resilient asynchronous file transfer queue for Dired.
;;
;; Features:
;; - Per-machine (per-host/endpoint) concurrency scheduling: different hosts
;;   run in parallel while jobs targeting the same machine/disk serialize.
;; - 3-tier TRAMP-aware backend router:
;;   1) rsync (local, cross-volume, SSH/SCP/RSYNC/RPC, multi-hop via
;;      `tramp-compute-multi-hops` -> `ssh -J`) with `--partial`,
;;      `--partial-dir=.rsync-partial`, `--append-verify`, and automatic
;;      compression (off on same-machine, on with `--skip-compress` on
;;      remote/multi-hop).
;;   2) rclone (`/rclone:remote:/path`) and container CLIs (`docker`, `podman`,
;;      `incus`, `lxd`).
;;   3) Generic async TRAMP worker (`emacs -Q --batch`) with serialized
;;      `tramp-default-proxies-alist`, `tramp-connection-properties`, and
;;      `auth-source-pass` settings, plus automatic fast-path promotion back
;;      to rsync/rclone when connectivity recovers.
;; - Auth bridge: Emacs-side TRAMP/worker uses `auth-source-pass`; external
;;   subprocesses use a 0700 `SSH_ASKPASS` helper querying `gopass` first
;;   with `pass` fallback.
;; - Crash-safe atomic persistence (`cache/dired-transfer-queue.eld`): stale
;;   RUNNING jobs from crashed Emacs sessions recover cleanly as RESUMABLE.
;; - Intercepts Dired `C` (copy) and cross-volume/remote `R` (move) while
;;   keeping same-machine/same-volume `R` instant, plus a multi-directory
;;   staging cart.
;; - Dedicated `*Dired Transfer Queue*` buffer with sticky top command bar
;;   (`header-line-format`) and full Evil normal/motion support.

;;; Code:

(require 'cl-lib)
(require 'subr-x)
(require 'dired)
(require 'dired-aux)
(require 'tramp)
(require 'tabulated-list)
(require 'transient)

(declare-function evil-set-initial-state "evil-core" (mode state))
(declare-function evil-define-key* "evil-core" (state keymap key def &rest bindings))
(declare-function evil-normalize-keymaps "evil-core" (&optional package))
(declare-function dired-async-mode "dired-async" (&optional arg))
(declare-function vtermrs-detached-shell-command "vtermrs-detached" (command &optional suppress-output))

;;; Customization

(defgroup dired-transfer-queue nil
  "TeraCopy-style asynchronous file transfer queue for Dired."
  :group 'dired
  :prefix "dtq-")

(defcustom dtq-state-file
  (expand-file-name "cache/dired-transfer-queue.eld" user-emacs-directory)
  "Path to the crash-safe atomic queue state file."
  :type 'file
  :group 'dired-transfer-queue)

(defcustom dtq-max-concurrent-local 4
  "Maximum concurrent transfer jobs in the local/volume pool.
Kept separate from `dtq-max-concurrent-remote' so long remote transfers
never starve local copies, moves, or Trash operations."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-max-concurrent-remote 6
  "Maximum concurrent transfer jobs in the remote pool (SSH/rclone/TRAMP/etc.)."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-max-concurrent-global nil
  "Optional hard ceiling on total concurrent jobs across local and remote pools.
When nil (default), concurrency is bounded independently by
`dtq-max-concurrent-local' and `dtq-max-concurrent-remote'."
  :type '(choice (const :tag "Auto (separate local/remote pools)" nil)
                 (integer :tag "Hard global cap"))
  :group 'dired-transfer-queue)

(defcustom dtq-machine-concurrency-alist
  '(("local" . 1)
    ("vol:" . 1)
    ("*" . 2))
  "Per-machine concurrency limits.
Keys may be an exact machine key (e.g. \"local\", \"ssh:nas\", \"vol:AFP_NAS\"),
a prefix/hostname substring (e.g. \"vol:\", \"nas\"), or \"*\" as default."
  :type '(alist :key-type string :value-type integer)
  :group 'dired-transfer-queue)

(defcustom dtq-rclone-config-pass-entry nil
  "Optional `gopass'/`pass' entry name providing `RCLONE_CONFIG_PASS'.
When nil, auto-checks \"rclone/config\" in the password store if present."
  :type '(choice (const :tag "Auto-detect rclone/config" nil)
                 (string :tag "Pass/gopass entry name"))
  :group 'dired-transfer-queue)

(defcustom dtq-rclone-pass-prefix "rclone/"
  "Prefix in `gopass'/`pass' for per-remote rclone secret entries."
  :type 'string
  :group 'dired-transfer-queue)

(defcustom dtq-rclone-pass-entry-alist nil
  "Explicit mapping from rclone remote names to existing `gopass'/`pass' entries.
Each element is (REMOTE . SPEC), where SPEC is either:
- a string entry path (e.g. \"infra/nas\"): projects `key: value' lines and,
  when the first line is a bare password without a `pass:' key, projects it as
  `PASS' (auto-obscured); or
- a plist `(:entry ENTRY [:key RCLONE-KEY] [:field PASS-FIELD])' projecting
  a single secret (default `:key' \"pass\", default `:field' first line)."
  :type '(alist :key-type string :value-type sexp)
  :group 'dired-transfer-queue)

(defcustom dtq-rclone-auth-source-fallback t
  "When non-nil, fall back to `auth-source-search' for rclone remote passwords.
Uses `host' and `user' from the projected `gopass' entry first (no `rclone.conf'
needed), falling back to `[remote]' in `rclone.conf' only if not in `gopass'."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-use-append-verify nil
  "When non-nil, pass `--append-verify' on GNU rsync 3.1+.
Ignored for moves and backups.  Disabled by default so overwrite
safely replaces modified files."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-rclone-env-cache-ttl 300
  "TTL in seconds for caching projected rclone env vars in TRAMP hot paths."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-log-max-bytes 524288
  "Maximum byte size retained per job log buffer (default 512 KiB)."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-default-conflict-policy 'overwrite
  "Default conflict resolution policy for queued transfers."
  :type '(choice (const :tag "Overwrite destination" overwrite)
                 (const :tag "Update newer only (-u)" update)
                 (const :tag "Skip existing (--ignore-existing)" skip)
                 (const :tag "Backup/rename existing (-b)" backup))
  :group 'dired-transfer-queue)

(defcustom dtq-default-max-retries 3
  "Default number of automatic retries on transient network errors."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-retry-base-delay 5
  "Base delay in seconds for exponential retry backoff."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-no-compress-hosts nil
  "List of hostnames or machine keys for which rsync compression is disabled."
  :type '(repeat string)
  :group 'dired-transfer-queue)

(defcustom dtq-skip-compress-extensions
  "7z/avi/bz2/deb/flac/gif/gz/heic/iso/jpeg/jpg/lz4/mkv/mov/mp3/mp4/ogg/png/rar/rpm/tbz/tgz/webm/webp/xz/zip/zst"
  "Slash-separated extensions passed to rsync `--skip-compress='."
  :type 'string
  :group 'dired-transfer-queue)

(defcustom dtq-highly-compressible-extensions
  '("txt" "log" "csv" "tsv" "json" "jsonl" "ndjson" "xml" "yaml" "yml"
    "sql" "org" "md" "html" "css" "js" "ts" "el" "py" "rb" "c" "h" "cpp"
    "rs" "go" "java" "tex" "svg" "tar" "bmp" "wav" "pcap" "vcf" "fastq")
  "File extensions with high compression ratio eligible for auto compression."
  :type '(repeat string)
  :group 'dired-transfer-queue)

(defcustom dtq-compress-bandwidth-threshold-mbps 25.0
  "Observed endpoint throughput (MB/s) below which auto compression engages.
Above this threshold (default 25 MB/s, ~200 Mbps), wire transfer is faster
than compression CPU overhead."
  :type 'number
  :group 'dired-transfer-queue)

(defcustom dtq-compress-unknown-wan nil
  "When non-nil, enable auto compression on unmeasured non-LAN mixed payloads.
Defaults to nil so compression only engages on measured slow links or
highly compressible payloads."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-whole-file 'auto
  "Controls `--whole-file' (`-W') to skip rsync delta rolling-checksum CPU cost.
`auto' enables `-W' on local transfers and fast/LAN links when not resuming."
  :type '(choice (const :tag "Auto (local & fast/LAN)" auto)
                 (const :tag "Always" t)
                 (const :tag "Never" nil))
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-checksum-mode 'strict
  "Controls whether default overwrite/move transfers pass `-c' (checksum).
`strict' preserves equal-size/equal-mtime replacement guarantees.
`fast' uses standard rsync mtime+size checks unless `verify-checksum' is set."
  :type '(choice (const :tag "Strict (verify equal size+mtime)" strict)
                 (const :tag "Fast (mtime+size, skip -c pre-read)" fast))
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-inplace nil
  "When non-nil, pass `--inplace' instead of `--partial-dir' for large files.
Ignored when `backup' policy or `--append-verify' is active."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-compress-choice nil
  "Optional compression algorithm passed to GNU rsync 3.2.3+ when `-z' is active.
Defaults to nil so rsync negotiates compression with the remote host natively.
Set to `zstd' or `lz4' only when both local and remote rsync support it."
  :type '(choice (const :tag "Rsync native negotiation (default)" nil)
                 (const :tag "Auto-detect local (zstd > lz4)" auto)
                 (const :tag "zstd" zstd)
                 (const :tag "lz4" lz4)
                 (const :tag "zlib (default -z)" zlib))
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-extra-args nil
  "Optional extra CLI flags appended to local/single-remote rsync invocations."
  :type '(repeat string)
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-parallel-threads 1
  "Number of parallel rsync worker shards for multi-item directory copies.
Set above 1 (e.g. 4) to shard multi-source rsync/rsync-remote copies across
concurrent workers for higher throughput."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-echo-area-progress t
  "When non-nil, display throttled non-blocking transfer progress in echo area.
Never interrupts an active minibuffer and never writes to `*Messages*'."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-echo-area-interval 0.5
  "Minimum seconds between echo-area progress updates."
  :type 'number
  :group 'dired-transfer-queue)

(defcustom dtq-ssh-cipher nil
  "Optional SSH cipher spec passed via `-c' (e.g. \"aes128-gcm@openssh.com\")."
  :type '(choice (const :tag "OpenSSH default" nil)
                 (string :tag "Cipher spec"))
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-program "rsync"
  "Path or executable name for rsync."
  :type 'string
  :group 'dired-transfer-queue)

(defcustom dtq-blitcp-program "blitcp"
  "Path or executable name for `blitcp' (fast local/same-machine copier)."
  :type 'string
  :group 'dired-transfer-queue)

(defcustom dtq-prefer-blitcp-local nil
  "When non-nil and `blitcp' is installed, prefer it for local overwrite copies.
Set to `large' to use `blitcp' only for directories, multi-file, cross-volume,
or files >= `dtq-blitcp-min-size-bytes' (keeping small files on fast rsync).
Set to t to use `blitcp' for all local overwrite copies.
Always passes `--include-node-modules' and falls back to `rsync' on failure."
  :type '(choice (const :tag "Disabled (use rsync)" nil)
                 (const :tag "Large/directory/cross-volume copies" large)
                 (const :tag "All local overwrite copies" t))
  :group 'dired-transfer-queue)

(defcustom dtq-blitcp-min-size-bytes (* 32 1024 1024)
  "Minimum single-file size in bytes for `dtq-prefer-blitcp-local' = `large'."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-blitcp-verify nil
  "When non-nil, keep `blitcp' post-copy verification enabled by default.
Always enabled when a job has `verify-checksum' set."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-rclone-program "rclone"
  "Path or executable name for rclone."
  :type 'string
  :group 'dired-transfer-queue)

(defcustom dtq-ssh-server-alive-interval 30
  "SSH ServerAliveInterval seconds for long-running transfers."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-ssh-server-alive-count-max 6
  "SSH ServerAliveCountMax count for long-running transfers."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-enable-remote-to-remote-rsync t
  "When non-nil, attempt direct/tunneled remote-to-remote SSH rsync for copies.
Falls back automatically to `tramp-worker' if remote rsync fails."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-rsync-remote-allow-tunnel t
  "When non-nil, retry failed direct hostA->hostB rsync via SSH reverse tunnel.
Only applies when the destination is a single-hop SSH host."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-remote-rsync-program "rsync"
  "Rsync executable name or path invoked on the remote source host."
  :type 'string
  :group 'dired-transfer-queue)

(defcustom dtq-remote-rsync-use-skip-compress nil
  "When non-nil, pass `--skip-compress=' to remote rsync commands.
Disabled by default for compatibility with macOS/BSD openrsync."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-auto-resume-on-startup nil
  "When non-nil, automatically requeue pending copies only on startup."
  :type 'boolean
  :group 'dired-transfer-queue)

(defcustom dtq-promotion-probe-interval 120
  "Seconds between fast-path recovery probes for jobs running on TRAMP fallback."
  :type 'integer
  :group 'dired-transfer-queue)

(defcustom dtq-buffer-name "*Dired Transfer Queue*"
  "Name of the dedicated transfer queue buffer."
  :type 'string
  :group 'dired-transfer-queue)

;;; Data Model

(cl-defstruct (dtq-job (:constructor dtq-job--create))
  (id nil :type (or null string))
  (op 'copy :type symbol)                  ; 'copy | 'move
  (sources nil :type list)                 ; list of file/dir paths
  (dest nil :type (or null string))        ; destination path
  (machine-key "local" :type string)       ; scheduling key per machine
  (backend 'rsync :type symbol)            ; 'rsync | 'rsync-remote | 'blitcp | 'rclone | 'container | 'tramp-worker
  (preferred-backend 'rsync :type symbol)  ; original fast backend for promotion
  (remote-stage nil :type symbol)          ; nil | 'same-host | 'direct | 'tunnel
  (dest-is-dir nil :type symbol)           ; nil | 'dir | 'file (recorded initial intent)
  (pending-promotion nil :type boolean)    ; runtime flag: promote after active worker finishes
  (resuming nil :type boolean)             ; runtime flag: current attempt is a retry/resume
  (error-class nil :type symbol)           ; runtime error class: nil | 'filesystem | 'unsupported
  (state 'queued :type symbol)             ; 'queued | 'running | 'paused | 'auth-required | 'resumable | 'done | 'failed | 'cancelled
  (conflict-policy 'overwrite :type symbol)
  (verify-checksum nil :type boolean)
  (compress 'auto)                         ; 'auto | t | nil
  (progress-pct 0 :type integer)
  (speed "" :type string)
  (eta "" :type string)
  (bytes-done "" :type string)
  (files-remaining nil :type (or null integer))
  (files-total nil :type (or null integer))
  (retries 0 :type integer)
  (max-retries 3 :type integer)
  (retry-exhausted nil :type boolean)
  (last-error nil :type (or null string))
  (pid nil :type (or null integer))
  (process nil)                            ; live process object (never persisted)
  (setup-generation 0 :type integer)       ; process-local rclone preparation attempt
  (retry-timer nil)                        ; backoff timer (never persisted)
  (log-buffer nil :type (or null string))
  (created-at 0.0 :type number)
  (updated-at 0.0 :type number)
  (last-saved-pct 0 :type integer)
  (last-probe-at 0.0 :type number)
  (session-id nil :type (or null string))
  (undo-batch nil :type list)
  (trashed-items nil :type list)
  (partial-line "" :type string)
  (fallback-count 0 :type integer)
  (attempted nil)                         ; recovered jobs are never fresh
  (worker-script nil :type (or null string)))

;;; Internal State

(defvar dtq--jobs nil
  "Ordered list of `dtq-job' structs in the transfer queue.")

(defvar dtq--id-counter 0
  "Monotonic counter for generating unique job IDs.")

(defvar dtq--staging-files nil
  "List of staged source files collected across Dired buffers.")

(defcustom dtq-undo-max-entries 100
  "Maximum number of batches in `dtq--undo-stack'.  Zero disables new records."
  :type 'integer
  :group 'dired-transfer-queue)

(defvar dtq--undo-stack nil
  "Crash-persisted stack of trashed batches for queued Undo.")

(defvar dtq--recovered-p nil
  "Non-nil once `dtq-recover-on-startup' has succeeded in this Emacs session.")

(defvar dtq--unread-state-files nil
  "State files protected against writes until successfully reloaded.")

(defvar dtq--rclone-env-cache (make-hash-table :test 'equal)
  "TTL cache mapping rclone remote names to `(timestamp . env-list)'.")

(defvar dtq--ui-refresh-timer nil
  "Coalescing timer throttling UI and mode-line updates during fast transfers.")

(defvar dtq--orphan-watchdog-timer nil
  "Periodic timer monitoring adopted orphan PIDs from previous crashed sessions.")

(defvar dtq--session-id
  (format "%d-%d" (emacs-pid) (floor (float-time)))
  "Unique identifier for the current Emacs session.")

(defvar dtq--rsync-supports-info-progress2 'unknown
  "Cached boolean indicating whether local rsync supports `--info=progress2'.")

(defvar dtq--rsync-compress-alg 'unknown
  "Cached fast compression choice (`zstd', `lz4', or nil) for local rsync.")

(defvar dtq--host-speed-mbps (make-hash-table :test #'equal)
  "EWMA observed transfer throughput in MB/s keyed by endpoint key.")

(defvar dtq--last-echo-time 0.0
  "Timestamp of last echo-area progress update.")

(defvar dtq--save-timer nil
  "Coalescing timer deferring non-critical progress/intent state saves.")

(defvar dtq-mode-line-string ""
  "Mode-line indicator for active/queued/resumable Dired transfer jobs.")
(put 'dtq-mode-line-string 'risky-local-variable t)

;;; Utility & Path Classification Helpers

(defun dtq--next-id ()
  "Generate the next unique job ID."
  (setq dtq--id-counter (1+ dtq--id-counter))
  (format "dtq-%04d" dtq--id-counter))

(defun dtq--find-job (id)
  "Return the `dtq-job' matching ID, or nil."
  (cl-find id dtq--jobs :key #'dtq-job-id :test #'equal))

(defun dtq--tramp-p (path)
  "Return non-nil if PATH is a TRAMP remote path."
  (and (stringp path) (tramp-tramp-file-p path)))

(defun dtq--dissect (path)
  "Return `tramp-file-name' struct for PATH, or nil if local."
  (when (dtq--tramp-p path)
    (tramp-dissect-file-name path)))

(defun dtq--compute-hops (vec)
  "Return full hop list for TRAMP VEC, including `tramp-default-proxies-alist'."
  (when vec
    ;; Never silently bypass an unresolved proxy.
    (condition-case nil
        (tramp-compute-multi-hops vec)
      (error nil))))

(defun dtq--ssh-method-p (method)
  "Return non-nil if TRAMP METHOD uses SSH transport."
  (member method '("ssh" "sshx" "scp" "scpx" "rsync" "rpc")))

(defun dtq--container-method-p (method)
  "Return non-nil if TRAMP METHOD targets a local container CLI."
  (member method '("docker" "podman" "incus" "lxd")))

(defun dtq--rclone-method-p (method)
  "Return non-nil if TRAMP METHOD is `rclone'."
  (equal method "rclone"))

(defun dtq--mounted-volume-name (path)
  "Extract mounted volume name from `/Volumes', `/mnt', or `/media' PATH."
  (when (and (stringp path) (not (dtq--tramp-p path)))
    (let ((abs (expand-file-name path)))
      (cond
       ((string-match "\\`/Volumes/\\([^/]+\\)\\(?:/\\|\\'\\)" abs)
        (match-string 1 abs))
       ((string-match "\\`/mnt/\\([^/]+\\)\\(?:/\\|\\'\\)" abs)
        (match-string 1 abs))
       ((string-match "\\`/\\(?:run/\\)?media/[^/]+/\\([^/]+\\)\\(?:/\\|\\'\\)" abs)
        (match-string 1 abs))))))

(defun dtq--endpoint-key (path)
  "Return normalized machine key for PATH."
  (if-let* ((vec (dtq--dissect path)))
      (let ((method (tramp-file-name-method vec))
            (host (or (tramp-file-name-host vec) "unknown"))
            (port (tramp-file-name-port vec)))
        (cond
         ((dtq--ssh-method-p method)
          (if (and port (not (string-empty-p port)))
              (format "ssh:%s:%s" host port)
            (format "ssh:%s" host)))
         ((dtq--rclone-method-p method)
          (format "rclone:%s" host))
         ((dtq--container-method-p method)
          (format "%s:%s" method host))
         (t
          (format "%s:%s" method host))))
    (if-let* ((vol (dtq--mounted-volume-name path)))
        (format "vol:%s" vol)
      "local")))

(defun dtq--machine-key-for (sources dest)
  "Compute the scheduling machine key for SOURCES -> DEST."
  (let* ((src-key (dtq--endpoint-key (car sources)))
         (dst-key (dtq--endpoint-key dest)))
    (cond
     ((and (equal src-key "local") (equal dst-key "local")) "local")
     ((equal src-key "local") dst-key)
     ((equal dst-key "local") src-key)
     ((equal src-key dst-key) src-key)
     (t (mapconcat #'identity (sort (list src-key dst-key) #'string<) "<->")))))

(defun dtq--same-machine-p (src dest)
  "Return non-nil if SRC and DEST reside on the same machine."
  (let ((s-vec (dtq--dissect src))
        (d-vec (dtq--dissect dest)))
    (cond
     ((and (null s-vec) (null d-vec)) t)
     ((and s-vec d-vec)
      (and (equal (tramp-file-name-host s-vec) (tramp-file-name-host d-vec))
           (equal (tramp-file-name-port s-vec) (tramp-file-name-port d-vec))
           (equal (tramp-file-name-hop s-vec) (tramp-file-name-hop d-vec))))
     (t nil))))

(defun dtq--path-device-id (path)
  "Return the filesystem device ID for local PATH (or its nearest existing parent)."
  (unless (dtq--tramp-p path)
    (let ((p (expand-file-name path)))
      (while (and p (not (file-exists-p p)))
        (let ((parent (file-name-directory (directory-file-name p))))
          (setq p (unless (equal parent p) parent))))
      (when (and p (file-exists-p p))
        (file-attribute-device-number (file-attributes p))))))

(defun dtq--same-volume-p (src dest)
  "Return non-nil if local SRC and DEST are on the same filesystem volume."
  (when (and (not (dtq--tramp-p src))
             (not (dtq--tramp-p dest)))
    (let ((d1 (dtq--path-device-id src))
          (d2 (dtq--path-device-id dest)))
      (and d1 d2 (equal d1 d2)))))

(defun dtq--should-queue-op-p (op sources dest)
  "Return non-nil if OP on SOURCES -> DEST should be handled by the transfer queue.
Same-machine, same-volume local `move' (rename) stays immediate; cross-volume
moves, remote moves, and all copies are queued."
  (cond
   ((eq op 'copy) t)
   ((eq op 'move)
    (not (and (= (length sources) 1)
              (dtq--same-machine-p (car sources) dest)
              (dtq--same-volume-p (car sources) dest))))
   (t t)))

;;; 3-Tier Router & Compression Policy

(defun dtq--same-ssh-account-p (src dest)
  "Return non-nil if SRC and DEST are on the same SSH host, port, hop, and user."
  (let ((s-vec (dtq--dissect src))
        (d-vec (dtq--dissect dest)))
    (and s-vec d-vec
         (dtq--same-machine-p src dest)
         (equal (tramp-file-name-user s-vec) (tramp-file-name-user d-vec))
         (let ((s-hops (dtq--compute-hops s-vec)))
           (and s-hops
                (cl-every #'dtq--ssh-method-p (mapcar #'tramp-file-name-method s-hops)))))))

(defun dtq--blitcp-worthwhile-p (sources dest)
  "Return non-nil if local SOURCES -> DEST should use `blitcp'."
  (cond
   ((eq dtq-prefer-blitcp-local t) t)
   ((eq dtq-prefer-blitcp-local 'large)
    (or (> (length sources) 1)
        (not (equal (dtq--endpoint-key (car sources)) (dtq--endpoint-key dest)))
        (cl-some (lambda (s)
                   (or (directory-name-p s)
                       (when-let* ((attr (ignore-errors (file-attributes s))))
                         (or (eq (file-attribute-type attr) t)
                             (>= (or (file-attribute-size attr) 0)
                                 dtq-blitcp-min-size-bytes)))))
                 sources)))
   (t nil)))

(defun dtq--classify-backend (sources dest &optional op conflict-policy)
  "Choose the initial transfer backend symbol for SOURCES -> DEST and OP."
  (if (memq op '(trash delete undo))
      'tramp-worker
    (let* ((policy (or conflict-policy dtq-default-conflict-policy))
           (src (car sources))
           (s-vec (dtq--dissect src))
           (d-vec (dtq--dissect dest))
           (remote-vec (or d-vec s-vec)))
      (cond
       ;; Fast argv must preserve identity and never interpret a remote
       ;; localname as a daemon module or an option.
       ((cl-some (lambda (path)
                   (when-let* ((vec (dtq--dissect path)))
                     (let ((method (tramp-file-name-method vec)))
                       (or (tramp-file-name-domain vec)
                           (and (dtq--ssh-method-p method)
                                (string-match-p "\\`[:-]" (tramp-file-name-localname vec)))
                           (and (or (dtq--rclone-method-p method)
                                    (dtq--container-method-p method))
                                (or (tramp-file-name-user vec)
                                    (tramp-file-name-port vec)))))))
                 (cons dest sources))
        'tramp-worker)
       ;; One rsync invocation has only one SSH identity and proxy chain.
       ((cl-some (lambda (path)
                   (or (not (equal (file-remote-p src) (file-remote-p path)))
                       (and s-vec
                            (not (equal (tramp-file-name-hop s-vec)
                                        (tramp-file-name-hop (dtq--dissect path)))))))
                 (cdr sources))
        'tramp-worker)
       ;; Local to local -> blitcp (when enabled, installed & overwrite copy) else rsync
       ((and (null s-vec) (null d-vec))
        (if (and dtq-prefer-blitcp-local
                 (memq op '(nil copy))
                 (eq policy 'overwrite)
                 (executable-find dtq-blitcp-program)
                 (dtq--blitcp-worthwhile-p sources dest))
            'blitcp
          'rsync))
       ;; Both remote -> rclone-to-rclone, SSH-to-SSH copy (rsync-remote), else tramp-worker
       ((and s-vec d-vec)
        (let ((s-hops (dtq--compute-hops s-vec))
              (d-hops (dtq--compute-hops d-vec)))
          (cond
           ((and (dtq--rclone-method-p (tramp-file-name-method s-vec))
                 (dtq--rclone-method-p (tramp-file-name-method d-vec))
                 (= 1 (length s-hops))
                 (= 1 (length d-hops)))
            'rclone)
           ((and dtq-enable-remote-to-remote-rsync
                 (memq op '(nil copy))
                 s-hops d-hops
                 (cl-every #'dtq--ssh-method-p (mapcar #'tramp-file-name-method s-hops))
                 (cl-every #'dtq--ssh-method-p (mapcar #'tramp-file-name-method d-hops))
                 ;; M-R2: require absolute remote paths (avoid unexpanded ~ or relative paths)
                 (string-prefix-p "/" (tramp-file-name-localname d-vec))
                 (cl-every (lambda (p)
                             (let ((v (dtq--dissect p)))
                               (and v (string-prefix-p "/" (tramp-file-name-localname v)))))
                           sources)
                 ;; H-R3: require explicit directory destination so retries never nest paths
                 (or (> (length sources) 1) (directory-name-p dest))
                 (let ((same-acct (dtq--same-ssh-account-p (car sources) dest))
                       (d-user (tramp-file-name-user d-vec))
                       (d-local (tramp-file-name-localname d-vec)))
                   (or same-acct
                       ;; H-R1: preserve destination SSH account explicitly on hostA->hostB
                       ;; M-R1: require shell-unambiguous dest path across GNU rsync 3.2.4+ & openrsync
                       (and d-user (not (string-empty-p d-user))
                            (string-match-p "\\`[A-Za-z0-9_./:@%+=,-]+\\'" d-local)))))
            'rsync-remote)
           (t
            'tramp-worker))))
       ;; Single remote side (upload or download)
       (remote-vec
        (let* ((hops (dtq--compute-hops remote-vec))
               (methods (mapcar #'tramp-file-name-method hops)))
          (cond
           ;; All hops are SSH-family (single or multi-hop)
           ((and methods (cl-every #'dtq--ssh-method-p methods))
            'rsync)
           ;; Single-hop rclone
           ((and (= (length methods) 1) (dtq--rclone-method-p (car methods)))
            'rclone)
           ;; Single-hop container (docker/podman/incus/lxd); move uses tramp-worker
           ((and (= (length methods) 1)
                 (dtq--container-method-p (car methods))
                 (not (eq op 'move)))
            'container)
           ;; Anything else (sudo, smb, ftp, ssh|sudo, ssh|docker, custom) -> TRAMP worker
           (t
            'tramp-worker))))))))

(defun dtq--lan-host-p (host)
  "Return non-nil if HOST is a loopback, RFC1918 private, or local-LAN address."
  (and (stringp host)
       (or (string-equal-ignore-case host "localhost")
           (string-match-p "\\`127\\." host)
           (string-match-p "\\`10\\." host)
           (string-match-p "\\`192\\.168\\." host)
           (string-match-p "\\`172\\.\\(1[6-9]\\|2[0-9]\\|3[01]\\)\\." host)
           (string-match-p "\\`\\(?:\\[?::1\\]?\\|f[cd][0-9a-f][0-9a-f]:\\|fe80:\\)" (downcase host))
           (string-match-p "\\.\\(local\\|lan\\|home\\.arpa\\)\\'" (downcase host)))))

(defun dtq--parse-speed-mbps (speed-str)
  "Convert rsync speed string like \"42.50MB/s\" or \"850.0kB/s\" to MB/s float."
  (when (and (stringp speed-str)
             (string-match "\\`\\([0-9]+\\(?:\\.[0-9]+\\)?\\)\\([kKMGT]?\\)B/s\\'" speed-str))
    (let ((val (string-to-number (match-string 1 speed-str)))
          (unit (upcase (match-string 2 speed-str))))
      (pcase unit
        (""  (/ val 1048576.0))
        ("K" (/ val 1024.0))
        ("M" (float val))
        ("G" (* val 1024.0))
        ("T" (* val 1048576.0))
        (_ nil)))))

(defun dtq--record-host-speed (job speed-str)
  "Update EWMA observed throughput (MB/s) for JOB's remote endpoints."
  (when-let* ((mbps (dtq--parse-speed-mbps speed-str)))
    (when (> mbps 0.0)
      (dolist (ep (dtq--job-endpoints job))
        (unless (or (equal ep "local") (string-prefix-p "vol:" ep))
          (let ((prev (gethash ep dtq--host-speed-mbps)))
            (puthash ep (if prev (+ (* 0.7 prev) (* 0.3 mbps)) mbps)
                     dtq--host-speed-mbps)))))))

(defun dtq--observed-speed-mbps (job)
  "Return bottleneck (minimum) observed EWMA MB/s across JOB's remote endpoints."
  (let ((min-mbps nil))
    (dolist (ep (dtq--job-endpoints job))
      (when-let* ((s (gethash ep dtq--host-speed-mbps)))
        (setq min-mbps (if min-mbps (min min-mbps s) s))))
    min-mbps))

(defun dtq--payload-compressibility (sources)
  "Classify SOURCES lexically as `incompressible', `high', or `mixed'."
  (let ((incomp-exts (split-string (downcase dtq-skip-compress-extensions) "/" t))
        (high-exts (mapcar #'downcase dtq-highly-compressible-extensions))
        (all-incomp t)
        (all-high t))
    (dolist (src sources)
      (let* ((local (if-let* ((v (dtq--dissect src)))
                        (tramp-file-name-localname v)
                      src))
             (ext (and (not (directory-name-p local))
                       (file-name-extension local))))
        (if (null ext)
            (setq all-incomp nil all-high nil)
          (let ((e (downcase ext)))
            (unless (member e incomp-exts) (setq all-incomp nil))
            (unless (member e high-exts) (setq all-high nil))))))
    (cond
     ((and sources all-incomp) 'incompressible)
     ((and sources all-high) 'high)
     (t 'mixed))))

(defun dtq--job-lan-only-p (job)
  "Return non-nil if all remote SSH hops referenced by JOB are LAN addresses."
  (let ((hosts nil))
    (dolist (p (cons (dtq-job-dest job) (dtq-job-sources job)))
      (when-let* ((v (dtq--dissect p)))
        (dolist (hop (or (dtq--compute-hops v) (list v)))
          (when-let* ((h (tramp-file-name-host hop)))
            (push h hosts)))))
    (and hosts (cl-every #'dtq--lan-host-p hosts))))

(defun dtq--should-compress-p (job)
  "Return non-nil if rsync compression should be enabled for JOB.
Under `auto', compression is skipped on same-machine, incompressible payloads,
LAN hosts, and endpoints whose observed EWMA throughput meets or exceeds
`dtq-compress-bandwidth-threshold-mbps'.  It engages automatically on measured
slow links or highly compressible payloads over non-LAN links."
  (let ((pref (dtq-job-compress job))
        (mkey (dtq-job-machine-key job))
        (same (dtq--same-machine-p (car (dtq-job-sources job)) (dtq-job-dest job))))
    (cond
     ((null pref) nil)
     ((cl-some (lambda (h) (or (equal h mkey) (string-match-p (regexp-quote h) mkey)))
               dtq-no-compress-hosts)
      nil)
     ((eq pref t) t)
     (same nil)
     (t
      (let ((payload (dtq--payload-compressibility (dtq-job-sources job)))
            (observed (dtq--observed-speed-mbps job)))
        (cond
         ((eq payload 'incompressible) nil)
         (observed (< observed dtq-compress-bandwidth-threshold-mbps))
         ((dtq--job-lan-only-p job) nil)
         ((eq payload 'high) t)
         (t dtq-compress-unknown-wan)))))))

(defun dtq--should-whole-file-p (job)
  "Return non-nil if rsync should pass `-W' (`--whole-file') for JOB."
  ;; M-03 & R-02: keep -W on first run; disable on retry or manual resume.
  (let ((resuming (or (dtq-job-resuming job)
                      (> (dtq-job-retries job) 0)
                      (eq (dtq-job-state job) 'resumable))))
    (pcase dtq-rsync-whole-file
      ('nil nil)
      ('t (not resuming))
      (_ (and (not resuming)
              (or (dtq--same-machine-p (car (dtq-job-sources job)) (dtq-job-dest job))
                  (dtq--job-lan-only-p job)
                  (when-let* ((obs (dtq--observed-speed-mbps job)))
                    (>= obs dtq-compress-bandwidth-threshold-mbps))))))))

(defun dtq--make-job (&rest args)
  "Construct a `dtq-job' from plist ARGS with derived routing fields."
  (let* ((op (or (plist-get args :op) 'copy))
         (sources (plist-get args :sources))
         (dest (plist-get args :dest))
         (policy (or (plist-get args :conflict-policy) dtq-default-conflict-policy))
         (route (or (plist-get args :backend) (dtq--classify-backend sources dest op policy)))
         ;; rclone move --update removes even sources skipped for newer targets.
         (worker-only (and (eq op 'move) (eq policy 'update)
                           (or (eq route 'rclone) (eq (plist-get args :preferred-backend) 'rclone))))
         (backend (if worker-only 'tramp-worker route))
         (preferred (if worker-only 'tramp-worker (or (plist-get args :preferred-backend) backend)))
         (remote-stage (or (plist-get args :remote-stage)
                           (when (eq backend 'rsync-remote)
                             (if (dtq--same-ssh-account-p (car sources) dest)
                                 'same-host
                               'direct))))
         ;; H-R3 + N-R3: lexical-only initial intent (zero main-thread filesystem I/O).
         ;; Non-trailing-slash single targets resolve in tramp-worker via [DTQ-DEST-INTENT].
         (dest-is-dir (or (plist-get args :dest-is-dir)
                          (when (and dest (memq op '(copy move))
                                     (or (> (length sources) 1) (directory-name-p dest)))
                            'dir)))
         (mkey (or (plist-get args :machine-key)
                   (dtq--machine-key-for sources dest)))
         (now (float-time)))
    (dtq-job--create
     :id (or (plist-get args :id) (dtq--next-id))
     :op op
     :sources sources
     :dest dest
     :machine-key mkey
     :backend backend
     :preferred-backend preferred
     :remote-stage remote-stage
     :dest-is-dir dest-is-dir
     :files-remaining (length sources)
     :files-total (length sources)
     :state (or (plist-get args :state) 'queued)
     :conflict-policy policy
     :verify-checksum (plist-get args :verify-checksum)
     :compress (if (plist-member args :compress) (plist-get args :compress) 'auto)
     :max-retries (or (plist-get args :max-retries) dtq-default-max-retries)
     :undo-batch (plist-get args :undo-batch)
     :created-at now
     :updated-at now
     :session-id dtq--session-id)))

;;; Input Validation & Auth Bridge (auth-source-pass + gopass->pass)

(defun dtq--valid-token-p (str)
  "Return non-nil if STR is a safe CLI token (no whitespace or leading `-')."
  (and (stringp str)
       (not (string-empty-p str))
       (not (string-prefix-p "-" str))
       (string-match-p "\\`[A-Za-z0-9._@%+:~-]+\\'" str)))

(defun dtq--valid-port-p (port)
  "Return non-nil if PORT is a numeric TCP port string (1-65535)."
  (and (stringp port)
       (string-match-p "\\`[0-9]+\\'" port)
       (let ((n (string-to-number port)))
         (and (>= n 1) (<= n 65535)))))

(defun dtq--valid-pass-entry-p (entry)
  "Return non-nil if ENTRY is a safe `pass'/`gopass' path without traversal."
  (and (stringp entry)
       (not (string-empty-p entry))
       (not (string-prefix-p "-" entry))
       (not (string-prefix-p "/" entry))
       (not (string-match-p "\\(?:\\`\\|/\\)\\.\\.\\(?:\\'\\|/\\)" entry))
       (string-match-p "\\`[A-Za-z0-9._@:-]+\\(?:/[A-Za-z0-9._@:-]+\\)*\\'" entry)))

(defun dtq--askpass-script-path ()
  "Return path to the 0700 SSH_ASKPASS helper script."
  (expand-file-name "cache/dtq-askpass.sh" user-emacs-directory))

(defun dtq--askpass-script-content ()
  "Return canonical content for the gopass->pass SSH_ASKPASS helper script."
  (concat "#!/bin/sh\n"
          "# Auto-generated by dired-transfer-queue.el (gopass -> pass fallback)\n"
          "set -eu\n"
          "ENTRY=\"${DTQ_PASS_ENTRY:-}\"\n"
          "[ -n \"$ENTRY\" ] || exit 1\n"
          "if command -v gopass >/dev/null 2>&1; then\n"
          "  if OUT=$(gopass show -o -- \"$ENTRY\" 2>/dev/null) && [ -n \"$OUT\" ]; then\n"
          "    printf '%s\\n' \"$OUT\"\n"
          "    exit 0\n"
          "  fi\n"
          "fi\n"
          "if command -v pass >/dev/null 2>&1; then\n"
          "  if OUT=$(pass show -- \"$ENTRY\" 2>/dev/null | head -n 1) && [ -n \"$OUT\" ]; then\n"
          "    printf '%s\\n' \"$OUT\"\n"
          "    exit 0\n"
          "  fi\n"
          "fi\n"
          "exit 1\n"))

(defun dtq--ensure-askpass-script ()
  "Atomically create or verify the 0700 gopass->pass SSH_ASKPASS helper script."
  (let* ((path (dtq--askpass-script-path))
         (dir (file-name-directory path))
         (expected (dtq--askpass-script-content))
         (valid (and (file-exists-p path)
                     (not (file-symlink-p path))
                     (equal (file-modes path) #o700)
                     (equal (with-temp-buffer
                              (insert-file-contents path)
                              (buffer-string))
                            expected))))
    (unless valid
      (make-directory dir t)
      (with-file-modes #o700
        (let ((tmp (make-temp-file (expand-file-name ".dtq-askpass-" dir))))
          (with-temp-file tmp
            (insert expected))
          (set-file-modes tmp #o700)
          (rename-file tmp path t))))
    path))

(defun dtq--resolve-pass-entry (vec)
  "Find a matching `password-store' / `gopass' entry name for TRAMP VEC, or nil."
  (when vec
    (let* ((host (tramp-file-name-host vec))
           (user (tramp-file-name-user vec))
           (store-dir (expand-file-name (or (and (boundp 'auth-source-pass-filename)
                                                 auth-source-pass-filename)
                                            "~/.password-store")))
           (candidates (delq nil
                             (list (and user host (format "%s@%s" user host))
                                   (and host (format "%s:ssh" host))
                                   host))))
      (when (file-directory-p store-dir)
        (cl-some (lambda (cand)
                   (when (dtq--valid-pass-entry-p cand)
                     (let ((full (expand-file-name (concat cand ".gpg") store-dir)))
                       (when (and (file-in-directory-p full store-dir)
                                  (file-exists-p full))
                         cand))))
                 candidates)))))

(defun dtq--helper-status (command &optional input)
  "Run COMMAND with INPUT, collecting stdout here while yielding to other threads."
  (let ((stderr (generate-new-buffer " *dtq-helper-errors*"))
        proc)
    (unwind-protect
        (progn
          (setq proc (make-process :name "dtq-helper" :command command
                                   :buffer (current-buffer) :stderr stderr
                                   :connection-type 'pipe :sentinel #'ignore :noquery t))
          (when input (process-send-string proc input))
          (when (process-live-p proc) (process-send-eof proc))
          (while (process-live-p proc) (accept-process-output proc 0.1))
          (while (accept-process-output proc 0))
          (process-exit-status proc))
      (when (and proc (process-live-p proc)) (delete-process proc))
      (kill-buffer stderr))))

(defun dtq--read-pass-secret (entry)
  "Read first-line secret for ENTRY via `gopass' first, falling back to `pass'."
  (when (dtq--valid-pass-entry-p entry)
    (let ((out nil))
      (when (executable-find "gopass")
        (with-temp-buffer
          (when (zerop (or (ignore-errors (dtq--helper-status (list "gopass" "show" "-o" "--" entry))) 1))
            (let ((s (string-trim-right (buffer-string) "\r?\n")))
              (unless (string-empty-p s) (setq out s))))))
      (when (and (null out) (executable-find "pass"))
        (with-temp-buffer
          (when (zerop (or (ignore-errors (dtq--helper-status (list "pass" "show" "--" entry))) 1))
            (let ((line (car (split-string (buffer-string) "\r?\n" t))))
              (when (and line (not (string-empty-p line))) (setq out line))))))
      out)))

(defun dtq--resolve-rclone-pass-entry ()
  "Return the pass/gopass entry for `RCLONE_CONFIG_PASS', or nil."
  (or dtq-rclone-config-pass-entry
      (let ((store-dir (expand-file-name (or (and (boundp 'auth-source-pass-filename)
                                                  auth-source-pass-filename)
                                             "~/.password-store"))))
        (when (file-exists-p (expand-file-name "rclone/config.gpg" store-dir))
          "rclone/config"))))

(defun dtq--read-pass-full (entry)
  "Read full decrypted text for ENTRY via `gopass' first, falling back to `pass'."
  (when (dtq--valid-pass-entry-p entry)
    (let ((out nil))
      (when (executable-find "gopass")
        (with-temp-buffer
          (when (zerop (or (ignore-errors (dtq--helper-status (list "gopass" "show" "-n" "--" entry))) 1))
            (let ((s (buffer-string)))
              (unless (string-empty-p (string-trim s)) (setq out s))))))
      (when (and (null out) (executable-find "pass"))
        (with-temp-buffer
          (when (zerop (or (ignore-errors (dtq--helper-status (list "pass" "show" "--" entry))) 1))
            (let ((s (buffer-string)))
              (unless (string-empty-p (string-trim s)) (setq out s))))))
      out)))

(defun dtq--rclone-obscure (plain)
  "Obscure PLAIN password via `rclone obscure -' over stdin (never CLI argv)."
  (unless (and (stringp plain) (executable-find dtq-rclone-program))
    (error "Cannot obscure rclone secret: `rclone' executable not found"))
  (with-temp-buffer
    (if (zerop (dtq--helper-status (list dtq-rclone-program "obscure" "-") plain))
        (string-trim (buffer-string))
      (error "Failed to obscure rclone secret via `rclone obscure'"))))

;;;###autoload
(defun dtq-rclone-clear-env-cache ()
  "Clear cached `gopass' rclone environment projections."
  (interactive)
  (clrhash dtq--rclone-env-cache))

(defun dtq--rclone-env-name (remote)
  "Return the configuration environment namespace for REMOTE."
  (upcase (replace-regexp-in-string "[^[:alnum:]]" "_" remote)))

(defun dtq--extract-pass-field (text field)
  "Extract value for case-insensitive key FIELD from multiline pass TEXT."
  (when (and (stringp text) (stringp field))
    (let ((target (downcase field))
          (found nil))
      (dolist (line (split-string text "\r?\n" t))
        (when (and (null found)
                   (string-match "\\`\\([[:alnum:]_-]+\\):[ \t]*\\(.*\\)\\'" line)
                   (string= (downcase (match-string 1 line)) target))
          (let ((v (string-trim (match-string 2 line))))
            (unless (string-empty-p v)
              (setq found v)))))
      found)))

(defun dtq--resolve-pass-pointer (val &optional depth seen)
  "Resolve DTQ `pass://ENTRY[#FIELD]' pointer in VAL, or return VAL unchanged.
Signals an error on cyclic references, excessive depth, or missing targets so
literal `pass://' URIs are never silently passed as credentials."
  (let ((depth (or depth 0)))
    (if (and (stringp val)
             (string-match "\\`pass://\\([^#\r\n]+\\)\\(?:#\\([[:alnum:]_-]+\\)\\)?\\'" val))
        (let* ((target-entry (string-trim (match-string 1 val)))
               (field (match-string 2 val))
               (visit-key (if field (concat target-entry "#" field) target-entry)))
          (when (or (>= depth 4) (member visit-key seen))
            (error "Cyclic or too-deep pass:// pointer: %s" val))
          (unless (dtq--valid-pass-entry-p target-entry)
            (error "Invalid pass:// entry path: %s" val))
          (let ((resolved (if field
                              (dtq--extract-pass-field (dtq--read-pass-full target-entry) field)
                            (dtq--read-pass-secret target-entry))))
            (unless (and (stringp resolved) (not (string-empty-p resolved)))
              (error "Failed to resolve pass:// pointer: %s" val))
            (dtq--resolve-pass-pointer resolved (1+ depth) (cons visit-key seen))))
      val)))

(defun dtq--rclone-conf-section (remote)
  "Return alist of (downcase-key . val) for [REMOTE] in `rclone.conf', or nil."
  (let ((conf (or (let ((env-conf (getenv "RCLONE_CONFIG")))
                    (and env-conf (not (string-empty-p env-conf)) env-conf))
                  (expand-file-name "~/.config/rclone/rclone.conf"))))
    (when (and (stringp conf) (file-readable-p conf))
      (ignore-errors
        (with-temp-buffer
          (insert-file-contents conf)
          (let ((in-section nil)
                (res nil))
            (dolist (line (split-string (buffer-string) "\r?\n" t))
              (let ((trimmed (string-trim line)))
                (cond
                 ((or (string-empty-p trimmed)
                      (string-prefix-p "#" trimmed)
                      (string-prefix-p ";" trimmed))
                  nil)
                 ((string-match "\\`\\[\\([^]]+\\)\\]\\'" trimmed)
                  (setq in-section (string= (string-trim (match-string 1 trimmed)) remote)))
                 ((and in-section (string-match "\\`\\([[:alnum:]_-]+\\)[ \t]*=[ \t]*\\(.*\\)\\'" trimmed))
                  (push (cons (downcase (match-string 1 trimmed))
                              (string-trim (match-string 2 trimmed)))
                        res)))))
            (nreverse res)))))))

(defun dtq--rclone-auth-source-secret (host user)
  "Look up secret for HOST and optional USER via `auth-source-search'."
  (when (and (stringp host) (not (string-empty-p host)))
    (require 'auth-source)
    (let* ((query (append (list :host host :max 1)
                          (when (and (stringp user) (not (string-empty-p user)))
                            (list :user user))))
           (found (car (ignore-errors (apply #'auth-source-search query))))
           (sec (plist-get found :secret)))
      (when (functionp sec)
        (setq sec (ignore-errors (funcall sec))))
      (when (and (stringp sec) (not (string-empty-p sec)))
        sec))))

(defun dtq--rclone-env-for-remote (remote &optional use-cache)
  "Project `gopass'/`pass' and `auth-source-pass' secrets to `RCLONE_CONFIG_*'.
Supports:
1. `dtq-rclone-pass-entry-alist' explicit mapping (string or plist spec),
2. `dtq-rclone-pass-prefix'<REMOTE> entries with `pass://ENTRY[#FIELD]' refs,
3. `dtq-rclone-auth-source-fallback' using `host'/`user' from `gopass' (no
   `rclone.conf' required) or `[REMOTE]' in `rclone.conf' when no password key
   was projected.
When USE-CACHE is non-nil (TRAMP hot path), uses `dtq-rclone-env-cache-ttl'."
  (when (dtq--valid-token-p remote)
    (let* ((now (float-time))
           (cached (and use-cache (gethash remote dtq--rclone-env-cache))))
      (if (and cached (< (- now (car cached)) dtq-rclone-env-cache-ttl))
          (cdr cached)
        (let* ((norm-remote (dtq--rclone-env-name remote))
               (obscure-keys '("pass" "password" "password2" "key_file_pass"))
               (alist-spec (cdr (assoc remote dtq-rclone-pass-entry-alist)))
               (vars nil)
               (seen-keys nil)
               (kv-host nil)
               (kv-user nil)
               (emit (lambda (raw-key raw-val)
                       (let* ((val (dtq--resolve-pass-pointer raw-val))
                              (norm-key (upcase (replace-regexp-in-string "[^[:alnum:]]" "_" raw-key))))
                         (unless (or (null val) (string-empty-p val))
                           (when (string= norm-key "HOST") (setq kv-host val))
                           (when (string= norm-key "USER") (setq kv-user val))
                           (when (member (downcase norm-key) obscure-keys)
                             (setq val (dtq--rclone-obscure val)))
                           (push norm-key seen-keys)
                           (push (format "RCLONE_CONFIG_%s_%s=%s" norm-remote norm-key val) vars))))))
          (cond
           ;; Plist mapping: (:entry ENTRY [:key RCLONE-KEY] [:field PASS-FIELD])
           ((and (listp alist-spec) (plist-get alist-spec :entry))
            (let* ((entry (plist-get alist-spec :entry))
                   (rclone-key (or (plist-get alist-spec :key) "pass"))
                   (field (plist-get alist-spec :field))
                   (raw-val (if field
                                (dtq--extract-pass-field (dtq--read-pass-full entry) field)
                              (dtq--read-pass-secret entry))))
              (when raw-val
                (funcall emit rclone-key raw-val))))
           ;; String mapping or default rclone/<remote>
           (t
            (let* ((entry (if (stringp alist-spec)
                              alist-spec
                            (concat dtq-rclone-pass-prefix remote)))
                   (text (dtq--read-pass-full entry))
                   (lines (and text (split-string text "\r?\n" t))))
              (dolist (line lines)
                (when (string-match "\\`\\([[:alnum:]_-]+\\):[ \t]*\\(.*\\)\\'" line)
                  (let ((raw-key (downcase (match-string 1 line)))
                        (val (string-trim (match-string 2 line))))
                    (unless (string-empty-p val)
                      (funcall emit raw-key val)))))
              ;; When mapped via alist to a standard pass entry whose first line is a bare password
              (when (and (stringp alist-spec)
                         lines
                         (not (member "PASS" seen-keys))
                         (not (member "PASSWORD" seen-keys))
                         (not (string-match-p "\\`[[:alnum:]_-]+:[ \t]*" (car lines))))
                (funcall emit "pass" (string-trim (car lines)))))))
          ;; Option 2: auth-source-pass fallback (gopass kv host/user first, rclone.conf second)
          (when (and dtq-rclone-auth-source-fallback
                     (not (member "PASS" seen-keys))
                     (not (member "PASSWORD" seen-keys)))
            (let* ((conf (unless kv-host (dtq--rclone-conf-section remote)))
                   (host (or kv-host (cdr (assoc "host" conf))))
                   (user (or kv-user (cdr (assoc "user" conf)))))
              (when-let* ((sec (and host (dtq--rclone-auth-source-secret host user))))
                (funcall emit "pass" sec))))
          (let ((result (nreverse vars)))
            (when use-cache
              (puthash remote (cons now result) dtq--rclone-env-cache))
            result))))))

(defun dtq--rclone-remotes-in-job (job)
  "Return deduplicated list of rclone remote names referenced by JOB."
  (let ((remotes nil))
    (dolist (p (cons (dtq-job-dest job) (dtq-job-sources job)))
      (when-let* ((vec (dtq--dissect p)))
        (when (dtq--rclone-method-p (tramp-file-name-method vec))
          (cl-pushnew (tramp-file-name-host vec) remotes :test #'equal))))
    (let ((names (mapcar #'dtq--rclone-env-name remotes)))
      (unless (= (length remotes) (length (delete-dups names)))
        (user-error "Rclone remotes share a credential namespace")))
    (nreverse remotes)))

(defun dtq--process-environment-for-job (job)
  "Build `process-environment' for JOB with SSH_ASKPASS or rclone gopass env."
  (let* ((remote-vec (if (eq (dtq-job-backend job) 'rsync-remote)
                         (dtq--dissect (car (dtq-job-sources job)))
                       (or (dtq--dissect (dtq-job-dest job))
                           (dtq--dissect (car (dtq-job-sources job))))))
         ;; ProxyJump children inherit SSH_ASKPASS, including target secrets.
         (entry (and (memq (dtq-job-backend job) '(rsync rsync-remote))
                     remote-vec
                     (dtq--ssh-method-p (tramp-file-name-method remote-vec))
                     (= 1 (length (dtq--compute-hops remote-vec)))
                     (dtq--resolve-pass-entry remote-vec)))
         (env (copy-sequence process-environment)))
    (when entry
      (let ((askpass (dtq--ensure-askpass-script)))
        (setq env (append (list (concat "DTQ_PASS_ENTRY=" entry)
                                (concat "SSH_ASKPASS=" askpass)
                                "SSH_ASKPASS_REQUIRE=force"
                                (concat "DISPLAY=" (or (getenv "DISPLAY") ":0")))
                          env))))
    (when (eq (dtq-job-backend job) 'rclone)
      (when-let* ((rc-entry (dtq--resolve-rclone-pass-entry))
                  (secret (dtq--read-pass-secret rc-entry)))
        (setq env (cons (concat "RCLONE_CONFIG_PASS=" secret) env)))
      (dolist (remote (dtq--rclone-remotes-in-job job))
        (when-let* ((proj (dtq--rclone-env-for-remote remote)))
          (setq env (append proj env)))))
    env))

;;; Command Builders (Tier 1: rsync, Tier 2: rclone/container, Tier 3: TRAMP worker)

(defun dtq--rsync-supports-info-progress2-p ()
  "Return non-nil if local rsync supports `--info=progress2'."
  (when (eq dtq--rsync-supports-info-progress2 'unknown)
    (setq dtq--rsync-supports-info-progress2
          (and (executable-find dtq-rsync-program)
               (let ((ver (with-output-to-string
                            (with-current-buffer standard-output
                              (ignore-errors (call-process dtq-rsync-program nil t nil "--version"))))))
                 (and (string-match "version \\([0-9]+\\)\\.\\([0-9]+\\)" ver)
                      (let ((maj (string-to-number (match-string 1 ver)))
                            (min (string-to-number (match-string 2 ver))))
                        (or (> maj 3) (and (= maj 3) (>= min 1)))))))))
  dtq--rsync-supports-info-progress2)

(defun dtq--rsync-best-compress-choice ()
  "Return best fast compression choice (`zstd' or `lz4') for local rsync."
  (when (eq dtq--rsync-compress-alg 'unknown)
    (setq dtq--rsync-compress-alg
          (when (executable-find dtq-rsync-program)
            (let ((ver (with-output-to-string
                         (with-current-buffer standard-output
                           (ignore-errors (call-process dtq-rsync-program nil t nil "--version"))))))
              (cond
               ((string-match-p "\\bzstd\\b" ver) 'zstd)
               ((string-match-p "\\blz4\\b" ver) 'lz4)
               (t nil))))))
  dtq--rsync-compress-alg)

(defun dtq--format-ssh-hop (vec &optional include-port rsync)
  "Format TRAMP VEC as validated `user@host' (with `:port' if INCLUDE-PORT).
Bracket IPv6 addresses for ProxyJump and RSYNC, not direct SSH."
  (let ((user (tramp-file-name-user vec))
        (host (tramp-file-name-host vec))
        (port (tramp-file-name-port vec)))
    (unless (dtq--valid-token-p host)
      (error "Invalid SSH host token: %S" host))
    (when (and user (not (string-empty-p user)) (not (dtq--valid-token-p user)))
      (error "Invalid SSH user token: %S" user))
    (when (and port (not (string-empty-p port)) (not (dtq--valid-port-p port)))
      (error "Invalid SSH port: %S" port))
    (concat (if (and user (not (string-empty-p user))) (concat user "@") "")
            (if (and (or include-port rsync) (string-match-p ":" host))
                (concat "[" host "]")
              host)
            (if (and include-port port (not (string-empty-p port))) (concat ":" port) ""))))

(defun dtq--format-rsync-endpoint (path &optional protect-args)
  "Convert local or TRAMP SSH PATH into an rsync endpoint string.
When PROTECT-ARGS is nil and PATH is remote, shell-quotes remote localname."
  (if-let* ((vec (dtq--dissect path)))
      (let ((target (dtq--format-ssh-hop vec nil t))
            (localname (tramp-file-name-localname vec)))
        (format "%s:%s"
                target
                (if protect-args localname (shell-quote-argument localname))))
    (expand-file-name path)))

(defun dtq--build-ssh-transport-args (vec)
  "Build validated `ssh' argv list from TRAMP VEC."
  (let* ((hops (or (dtq--compute-hops vec)
                   (user-error "Cannot resolve SSH route")))
         (target (car (last hops)))
         (proxies (butlast hops))
         (port (tramp-file-name-port target))
         (parts (list "ssh"
                      "-T"
                      "-x"
                      "-o" "Compression=no"
                      "-o" (format "ServerAliveInterval=%d" dtq-ssh-server-alive-interval)
                      "-o" (format "ServerAliveCountMax=%d" dtq-ssh-server-alive-count-max)
                      "-o" "ConnectTimeout=20")))
    (when (and (stringp dtq-ssh-cipher) (not (string-empty-p dtq-ssh-cipher)))
      (unless (string-match-p "\\`[A-Za-z0-9._@,-]+\\'" dtq-ssh-cipher)
        (error "Invalid SSH cipher spec: %S" dtq-ssh-cipher))
      (setq parts (append parts (list "-c" dtq-ssh-cipher))))
    (when (and port (not (string-empty-p port)))
      (unless (dtq--valid-port-p port)
        (error "Invalid SSH port: %S" port))
      (setq parts (append parts (list "-p" port))))
    (when proxies
      (setq parts (append parts
                          (list "-J" (mapconcat (lambda (h) (dtq--format-ssh-hop h t)) proxies ",")))))
    parts))

(defun dtq--build-ssh-transport (vec)
  "Build the `ssh ...' transport string for `rsync -e' from TRAMP VEC."
  (mapconcat #'identity (dtq--build-ssh-transport-args vec) " "))

(defun dtq--check-fast-route (job backend)
  "Reject stale or incompatible JOB routes before building BACKEND argv."
  (let* ((sources (dtq-job-sources job))
         (classified (and sources
                          (dtq--classify-backend
                           sources (dtq-job-dest job) (dtq-job-op job)
                           (dtq-job-conflict-policy job)))))
    (unless (and sources
                 (or (memq backend '(rsync rsync-remote blitcp)) (null (cdr sources)))
                 (or (eq backend classified)
                     (and (eq backend 'rsync) (eq classified 'blitcp))))
      (user-error "Incompatible transfer route for %s" backend))))

(defun dtq--build-blitcp-command (job)
  "Build argv list for local/same-machine `blitcp' execution of JOB."
  (dtq--check-fast-route job 'blitcp)
  ;; H-01: always pass --include-node-modules so blitcp matches full-copy semantics.
  (let ((args (list dtq-blitcp-program "--include-node-modules")))
    (unless (or dtq-blitcp-verify (dtq-job-verify-checksum job))
      (setq args (append args '("--no-verify"))))
    (when (eq dtq-rsync-checksum-mode 'strict)
      (setq args (append args '("--no-cache"))))
    (append args
            (list "--")
            (mapcar #'expand-file-name (dtq-job-sources job))
            (list (expand-file-name (dtq-job-dest job))))))

(defun dtq--build-rsync-command (job)
  "Build argv list for Tier 1 `rsync' execution of JOB."
  (dtq--check-fast-route job 'rsync)
  (let* ((gnu-v3 (dtq--rsync-supports-info-progress2-p))
         (moving (eq (dtq-job-op job) 'move))
         (backup (eq (dtq-job-conflict-policy job) 'backup))
         (append-verify (and gnu-v3 dtq-rsync-use-append-verify
                             (not moving) (not backup)))
         (remote-vec (or (dtq--dissect (dtq-job-dest job))
                         (dtq--dissect (car (dtq-job-sources job)))))
         (protect-args (and remote-vec gnu-v3))
         (args (list dtq-rsync-program
                     "-a"
                     "--partial"
                     "--human-readable")))
    ;; --append-verify / --inplace are incompatible with --partial-dir.
    (cond
     (append-verify nil)
     ((and dtq-rsync-inplace (not backup))
      (setq args (append args '("--inplace"))))
     (t
      (setq args (append args '("--partial-dir=.rsync-partial")))))
    (when (dtq--should-whole-file-p job)
      (setq args (append args '("-W"))))
    (if gnu-v3
        (progn
          (when append-verify
            (setq args (append args '("--append-verify"))))
          (setq args (append args '("--info=progress2"))))
      (setq args (append args '("--progress"))))
    (when protect-args
      (setq args (append args '("-s"))))
    (when (dtq--should-compress-p job)
      (let ((choice (pcase dtq-rsync-compress-choice
                      ('auto (dtq--rsync-best-compress-choice))
                      ((and (pred symbolp) c) (unless (eq c 'zlib) c))
                      (_ nil))))
        (setq args (append args
                           (if choice
                               (list "-z" (format "--compress-choice=%s" choice)
                                     (concat "--skip-compress=" dtq-skip-compress-extensions))
                             (list "-z" (concat "--skip-compress=" dtq-skip-compress-extensions)))))))
    (pcase (dtq-job-conflict-policy job)
      ('update (setq args (append args '("-u"))))
      ('skip   (setq args (append args '("--ignore-existing"))))
      ;; The default "~" suffix silently replaces an earlier backup on retry.
      ('backup (setq args (append args (list "-b" (format-time-string
                                                   "--suffix=.dtq-%s%N~"))))))
    ;; H-02: move (--remove-source-files) and backup ALWAYS require -c to prevent data loss.
    (when (or moving backup (dtq-job-verify-checksum job)
              (and (eq dtq-rsync-checksum-mode 'strict)
                   (eq (dtq-job-conflict-policy job) 'overwrite)
                   (not append-verify)))
      (setq args (append args '("-c"))))
    (when dtq-rsync-extra-args
      (setq args (append args dtq-rsync-extra-args)))
    (when moving
      (setq args (append args '("--remove-source-files"))))
    (when remote-vec
      (setq args (append args (list "-e" (dtq--build-ssh-transport remote-vec)))))
    (append args
            (list "--")
            (mapcar (lambda (s) (dtq--format-rsync-endpoint s protect-args))
                    (dtq-job-sources job))
            (list (dtq--format-rsync-endpoint (dtq-job-dest job) protect-args)))))

(defun dtq--format-rclone-endpoint (path)
  "Convert local or `/rclone:remote:/path' PATH into an rclone endpoint."
  (if-let* ((vec (dtq--dissect path)))
      (let ((host (tramp-file-name-host vec)))
        (unless (dtq--valid-token-p host)
          (error "Invalid rclone remote name: %S" host))
        (format "%s:%s"
                host
                (string-remove-prefix "/" (tramp-file-name-localname vec))))
    (expand-file-name path)))

(defun dtq--build-rclone-command (job)
  "Build argv list for Tier 2 `rclone' execution of JOB."
  (dtq--check-fast-route job 'rclone)
  (unless (memq (dtq-job-conflict-policy job)
                (if (eq (dtq-job-op job) 'move) '(overwrite skip) '(overwrite update skip)))
    (user-error "Unsupported rclone conflict policy: %s" (dtq-job-conflict-policy job)))
  (dtq--rclone-remotes-in-job job)
  (let* ((src (car (dtq-job-sources job)))
         (dst (dtq-job-dest job))
         (moving (eq (dtq-job-op job) 'move))
         (remote (dtq--dissect src))
         (base (file-name-nondirectory
                (directory-file-name (if remote (tramp-file-name-localname remote) src))))
         ;; Explicit targets preserve both files and directory names without
         ;; synchronously querying a remote source's type.
         (explicit (and remote (not (string-empty-p base))))
         (subcmd (concat (if moving "move" "copy") (if explicit "to" "")))
         (args (list dtq-rclone-program subcmd "--progress" "--stats=1s"))
         (src-ep (dtq--format-rclone-endpoint src))
         (dst-ep (dtq--format-rclone-endpoint dst)))
    (when (and moving (not explicit))
      (setq args (append args '("--delete-empty-src-dirs"))))
    (when (or explicit (and (not remote) (file-directory-p src) (not (file-symlink-p src))))
      (let ((dest-vec (dtq--dissect dst)))
        (setq dst-ep (if (and dest-vec (member (tramp-file-name-localname dest-vec) '("" "/")))
                         (concat dst-ep base)
                       (concat (string-remove-suffix "/" dst-ep) "/" base)))))
    (pcase (dtq-job-conflict-policy job)
      ;; Even --checksum falls back to size alone on hashless backends.
      ('overwrite (setq args (append args '("--ignore-times"))))
      ('update (setq args (append args '("--update"))))
      ('skip   (setq args (append args '("--ignore-existing")))))
    (when (dtq-job-verify-checksum job)
      (setq args (append args '("--checksum"))))
    (append args (list "--" src-ep dst-ep))))

(defun dtq--build-container-command (job)
  "Build argv list for container (`docker'/`podman'/`incus'/`lxd') JOB."
  (dtq--check-fast-route job 'container)
  (unless (eq (dtq-job-conflict-policy job) 'overwrite)
    (user-error "Container copy supports only overwrite"))
  (let* ((src (car (dtq-job-sources job)))
         (dst (dtq-job-dest job))
         (s-vec (dtq--dissect src))
         (d-vec (dtq--dissect dst))
         (vec (or d-vec s-vec))
         (method (tramp-file-name-method vec))
         (ctr (tramp-file-name-host vec)))
    (unless (dtq--valid-token-p ctr)
      (error "Invalid container name: %S" ctr))
    (pcase method
      ((or "docker" "podman")
       (list method "cp" "--"
             (if s-vec (format "%s:%s" ctr (tramp-file-name-localname s-vec)) (expand-file-name src))
             (if d-vec (format "%s:%s" ctr (tramp-file-name-localname d-vec)) (expand-file-name dst))))
      ((or "incus" "lxd")
       (let ((bin (if (equal method "lxd") "lxc" "incus")))
         (if d-vec
             (list bin "file" "push" "-r" "--" (expand-file-name src)
                   (format "%s%s" ctr (tramp-file-name-localname d-vec)))
           (list bin "file" "pull" "-r" "--"
                 (format "%s%s" ctr (tramp-file-name-localname s-vec))
                 (expand-file-name dst))))))))

(defun dtq--build-tramp-worker-command (job)
  "Build argv list for Tier 3 async TRAMP worker using a 0600 temp script.
Writes payload to a 0600 temp script (unlinked by worker) so secrets and paths
never appear in `ps' argv or hit ARG_MAX."
  (let* ((tramp-rpc-dir (when-let* ((lib (locate-library "tramp-rpc")))
                          (file-name-directory lib)))
         (script-dir (expand-file-name "cache" user-emacs-directory))
         (script-file (progn
                        (make-directory script-dir t)
                        (with-file-modes #o600
                          (make-temp-file (expand-file-name ".dtq-worker-" script-dir) nil ".el"))))
         (payload
          `(unwind-protect
               (progn
                 (require 'cl-lib)
                 (require 'tramp)
                 (require 'auth-source)
                 (when (require 'auth-source-pass nil t)
                   (setq auth-source-pass-filename
                         ,(or (and (boundp 'auth-source-pass-filename) auth-source-pass-filename)
                              (expand-file-name "~/.password-store")))
                   (auth-source-pass-enable))
                 (setq auth-sources ',auth-sources
                       tramp-default-proxies-alist ',tramp-default-proxies-alist
                       tramp-connection-properties ',tramp-connection-properties
                       tramp-default-user-alist ',tramp-default-user-alist
                       tramp-default-host-alist ',tramp-default-host-alist
                       tramp-use-ssh-controlmaster-options nil)
                 ,(when tramp-rpc-dir
                    `(progn
                       (add-to-list 'load-path ,tramp-rpc-dir)
                       (require 'tramp-rpc nil t)))
                 (let* ((sources ',(dtq-job-sources job))
                        (dest ',(dtq-job-dest job))
                        (op ',(dtq-job-op job))
                        (policy ',(dtq-job-conflict-policy job))
                        (undo-batch ',(dtq-job-undo-batch job))
                        (tdir ',(or (and (eq (dtq-job-op job) 'trash) (dtq-job-dest job))
                                   (and (boundp 'trash-directory) trash-directory)
                                   (when (eq system-type 'darwin) (expand-file-name "~/.Trash"))))
                        (total (max 1 (if (eq op 'undo) (length undo-batch) (length sources))))
                        (idx 0))
                   (pcase op
                     ('trash
                      ;; This disposable worker must honor the configured bin;
                      ;; native desktop handlers can move elsewhere invisibly.
                      (when (fboundp 'system-move-file-to-trash)
                        (fmakunbound 'system-move-file-to-trash))
                      (setq trash-directory tdir
                            delete-by-moving-to-trash t)
                      (dolist (src sources)
                        (setq idx (1+ idx))
                        (let* ((orig (directory-file-name (expand-file-name src)))
                               (files-dir (or (and tdir (expand-file-name tdir))
                                              (and (eq system-type 'gnu/linux)
                                                   (expand-file-name
                                                    "Trash/files"
                                                    (or (getenv "XDG_DATA_HOME")
                                                        (expand-file-name "~/.local/share"))))))
                               (source-id
                                (and files-dir
                                     (not (file-remote-p orig))
                                     (not (file-remote-p files-dir))
                                     (when-let* ((attrs (file-attributes orig)))
                                       (file-attribute-file-identifier attrs)))))
                          (unless source-id
                            (error "Cannot identify Trash or source"))
                          (make-directory files-dir t)
                          ;; Observe the actual unique target chosen by Emacs.
                          ;; A cross-device rename changes both device and inode.
                          (let ((dtq-rename (symbol-function 'rename-file))
                                dtq-target dtq-id)
                            (cl-letf (((symbol-function 'rename-file)
                                       (lambda (from to &optional overwrite)
                                         (prog1 (funcall dtq-rename from to overwrite)
                                           (when (and (equal from orig)
                                                      (equal (file-name-directory to)
                                                             (file-name-as-directory files-dir)))
                                             (setq dtq-target to
                                                   dtq-id (file-attribute-file-identifier
                                                           (file-attributes to))))))))
                              (move-file-to-trash orig))
                            (when (or (file-exists-p orig) (file-symlink-p orig))
                              (error "Trash did not move the source"))
                            (unless (and dtq-target dtq-id)
                              (error "Cannot identify moved Trash item"))
                            (let ((print-escape-newlines t) (print-escape-control-characters t))
                              (princ (format "[DTQ-TRASH-RECORD %S]\n"
                                             (list :orig orig :trash dtq-target
                                                   :info nil :file-id dtq-id)))))
                          (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total))))))
                     ('delete
                      (setq delete-by-moving-to-trash nil)
                      (dolist (src sources)
                        (setq idx (1+ idx))
                        (if (or (file-exists-p src) (file-symlink-p src))
                            (if (and (file-directory-p src) (not (file-symlink-p src)))
                                (delete-directory src t nil)
                              (delete-file src nil))
                          (when (file-remote-p src)
                            (error "Cannot verify remote source: %s" src)))
                        (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total)))))
                     ('undo
                      (setq delete-by-moving-to-trash nil)
                      (dolist (entry undo-batch)
                        (setq idx (1+ idx))
                        (let* ((orig (plist-get entry :orig))
                               (trashed (plist-get entry :trash))
                               (expected (plist-get entry :file-id))
                               (parent (and orig (file-name-directory orig))))
                          (unless (and trashed orig
                                       (or (file-exists-p trashed) (file-symlink-p trashed)))
                            (error "Missing Trash item for %s" orig))
                          (when (or (file-exists-p orig) (file-symlink-p orig))
                            (error "Undo target exists: %s" orig))
                          (unless (and expected
                                       (equal expected
                                              (file-attribute-file-identifier
                                               (file-attributes trashed))))
                            (error "Unverified Trash identity; restore manually: %s" trashed))
                          (when (and parent (not (file-directory-p parent)))
                            (make-directory parent t))
                          (rename-file trashed orig nil)
                          (princ "[DTQ-RESTORED]\n"))
                        (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total)))))
                     (_
                      (let* ((recorded-intent ',(dtq-job-dest-is-dir job))
                             (resolved-intent
                              (or recorded-intent
                                  (if (or (file-directory-p dest)
                                          (> (length sources) 1)
                                          (directory-name-p dest))
                                      'dir
                                    'file)))
                             (dest-is-dir (eq resolved-intent 'dir))
                             (dtq-true-target
                              (lambda (path)
                                (let ((cur (directory-file-name path))
                                      (suffix nil))
                                  (while (and cur
                                              (not (file-exists-p cur))
                                              (not (file-symlink-p cur)))
                                    (let ((parent (directory-file-name (or (file-name-directory cur) ""))))
                                      (if (or (string-empty-p parent) (equal parent cur))
                                          (setq cur nil)
                                        (push (file-name-nondirectory cur) suffix)
                                        (setq cur parent))))
                                  (let ((base (if cur (file-truename cur) (directory-file-name path))))
                                    (dolist (part suffix)
                                      (setq base (expand-file-name part base)))
                                    base)))))
                        ;; H-R3: emit resolved initial intent BEFORE any mutation so retries preserve it.
                        (unless recorded-intent
                          (princ (format "[DTQ-DEST-INTENT %s]\n" resolved-intent)))
                        ;; N-R2: check self-copy / target-inside-source BEFORE any make-directory.
                        (when (eq op 'copy)
                          (dolist (src sources)
                            (when (and (file-directory-p src) (not (file-symlink-p src)))
                              (let* ((target (if dest-is-dir
                                                 (expand-file-name
                                                  (file-name-nondirectory (directory-file-name src)) dest)
                                               dest))
                                     (true-s (file-truename (directory-file-name src)))
                                     (true-tgt (funcall dtq-true-target target)))
                                (when (or (equal true-s true-tgt)
                                          (string-prefix-p (file-name-as-directory true-s)
                                                           (file-name-as-directory true-tgt)))
                                  (error "Cannot copy directory into itself: %s -> %s" src target))))))
                        (when (and dest-is-dir (not (file-directory-p dest)))
                          (make-directory dest t))
                        (dolist (src sources)
                          (setq idx (1+ idx))
                          (let ((target (if dest-is-dir
                                            (expand-file-name
                                             (file-name-nondirectory (directory-file-name src)) dest)
                                          dest)))
                            (let ((pending (list (cons src target))))
                              (while pending
                                (let* ((pair (pop pending))
                                       (s (car pair))
                                       (tgt (cdr pair)))
                                  (if (and (eq op 'copy)
                                           (file-directory-p s)
                                           (not (file-symlink-p s)))
                                      (let* ((true-s (file-truename (directory-file-name s)))
                                             (true-tgt (funcall dtq-true-target tgt))
                                             (tgt-symlink (file-symlink-p tgt))
                                             (tgt-exists (or (file-exists-p tgt) tgt-symlink))
                                             (proceed t))
                                        ;; H-R5: block self-copy or copying a directory into itself
                                        (when (or (equal true-s true-tgt)
                                                  (string-prefix-p (file-name-as-directory true-s)
                                                                   (file-name-as-directory true-tgt)))
                                          (error "Cannot copy directory into itself: %s -> %s" s tgt))
                                        ;; H-R4 & M-R3: check symlink before file-directory-p
                                        (when (and tgt-exists (or tgt-symlink (not (file-directory-p tgt))))
                                          (cond
                                           ((eq policy 'skip)
                                            (setq proceed nil))
                                           ((eq policy 'backup)
                                            (rename-file tgt (format "%s.dtq-%s~" tgt (format-time-string "%Y%m%d%H%M%S%N")) nil))
                                           (t
                                            (delete-file tgt))))
                                        (when proceed
                                          (unless (and (not (file-symlink-p tgt)) (file-directory-p tgt))
                                            (make-directory tgt t))
                                          (dolist (child (directory-files s t directory-files-no-dot-files-regexp))
                                            (push (cons child
                                                        (expand-file-name
                                                         (file-name-nondirectory (directory-file-name child))
                                                         tgt))
                                                  pending))))
                                    (let* ((exists (or (file-exists-p tgt) (file-symlink-p tgt)))
                                           (s-attr (and exists (eq policy 'update)
                                                        (not (file-symlink-p s)) (not (file-symlink-p tgt))
                                                        (file-attributes s)))
                                           (t-attr (and s-attr (file-attributes tgt)))
                                           (s-mtime (and s-attr (file-attribute-modification-time s-attr)))
                                           (t-mtime (and t-attr (file-attribute-modification-time t-attr)))
                                           ;; M-R4: match rsync -u (equal mtime + different size copies)
                                           (same-mtime-diff-size
                                            (and s-mtime t-mtime
                                                 (not (time-less-p s-mtime t-mtime))
                                                 (not (time-less-p t-mtime s-mtime))
                                                 (not (equal (file-attribute-size s-attr)
                                                             (file-attribute-size t-attr)))))
                                           (skip-p (or (and (eq policy 'skip) exists)
                                                       (and (eq policy 'update) exists
                                                            (not (file-newer-than-file-p s tgt))
                                                            (not same-mtime-diff-size)))))
                                      (unless skip-p
                                        (when (and (eq policy 'backup) exists)
                                          (rename-file tgt
                                                       (if (eq op 'copy)
                                                           (format "%s.dtq-%s~" tgt (format-time-string "%Y%m%d%H%M%S%N"))
                                                         (concat tgt "~"))
                                                       nil))
                                        (cond
                                         ((eq op 'move)
                                          (rename-file s tgt t))
                                         ((file-symlink-p s)
                                          (make-symbolic-link (file-symlink-p s) tgt t))
                                         ((file-directory-p s)
                                          (copy-directory s tgt t t t))
                                         (t (copy-file s tgt t t t t)))))))))
                            (princ (format "[DTQ-PROGRESS %d%% %d/%d]\n"
                                           (/ (* idx 100) total) idx total)))))))))
             (ignore-errors (delete-file ,script-file))))
         (emacs-bin (expand-file-name invocation-name invocation-directory)))
    (with-file-modes #o600
      (with-temp-file script-file
        (insert ";; -*- lexical-binding: t; -*-\n")
        (let ((print-escape-control-characters t))
          (prin1 payload (current-buffer)))
        (insert "\n")))
    (setf (dtq-job-worker-script job) script-file)
    (list emacs-bin "-Q" "--batch" "-l" script-file)))

(defun dtq--posix-quote (s)
  "Quote string S for safe single-word expansion in a remote POSIX shell."
  (if (and (not (string-empty-p s))
           (string-match-p "\\`[A-Za-z0-9_./:@%+=,-]+\\'" s))
      s
    (concat "'" (replace-regexp-in-string "'" "'\\''" s t t) "'")))

(defun dtq--pick-tunnel-port ()
  "Return an ephemeral TCP port in [40000, 60000) for SSH reverse tunnels."
  (+ 40000 (random 20000)))

(defun dtq--rsync-remote-tunnel-eligible-p (job)
  "Return non-nil if JOB can retry via an SSH reverse tunnel."
  (let* ((src (car (dtq-job-sources job)))
         (dest (dtq-job-dest job))
         (d-vec (dtq--dissect dest)))
    (and dtq-rsync-remote-allow-tunnel
         d-vec
         (not (dtq--same-ssh-account-p src dest))
         (= 1 (length (dtq--compute-hops d-vec))))))

(defun dtq--normalize-remote-stage (job)
  "Revalidate JOB's `remote-stage' against current routes and settings.
Return `same-host', `direct', or `tunnel', or nil for `tramp-worker'."
  (let* ((sources (dtq-job-sources job))
         (dest (dtq-job-dest job))
         (op (dtq-job-op job))
         (stage (dtq-job-remote-stage job)))
    (when (and sources dest
               (eq 'rsync-remote (dtq--classify-backend sources dest op)))
      (cond
       ((dtq--same-ssh-account-p (car sources) dest) 'same-host)
       ((eq stage 'tunnel)
        (when (dtq--rsync-remote-tunnel-eligible-p job) 'tunnel))
       (t 'direct)))))

(defun dtq--build-rsync-remote-command (job)
  "Build outer SSH + remote rsync command argv for remote-to-remote JOB."
  (dtq--check-fast-route job 'rsync-remote)
  (let* ((sources (dtq-job-sources job))
         (dest (dtq-job-dest job))
         (s-vec (dtq--dissect (car sources)))
         (d-vec (dtq--dissect dest))
         (stage (or (dtq--normalize-remote-stage job)
                    (user-error "Remote rsync stage no longer compatible")))
         (_ (setf (dtq-job-remote-stage job) stage))
         (outer-ssh (dtq--build-ssh-transport-args s-vec))
         (outer-target (dtq--format-ssh-hop s-vec nil nil))
         (remote-rsync (if (and (stringp dtq-remote-rsync-program)
                                (not (string-empty-p dtq-remote-rsync-program)))
                           dtq-remote-rsync-program
                         "rsync"))
         (inner-args (list remote-rsync "-a" "--partial" "--human-readable" "--progress"))
         (policy (dtq-job-conflict-policy job))
         (append-verify (and dtq-rsync-use-append-verify (not (eq policy 'backup))))
         (tunnel-port nil)
         (extra-outer nil))
    (cond
     (append-verify
      (setq inner-args (append inner-args '("--append-verify"))))
     ((and dtq-rsync-inplace (not (eq policy 'backup)))
      (setq inner-args (append inner-args '("--inplace"))))
     (t
      (setq inner-args (append inner-args '("--partial-dir=.rsync-partial")))))
    (when (dtq--should-whole-file-p job)
      (setq inner-args (append inner-args '("-W"))))
    (when (and (dtq--should-compress-p job) (not (eq stage 'same-host)))
      (setq inner-args (append inner-args
                               (if dtq-remote-rsync-use-skip-compress
                                   (list "-z" (concat "--skip-compress=" dtq-skip-compress-extensions))
                                 '("-z")))))
    (pcase policy
      ('update (setq inner-args (append inner-args '("-u"))))
      ('skip   (setq inner-args (append inner-args '("--ignore-existing"))))
      ('backup (setq inner-args (append inner-args
                                        (list "-b" (format "--suffix=.dtq-%s~"
                                                           (format-time-string "%Y%m%d%H%M%S%N")))))))
    (when (or (eq policy 'backup)
              (dtq-job-verify-checksum job)
              (and (eq dtq-rsync-checksum-mode 'strict)
                   (eq policy 'overwrite)
                   (not append-verify)))
      (setq inner-args (append inner-args '("-c"))))
    (pcase stage
      ('same-host
       nil)
      ('direct
       (setq extra-outer '("-A"))
       (let* ((inner-ssh (dtq--build-ssh-transport-args d-vec))
              (inner-ssh-full
               (append (list (car inner-ssh)
                             "-o" "BatchMode=yes"
                             "-o" "StrictHostKeyChecking=accept-new")
                       (cdr inner-ssh))))
         (setq inner-args
               (append inner-args
                       (list "-e" (mapconcat #'identity inner-ssh-full " "))))))
      ('tunnel
       (unless (dtq--rsync-remote-tunnel-eligible-p job)
         (user-error "Reverse tunnel is only supported for single-hop SSH destinations"))
       (setq tunnel-port (dtq--pick-tunnel-port))
       (let* ((host-b (tramp-file-name-host d-vec))
              (raw-port (tramp-file-name-port d-vec))
              (port-b (if (and raw-port (not (string-empty-p raw-port)))
                          raw-port
                        "22"))
              (_ (unless (dtq--valid-token-p host-b)
                   (error "Invalid SSH host token: %S" host-b)))
              (_ (unless (dtq--valid-port-p port-b)
                   (error "Invalid SSH port: %S" port-b)))
              (host-b-fwd (if (string-match-p ":" host-b)
                              (format "[%s]" host-b)
                            host-b))
              (inner-ssh-full
               (list "ssh"
                     "-p" (number-to-string tunnel-port)
                     "-o" "BatchMode=yes"
                     "-o" "ConnectTimeout=15"
                     "-o" "StrictHostKeyChecking=accept-new"
                     "-o" (format "HostKeyAlias=%s" host-b)
                     "-o" (format "ServerAliveInterval=%d" dtq-ssh-server-alive-interval)
                     "-o" (format "ServerAliveCountMax=%d" dtq-ssh-server-alive-count-max))))
         (setq extra-outer
               (list "-A"
                     "-o" "ExitOnForwardFailure=yes"
                     "-R" (format "127.0.0.1:%d:%s:%s" tunnel-port host-b-fwd port-b)))
         (setq inner-args
               (append inner-args
                       (list "-e" (mapconcat #'identity inner-ssh-full " "))))))
      (_ (user-error "Unknown remote rsync stage: %s" stage)))
    (let* ((src-locals
            (mapcar (lambda (p)
                      (let ((local (tramp-file-name-localname (dtq--dissect p))))
                        ;; Match Dired/tramp-worker semantics: copy directory itself, not just contents.
                        (if (equal local "/") "/" (directory-file-name local))))
                    sources))
           (dest-local (tramp-file-name-localname d-vec))
           (dest-operand
            (pcase stage
              ('same-host dest-local)
              ;; M-R1: dest-local for direct/tunnel is guaranteed unquoted-safe by classify-backend,
              ;; so both GNU rsync 3.2.4+ (secluded-args) and openrsync interpret it identically.
              ('direct (format "%s:%s" (dtq--format-ssh-hop d-vec nil t) dest-local))
              ('tunnel (let ((user-b (tramp-file-name-user d-vec)))
                         (when (and user-b (not (string-empty-p user-b))
                                    (not (dtq--valid-token-p user-b)))
                           (error "Invalid SSH user token: %S" user-b))
                         (format "%s127.0.0.1:%s"
                                 (if (and user-b (not (string-empty-p user-b)))
                                     (concat user-b "@")
                                   "")
                                 dest-local)))))
           (remote-cmdline
            (mapconcat #'dtq--posix-quote
                       (append inner-args '("--") src-locals (list dest-operand))
                       " ")))
      (append (list (car outer-ssh))
              extra-outer
              (cdr outer-ssh)
              (list "--" outer-target remote-cmdline)))))

(defun dtq--build-command (job)
  "Build command argv list for JOB according to its active backend."
  (pcase (dtq-job-backend job)
    ('rsync        (dtq--build-rsync-command job))
    ('rsync-remote (dtq--build-rsync-remote-command job))
    ('blitcp       (dtq--build-blitcp-command job))
    ('rclone       (dtq--build-rclone-command job))
    ('container    (dtq--build-container-command job))
    ('tramp-worker (dtq--build-tramp-worker-command job))
    (_             (dtq--build-tramp-worker-command job))))

;;; Progress Parsing & Error Classification

(defun dtq--parse-progress-line (job line)
  "Update JOB progress, error class, and trash records from output LINE."
  ;; M-R7 & M-08: track error class incrementally so trailing output cannot hide it.
  (when (and (memq (dtq-job-backend job) '(rsync-remote blitcp)) (stringp line))
    (cond
     ((string-match-p
       "No space left on device\\|Disk quota exceeded\\|Read-only file system"
       line)
      (setf (dtq-job-error-class job) 'filesystem))
     ((and (eq (dtq-job-backend job) 'rsync-remote)
           (not (eq (dtq-job-error-class job) 'filesystem))
           (string-match-p
            "command not found\\|unrecognized option\\|unknown option"
            line))
      (setf (dtq-job-error-class job) 'unsupported))))
  ;; H-R3 & M-01: record resolved worker destination intent and coalesce save.
  (when (and (stringp line)
             (null (dtq-job-dest-is-dir job))
             (string-match "\\`\\[DTQ-DEST-INTENT \\(dir\\|file\\)\\]\\'" line))
    (setf (dtq-job-dest-is-dir job) (intern (match-string 1 line)))
    (dtq--schedule-save-state))
  ;; Parse rsync remaining/total file counts: (xfr#3, to-chk=12/50) or ir-chk=12/50
  (when (and (stringp line)
             (string-match "\\(?:to-chk\\|to-check\\|ir-chk\\)=\\([0-9]+\\)/\\([0-9]+\\)" line))
    (setf (dtq-job-files-remaining job) (string-to-number (match-string 1 line))
          (dtq-job-files-total job) (string-to-number (match-string 2 line))))
  ;; The worker restores in order.  Retry only the unacknowledged suffix.
  (when (and (eq (dtq-job-backend job) 'tramp-worker)
             (eq (dtq-job-op job) 'undo)
             (equal line "[DTQ-RESTORED]")
             (dtq-job-undo-batch job))
    (pop (dtq-job-undo-batch job))
    (dtq-save-state))
  (when (and (eq (dtq-job-backend job) 'tramp-worker)
             (eq (dtq-job-op job) 'trash)
             (string-match "\\`\\[DTQ-TRASH-RECORD \\((.*)\\)\\]\\'" line))
    (let* ((read-circle nil)
           (wire (match-string 1 line))
           (parsed (ignore-errors (read-from-string wire)))
           (root (or (dtq-job-dest job) trash-directory
                     (if (eq system-type 'darwin)
                         (expand-file-name "~/.Trash")
                       (expand-file-name "Trash/files" (or (getenv "XDG_DATA_HOME")
                                                          "~/.local/share"))))))
      (pcase (car parsed)
        (`(:orig ,(and (pred stringp) orig) :trash ,(and (pred stringp) trash) :info nil . ,extra)
         (when (and (= (cdr parsed) (length wire))
                    (or (null extra)
                        (pcase extra
                          (`(:file-id (,(pred integerp) ,(pred integerp))) t)
                          (`(:file-id (,(pred integerp) . ,(pred integerp))) t)))
                    (not (file-remote-p orig))
                    (not (file-remote-p trash))
                    (member orig (mapcar (lambda (src) (directory-file-name (expand-file-name src)))
                                         (dtq-job-sources job)))
                    (not (equal orig trash))
                    (equal trash (expand-file-name trash))
                    (not (directory-name-p trash))
                    (equal (file-name-directory trash)
                           (file-name-as-directory (expand-file-name root))))
           (push (car parsed) (dtq-job-trashed-items job))
           (dtq-save-state))))))
  (cond
   ;; rsync --info=progress2: "  1,234,567  42%  123.45MB/s    0:01:23"
   ((string-match "\\([0-9.,]+[KMGTP]?B?\\)[ \t]+\\([0-9]+\\)%[ \t]+\\([^ \t]+/s\\)[ \t]+\\([0-9]+:[0-9]+:[0-9]+\\)" line)
    (let ((spd (match-string 3 line)))
      (setf (dtq-job-bytes-done job) (match-string 1 line)
            (dtq-job-progress-pct job) (string-to-number (match-string 2 line))
            (dtq-job-speed job) spd
            (dtq-job-eta job) (match-string 4 line))
      (dtq--record-host-speed job spd)))
   ;; TRAMP worker or generic percentage: "[DTQ-PROGRESS 50%]" or "[DTQ-PROGRESS 50% 2/4]"
   ((string-match "\\[DTQ-PROGRESS \\([0-9]+\\)%\\(?: \\([0-9]+\\)/\\([0-9]+\\)\\)?\\]" line)
    (setf (dtq-job-progress-pct job) (string-to-number (match-string 1 line)))
    (when (and (match-string 2 line) (match-string 3 line))
      (let ((done (string-to-number (match-string 2 line)))
            (tot (string-to-number (match-string 3 line))))
        (setf (dtq-job-files-remaining job) (max 0 (- tot done))
              (dtq-job-files-total job) tot))))
   ;; M-06: rclone file count line updates remaining/total ONLY (never clobbers byte progress-pct)
   ((string-match "Transferred:[ \t]+\\([0-9]+\\)[ \t]*/[ \t]*\\([0-9]+\\),[ \t]*\\([0-9]+\\)%" line)
    (let ((done (string-to-number (match-string 1 line)))
          (tot (string-to-number (match-string 2 line))))
      (setf (dtq-job-files-remaining job) (max 0 (- tot done))
            (dtq-job-files-total job) tot)))
   ;; rclone: "Transferred: ... 45%, 20.5 MiB/s, ETA 2m10s"
   ((string-match "\\([0-9]+\\)%,[ \t]*\\([^,]+/s\\),[ \t]*ETA[ \t]*\\([^ \t\n]+\\)" line)
    (setf (dtq-job-progress-pct job) (string-to-number (match-string 1 line))
          (dtq-job-speed job) (match-string 2 line)
          (dtq-job-eta job) (match-string 3 line))))
  (setf (dtq-job-updated-at job) (float-time))
  ;; M-07: coalesce >=5% progress checkpoints off the process-filter hot path.
  (when (>= (abs (- (dtq-job-progress-pct job) (dtq-job-last-saved-pct job))) 5)
    (setf (dtq-job-last-saved-pct job) (dtq-job-progress-pct job))
    (dtq--schedule-save-state)))

(defun dtq--ingest-output (job chunk &optional flush)
  "Buffer CHUNK for JOB, splitting on CR/LF and parsing every complete line."
  (let* ((combined (concat (or (dtq-job-partial-line job) "") (or chunk "")))
         (parts (split-string combined "[\r\n]")))
    (if flush
        (progn
          (setf (dtq-job-partial-line job) "")
          (dolist (line parts)
            (unless (string-empty-p line)
              (dtq--parse-progress-line job line))))
      (setf (dtq-job-partial-line job) (car (last parts)))
      (dolist (line (butlast parts))
        (unless (string-empty-p line)
          (dtq--parse-progress-line job line))))))

(defun dtq--auth-error-p (exit-code err-text)
  "Return non-nil if EXIT-CODE / ERR-TEXT indicates an authentication or hop error."
  (or (= exit-code 255)
      (= exit-code 127)
      (and (stringp err-text)
           (string-match-p
            "Permission denied\\|Host key verification\\|Authentication failed\\|passphrase\\|gpg: decryption failed\\|command not found"
            err-text))))

(defun dtq--transient-network-error-p (exit-code err-text)
  "Return non-nil if EXIT-CODE/ERR-TEXT indicates a transient network drop."
  (or (memq exit-code '(10 12 23 24 30 35))
      (and (stringp err-text)
           (string-match-p
            "connection unexpectedly closed\\|Broken pipe\\|Connection reset\\|timed out\\|Network is unreachable"
            err-text))))

(defun dtq--tramp-alive-or-usable-p (job)
  "Return non-nil if JOB has a TRAMP endpoint that can be rescued via TRAMP worker."
  (or (dtq--tramp-p (dtq-job-dest job))
      (cl-some #'dtq--tramp-p (dtq-job-sources job))))

(defun dtq--probe-route-valid-p (job)
  "Return non-nil if JOB still supports its preferred fast route."
  (condition-case nil
      (progn
        (dtq--check-fast-route job (dtq-job-preferred-backend job))
        t)
    (user-error nil)))

(defun dtq--probe-environment (job)
  "Build the preferred backend environment without changing running JOB."
  (let ((probe (copy-dtq-job job)))
    (setf (dtq-job-backend probe) (dtq-job-preferred-backend job))
    (dtq--process-environment-for-job probe)))

(defun dtq--fast-backend-ready-p (job)
  "Probe whether JOB's `preferred-backend' is reachable again."
  (pcase (and (dtq--probe-route-valid-p job) (dtq-job-preferred-backend job))
    ('rsync
     (when (executable-find dtq-rsync-program)
       (if-let* ((vec (or (dtq--dissect (dtq-job-dest job))
                          (dtq--dissect (car (dtq-job-sources job))))))
           (when-let* (((dtq--compute-hops vec))
                       (ssh-args (dtq--build-ssh-transport-args vec))
                  (target (dtq--format-ssh-hop vec nil))
                  (process-environment (dtq--probe-environment job)))
             (zerop (apply #'call-process (car ssh-args) nil nil nil
                           (append (cdr ssh-args)
                                   (list "-o" "BatchMode=yes" "--" target "command -v rsync")))))
         t)))
    ('rsync-remote
     (when-let* ((vec (dtq--dissect (car (dtq-job-sources job))))
                 ((dtq--compute-hops vec))
                 (ssh-args (dtq--build-ssh-transport-args vec))
                 (target (dtq--format-ssh-hop vec nil))
                 (process-environment (dtq--probe-environment job)))
       (zerop (apply #'call-process (car ssh-args) nil nil nil
                     (append (cdr ssh-args)
                             (list "-o" "BatchMode=yes" "--" target
                                   (format "command -v %s" (dtq--posix-quote dtq-remote-rsync-program))))))))
    ('rclone
     (and (executable-find dtq-rclone-program)
          (if-let* ((vec (or (dtq--dissect (dtq-job-dest job))
                             (dtq--dissect (car (dtq-job-sources job)))))
                    (remote (tramp-file-name-host vec))
                    ((dtq--valid-token-p remote)))
              (let ((process-environment (dtq--probe-environment job)))
                (zerop (call-process dtq-rclone-program nil nil nil
                                     "lsd" "--max-depth" "1" "--" (format "%s:" remote))))
            nil)))
    (_ nil)))

(defun dtq--maybe-promote-backend (job)
  "Probe and promote a `tramp-worker' fallback JOB back to `preferred-backend'."
  (when (and (eq (dtq-job-backend job) 'tramp-worker)
             (memq (dtq-job-preferred-backend job) '(rsync rsync-remote rclone))
             (<= (dtq-job-fallback-count job) 1))
    (setf (dtq-job-last-probe-at job) (float-time))
    (when (dtq--fast-backend-ready-p job)
      (setf (dtq-job-backend job) (dtq-job-preferred-backend job))
      (when (eq (dtq-job-backend job) 'rsync-remote)
        (setf (dtq-job-remote-stage job)
              (if (dtq--same-ssh-account-p (car (dtq-job-sources job)) (dtq-job-dest job))
                  'same-host
                'direct)))
      (dtq-save-state)
      t)))

(defun dtq--probe-promote-async (job)
  "Asynchronously probe JOB's `preferred-backend' without blocking Emacs UI."
  (when (and (eq (dtq-job-backend job) 'tramp-worker)
             (memq (dtq-job-preferred-backend job) '(rsync rsync-remote rclone))
             (<= (dtq-job-fallback-count job) 1)
             (dtq--probe-route-valid-p job))
    (setf (dtq-job-last-probe-at job) (float-time))
    (let* ((pref (dtq-job-preferred-backend job))
           (vec (if (eq pref 'rsync-remote)
                    (dtq--dissect (car (dtq-job-sources job)))
                  (or (dtq--dissect (dtq-job-dest job))
                      (dtq--dissect (car (dtq-job-sources job))))))
           (cmd (pcase pref
                  ('rsync
                   (when (and vec (dtq--compute-hops vec) (executable-find dtq-rsync-program))
                     (append (dtq--build-ssh-transport-args vec)
                             (list "-o" "BatchMode=yes" "-o" "ConnectTimeout=5"
                                   "--" (dtq--format-ssh-hop vec nil) "command -v rsync"))))
                  ('rsync-remote
                   (when (and vec (dtq--compute-hops vec))
                     (append (dtq--build-ssh-transport-args vec)
                             (list "-o" "BatchMode=yes" "-o" "ConnectTimeout=5"
                                   "--" (dtq--format-ssh-hop vec nil)
                                   (format "command -v %s" (dtq--posix-quote dtq-remote-rsync-program))))))
                  ('rclone
                   (when (and vec (executable-find dtq-rclone-program)
                              (dtq--valid-token-p (tramp-file-name-host vec)))
                     (list dtq-rclone-program "lsd" "--max-depth" "1" "--contimeout" "5s"
                           "--" (format "%s:" (tramp-file-name-host vec))))))))
      (when cmd
        (if (eq pref 'rclone)
            (let ((probe (copy-dtq-job job))
                  (gen (dtq-job-setup-generation job)))
              (setf (dtq-job-backend probe) 'rclone)
              (dtq--prepare-rclone
               probe
               (lambda (env err)
                 (cond (err (message "[DTQ] Probe setup: %s" (error-message-string err)))
                       ((and (memq job dtq--jobs)
                             (= gen (dtq-job-setup-generation job))
                             (eq (dtq-job-state job) 'running)
                             (eq (dtq-job-backend job) 'tramp-worker))
                        (dtq--launch-probe job cmd env))))))
          (dtq--launch-probe job cmd (dtq--probe-environment job)))))))

(defun dtq--apply-pending-promotion (job)
  "Apply deferred fast-path promotion to queued JOB when ready."
  (when (and (dtq-job-pending-promotion job)
             (memq job dtq--jobs)
             (eq (dtq-job-state job) 'queued)
             (not (dtq--active-p job))
             (eq (dtq-job-backend job) 'tramp-worker)
             (dtq--probe-route-valid-p job))
    (setf (dtq-job-pending-promotion job) nil
          (dtq-job-backend job) (dtq-job-preferred-backend job))
    (when (eq (dtq-job-backend job) 'rsync-remote)
      (setf (dtq-job-remote-stage job)
            (if (dtq--same-ssh-account-p (car (dtq-job-sources job)) (dtq-job-dest job))
                'same-host
              'direct)))
    ;; N-R1: save failures during promotion must never strand sibling jobs.
    (condition-case err
        (dtq-save-state)
      (error (message "[DTQ] Promotion save failed for %s: %s"
                      (dtq-job-id job) (error-message-string err))))
    t))

(defun dtq--launch-probe (job cmd environment)
  "Run optional connectivity probe CMD for JOB in ENVIRONMENT."
  (let ((process-environment environment)
        (gen (dtq-job-setup-generation job)))
    (condition-case err
        (let ((proc (make-process
                     :name (format "dtq-probe-%s" (dtq-job-id job))
                     :buffer nil :command cmd :connection-type 'pipe :noquery t
                     :sentinel
                     (lambda (p _ev)
                       (when (and (eq (process-status p) 'exit)
                                  (zerop (process-exit-status p))
                                  (memq job dtq--jobs)
                                  (= gen (dtq-job-setup-generation job))
                                  (memq (dtq-job-state job) '(running queued))
                                  (eq (dtq-job-backend job) 'tramp-worker))
                         ;; M-R5: never mutate backend in sentinel; apply on next queued->running.
                         (setf (dtq-job-pending-promotion job) t))))))
          (run-at-time 6 nil (lambda () (when (process-live-p proc) (delete-process proc)))))
      (error (message "[DTQ] Probe launch: %s" (error-message-string err))))))

;;; Per-Machine Concurrency Scheduler

(defun dtq--resolve-machine-limit (machine-key)
  "Resolve concurrency rule for MACHINE-KEY as a plist."
  (let ((exact (assoc machine-key dtq-machine-concurrency-alist)))
    (if exact
        (list :limit (cdr exact) :explicit t :matched-rule (car exact))
      (let ((sub (cl-find-if (lambda (entry)
                               (and (not (member (car entry) '("*" "local")))
                                    (string-match-p (regexp-quote (car entry)) machine-key)))
                             dtq-machine-concurrency-alist)))
        (if sub
            (list :limit (cdr sub) :explicit t :matched-rule (car sub))
          (let ((wild (assoc "*" dtq-machine-concurrency-alist)))
            (if wild
                (list :limit (cdr wild) :explicit nil :matched-rule "*")
              (list :limit 1 :explicit nil :matched-rule nil))))))))

(defun dtq--machine-limit (machine-key)
  "Return configured max concurrency for MACHINE-KEY."
  (plist-get (dtq--resolve-machine-limit machine-key) :limit))

(defun dtq--job-endpoints (job)
  "Return deduplicated list of scheduling endpoint keys touched by JOB."
  (let ((mkey (dtq-job-machine-key job)))
    (if (and (stringp mkey) (string-match-p "<->" mkey))
        (delete-dups (split-string mkey "<->" t))
      (list (or mkey "local")))))

(defun dtq--machine-auth-blocked-p (machine-key)
  "Return non-nil if MACHINE-KEY or any shared endpoint is `auth-required'."
  (let ((eps (if (and (stringp machine-key) (string-match-p "<->" machine-key))
                 (split-string machine-key "<->" t)
               (list machine-key))))
    (cl-some (lambda (j)
               (and (eq (dtq-job-state j) 'auth-required)
                    (let ((j-eps (dtq--job-endpoints j)))
                      (cl-some (lambda (ep) (member ep j-eps)) eps))))
             dtq--jobs)))

(defun dtq--active-p (job)
  "Return non-nil while JOB holds a slot or a process."
  (or (eq (dtq-job-state job) 'running) (dtq-job-process job)))

(defun dtq--writes (job)
  "Return paths that JOB may modify, including restore inputs."
  (let ((dest (dtq-job-dest job))
        (sources (dtq-job-sources job)))
    (append (when dest
              ;; H-03: trailing-slash sources copy contents into dest, so lock full dest.
              (if (and (eq (dtq-job-op job) 'copy)
                       (directory-name-p dest)
                       sources
                       (not (cl-some #'directory-name-p sources)))
                  (mapcar (lambda (s)
                            (concat dest (file-name-nondirectory (directory-file-name s))))
                          sources)
                (list dest)))
            (unless (eq (dtq-job-op job) 'copy) sources)
            (mapcar (lambda (entry) (plist-get entry :trash)) (dtq-job-undo-batch job)))))

(defun dtq--overlap-p (writes paths)
  "Check WRITES against PATHS lexically without probing remote hosts."
  (cl-some
   (lambda (write)
     (when write
       (let ((a (file-name-as-directory write)))
         (cl-some (lambda (path)
                    (when path
                      (let ((b (file-name-as-directory path)))
                        (or (string-prefix-p a b) (string-prefix-p b a)))))
                  paths))))
   writes))

(defun dtq--busy-path-p (job)
  "Prevent concurrent overlapping writes or reads during a write by JOB."
  (let ((writes (dtq--writes job)))
    (cl-some
     (lambda (other)
       (when (dtq--active-p other)
         (let ((busy (dtq--writes other)))
           (or (dtq--overlap-p writes busy)
               (dtq--overlap-p writes (dtq-job-sources other))
               (dtq--overlap-p busy (dtq-job-sources job))))))
     dtq--jobs)))

(defun dtq--running-count (&optional machine-key)
  "Return count of currently running jobs (globally, or touching MACHINE-KEY)."
  (cl-count-if (lambda (j)
                 (and (dtq--active-p j)
                      (or (null machine-key)
                          (equal (dtq-job-machine-key j) machine-key)
                          (member machine-key (dtq--job-endpoints j)))))
               dtq--jobs))

(defun dtq--endpoint-local-p (ep)
  "Return non-nil if endpoint key EP belongs to the local/volume domain."
  (and (stringp ep)
       (or (equal ep "local")
           (string-prefix-p "vol:" ep))))

(defun dtq--job-domain (job)
  "Return `local' if JOB only touches local/volume endpoints, else `remote'."
  (let ((eps (dtq--job-endpoints job)))
    (if (and eps (cl-every #'dtq--endpoint-local-p eps))
        'local
      'remote)))

(defun dtq--running-count-in-domain (domain)
  "Return count of currently active jobs belonging to DOMAIN (`local' or `remote')."
  (cl-count-if (lambda (j)
                 (and (dtq--active-p j)
                      (eq (dtq--job-domain j) domain)))
               dtq--jobs))

(defun dtq--domain-pool-limit (domain)
  "Return configured concurrency limit for DOMAIN (`local' or `remote')."
  (max 1 (if (eq domain 'local)
             dtq-max-concurrent-local
           dtq-max-concurrent-remote)))

(defun dtq--pool-available-p (job)
  "Return non-nil if JOB's domain pool (and optional global cap) has a free slot."
  (let ((domain (dtq--job-domain job)))
    (and (< (dtq--running-count-in-domain domain)
            (dtq--domain-pool-limit domain))
         (or (not (integerp dtq-max-concurrent-global))
             (< (dtq--running-count) dtq-max-concurrent-global)))))

(defun dtq--effective-endpoint-limit (ep job)
  "Return concurrency limit for EP, bounded by explicit, domain, and global caps."
  ;; H-01/M-04: use single resolver so exact/prefix/substring caps are never overridden.
  (let* ((resolved (dtq--resolve-machine-limit ep))
         (base (plist-get resolved :limit))
         (explicit (plist-get resolved :explicit))
         (pool-cap (dtq--domain-pool-limit (dtq--job-domain job)))
         (hard-cap (if (integerp dtq-max-concurrent-global)
                       (min pool-cap dtq-max-concurrent-global)
                     pool-cap)))
    (min hard-cap
         (if (and (not explicit)
                  (memq (dtq-job-backend job) '(rsync rsync-remote))
                  (eq (dtq-job-op job) 'copy)
                  (> dtq-rsync-parallel-threads 1))
             (max base dtq-rsync-parallel-threads)
           base))))

(defun dtq--endpoints-available-p (job)
  "Return non-nil if JOB's machine-key and endpoints are unblocked and below cap."
  (let* ((mkey (dtq-job-machine-key job))
         (eps (dtq--job-endpoints job))
         (has-composite (and (stringp mkey)
                             (string-match-p "<->" mkey)
                             (assoc mkey dtq-machine-concurrency-alist))))
    (and (if has-composite
             (and (not (dtq--machine-auth-blocked-p mkey))
                  (< (dtq--running-count mkey) (dtq--effective-endpoint-limit mkey job)))
           t)
         (cl-every (lambda (ep)
                     (and (not (dtq--machine-auth-blocked-p ep))
                          (< (dtq--running-count ep) (dtq--effective-endpoint-limit ep job))))
                   eps))))

(defun dtq--advance-remote-fallback (job reason &optional skip-tunnel)
  "Advance `rsync-remote' JOB to `tunnel' or demote to `tramp-worker'.
When SKIP-TUNNEL is non-nil, demote directly to `tramp-worker'."
  (if (and (not skip-tunnel)
           (eq (dtq-job-remote-stage job) 'direct)
           (dtq--rsync-remote-tunnel-eligible-p job))
      (progn
        (setf (dtq-job-remote-stage job) 'tunnel
              (dtq-job-state job) 'queued
              (dtq-job-last-error job)
              (format "%s; trying SSH reverse tunnel" reason))
        (message "[DTQ] %s: direct host-to-host rsync failed; trying SSH reverse tunnel"
                 (dtq-job-id job)))
    (setf (dtq-job-fallback-count job) (1+ (dtq-job-fallback-count job))
          (dtq-job-backend job) 'tramp-worker
          (dtq-job-state job) 'queued
          (dtq-job-last-probe-at job) (float-time)
          (dtq-job-last-error job)
          (format "%s; falling back to TRAMP worker" reason))
    (message "[DTQ] %s: remote rsync failed; falling back to TRAMP worker"
             (dtq-job-id job))))

(defun dtq--schedule ()
  "Start queued jobs respecting global, per-machine, and auth-isolation caps."
  (let ((requeue-pass nil))
    (dolist (job dtq--jobs)
      (when (and (eq (dtq-job-state job) 'queued)
                 (dtq--pool-available-p job))
        (when (and (dtq--endpoints-available-p job)
                   (not (dtq--busy-path-p job)))
          (condition-case err
              (progn
                ;; N-R1 & M-R5: apply deferred promotion inside error boundary before reserving slot.
                (dtq--apply-pending-promotion job)
                ;; R-01 & R-02: capture resuming state and bump attempt generation before probe/launch.
                (setf (dtq-job-resuming job)
                      (or (dtq-job-attempted job) (> (dtq-job-retries job) 0))
                      (dtq-job-setup-generation job)
                      (1+ (dtq-job-setup-generation job))
                      (dtq-job-state job) 'running
                      (dtq-job-attempted job) t)
                ;; If previously demoted to tramp-worker, probe asynchronously without blocking UI
                (when (and (eq (dtq-job-backend job) 'tramp-worker)
                           (memq (dtq-job-preferred-backend job) '(rsync rsync-remote rclone))
                           (<= (dtq-job-fallback-count job) 1)
                           (>= (- (float-time) (dtq-job-last-probe-at job))
                               dtq-promotion-probe-interval))
                  (dtq--probe-promote-async job))
                (dtq--start-job job))
            ((error quit)
             (unless (dtq-job-process job)
               (when-let* ((script (dtq-job-worker-script job)))
                 (when (file-exists-p script) (delete-file script))
                 (setf (dtq-job-worker-script job) nil))
               (cond
                ((and (not (eq (car err) 'quit))
                      (eq (dtq-job-backend job) 'blitcp)
                      (eq (dtq-job-op job) 'copy)
                      (eq (dtq-job-state job) 'running))
                 (setf (dtq-job-backend job) 'rsync
                       (dtq-job-state job) 'queued
                       (dtq-job-last-error job)
                       (format "blitcp launch error (%s); falling back to rsync"
                               (error-message-string err)))
                 (setq requeue-pass t))
                ((and (not (eq (car err) 'quit))
                      (eq (dtq-job-backend job) 'rsync-remote)
                      (eq (dtq-job-op job) 'copy)
                      (eq (dtq-job-state job) 'running))
                 (dtq--advance-remote-fallback
                  job
                  (format "Remote rsync launch error: %s" (error-message-string err))
                  t)
                 (setq requeue-pass t))
                ((eq (dtq-job-state job) 'running)
                 (setf (dtq-job-state job) 'failed
                       (dtq-job-last-error job) (error-message-string err))))
               ;; M-01: save failure after a launch error must never strand sibling jobs.
               (condition-case save-err
                   (dtq-save-state)
                 (error (message "[DTQ] Launch error save failed for %s: %s"
                                 (dtq-job-id job) (error-message-string save-err)))))
             (when (eq (car err) 'quit) (signal 'quit nil)))))))
    (when requeue-pass
      (dtq--schedule)))
  (dtq--update-mode-line)
  (dtq--refresh-ui))

;;; Execution & Sentinel Lifecycle

(defun dtq--push-undo-batch (items)
  "Push trashed ITEMS batch onto `dtq--undo-stack' and sync `my/trash-undo-stack'."
  (when (and items (> dtq-undo-max-entries 0))
    (push items dtq--undo-stack)
    (when (> (length dtq--undo-stack) dtq-undo-max-entries)
      (setcdr (nthcdr (1- dtq-undo-max-entries) dtq--undo-stack) nil))
    (when (boundp 'my/trash-undo-stack)
      (push items my/trash-undo-stack)
      (when (> (length my/trash-undo-stack) dtq-undo-max-entries)
        (setcdr (nthcdr (1- dtq-undo-max-entries) my/trash-undo-stack) nil)))))

(defcustom dtq-auto-revert-remote-dired t
  "When non-nil, asynchronously revert affected remote TRAMP Dired buffers on idle."
  :type 'boolean
  :group 'dired-transfer-queue)

(defvar dtq--pending-revert-dirs nil
  "Deduplicated list of Dired directories queued for async idle revert.")

(defvar dtq--revert-timer nil
  "Coalescing idle timer flushing `dtq--pending-revert-dirs' asynchronously.")

(defun dtq--normalize-dir-key (dir)
  "Normalize local or TRAMP DIR string without performing remote I/O."
  (when (and (stringp dir) (not (string-empty-p dir)))
    (file-name-as-directory
     (if (dtq--tramp-p dir) dir (expand-file-name dir)))))

(defun dtq--affected-dirs-for-job (job)
  "Return affected local and TRAMP dir keys for JOB without sync remote I/O."
  (let ((dirs nil))
    (dolist (p (dtq-job-sources job))
      (when (stringp p)
        (when-let* ((d (file-name-directory (directory-file-name p))))
          (cl-pushnew (dtq--normalize-dir-key d) dirs :test #'equal))))
    (when-let* ((dst (dtq-job-dest job)))
      (when (stringp dst)
        ;; Even a local-looking mount can stall the process sentinel.
        (cl-pushnew (dtq--normalize-dir-key dst) dirs :test #'equal)
        (unless (directory-name-p dst)
          (when-let* ((parent (file-name-directory dst)))
            (cl-pushnew (dtq--normalize-dir-key parent) dirs :test #'equal)))))
    (delq nil dirs)))

(defun dtq--flush-pending-reverts ()
  "Asynchronously revert open local and TRAMP Dired buffers on idle."
  (setq dtq--revert-timer nil)
  (let ((dirs dtq--pending-revert-dirs)
        (deferred nil))
    (setq dtq--pending-revert-dirs nil)
    (when dirs
      (dolist (buf (buffer-list))
        (when (buffer-live-p buf)
          (with-current-buffer buf
            (when (and (derived-mode-p 'dired-mode) default-directory)
              (let* ((remote (dtq--tramp-p default-directory))
                     (root (dtq--normalize-dir-key default-directory))
                     (key (if (member root dirs) root
                            (cl-find-if (lambda (dir) (assoc dir dired-subdir-alist))
                                        dirs))))
                (when (and key
                           (or (not remote) dtq-auto-revert-remote-dired))
                  (when (eq (while-no-input
                              (condition-case err
                                  (revert-buffer nil t t)
                                (error (message "[DTQ] Revert %s: %s" key
                                                (error-message-string err))))
                              nil)
                            t)
                    (cl-pushnew key deferred :test #'equal))))))))
      (when deferred
        (dolist (d deferred)
          (cl-pushnew d dtq--pending-revert-dirs :test #'equal))
        (dtq--schedule-pending-reverts)))))

(defun dtq--schedule-pending-reverts ()
  "Schedule coalesced non-blocking idle revert of affected Dired buffers."
  (unless (timerp dtq--revert-timer)
    (setq dtq--revert-timer
          (run-with-idle-timer 0.3 nil #'dtq--flush-pending-reverts))))

(defun dtq--revert-affected-dired-buffers (job)
  "Queue open local and TRAMP Dired buffers touched by JOB for async idle revert."
  (dolist (d (dtq--affected-dirs-for-job job))
    (cl-pushnew d dtq--pending-revert-dirs :test #'equal))
  (when dtq--pending-revert-dirs
    (dtq--schedule-pending-reverts)))

(defun dtq--handle-job-exit (job exit-code err-text)
  "Transition JOB state after process termination with EXIT-CODE and ERR-TEXT."
  (when-let* ((ws (dtq-job-worker-script job)))
    (ignore-errors (when (file-exists-p ws) (delete-file ws)))
    (setf (dtq-job-worker-script job) nil))
  (setf (dtq-job-process job) nil
        (dtq-job-pid job) nil
        (dtq-job-updated-at job) (float-time))
  (when (eq (dtq-job-op job) 'trash)
    (dtq--push-undo-batch (reverse (dtq-job-trashed-items job))))
  (cond
   ((eq (dtq-job-state job) 'cancelled)
    nil)
   ((zerop exit-code)
    (setf (dtq-job-state job) 'done
          (dtq-job-progress-pct job) 100
          (dtq-job-eta job) "0:00:00"
          (dtq-job-last-error job) nil)
    (dtq--revert-affected-dired-buffers job)
    (message "[DTQ] Completed %s (%s %s)"
             (dtq-job-id job) (dtq-job-op job) (or (dtq-job-dest job) (dtq-job-machine-key job))))
   ((not (eq (dtq-job-op job) 'copy))
    (setf (dtq-job-state job) 'failed
          (dtq-job-last-error job)
          (format "Check partial results before retry (exit %d): %s" exit-code err-text)))
   ;; Local blitcp failure -> fall back automatically to rsync (except disk full)
   ((eq (dtq-job-backend job) 'blitcp)
    (let ((err (string-trim (or err-text ""))))
      (if (or (eq (dtq-job-error-class job) 'filesystem)
              (string-match-p
               "No space left on device\\|Disk quota exceeded\\|Read-only file system"
               err))
          (setf (dtq-job-state job) 'failed
                (dtq-job-last-error job)
                (format "Destination filesystem error (exit %d): %s" exit-code err))
        (setf (dtq-job-backend job) 'rsync
              (dtq-job-fallback-count job) (1+ (dtq-job-fallback-count job))
              (dtq-job-state job) 'queued
              (dtq-job-last-error job)
              (format "blitcp failed (exit %d); falling back to rsync" exit-code))
        (message "[DTQ] %s: blitcp failed (exit %d); falling back to rsync"
                 (dtq-job-id job) exit-code))))
   ;; Remote-to-remote SSH rsync failure -> classify and cascade direct -> tunnel -> tramp-worker
   ((eq (dtq-job-backend job) 'rsync-remote)
    (let ((err (string-trim (or err-text "")))
          (eclass (dtq-job-error-class job)))
      (cond
       ;; Fatal destination filesystem errors should stop rather than cascade blindly.
       ((or (eq eclass 'filesystem)
            (string-match-p
             "No space left on device\\|Disk quota exceeded\\|Read-only file system"
             err))
        (setf (dtq-job-state job) 'failed
              (dtq-job-last-error job)
              (format "Destination filesystem error (exit %d): %s" exit-code err)))
       ;; Missing remote rsync or unsupported option -> skip tunnel, demote directly to tramp-worker.
       ((or (eq eclass 'unsupported)
            (= exit-code 127)
            (string-match-p
             "command not found\\|unrecognized option\\|unknown option"
             err))
        (dtq--advance-remote-fallback
         job
         (format "Remote rsync (%s) unsupported/unavailable (exit %d)"
                 (or (dtq-job-remote-stage job) 'direct) exit-code)
         t))
       (t
        (dtq--advance-remote-fallback
         job
         (format "Remote rsync (%s) failed (exit %d)"
                 (or (dtq-job-remote-stage job) 'direct) exit-code)
         nil)))))
   ;; Auth or hop/rsync mismatch on remote job -> rescue with TRAMP worker (capped), else AUTH_REQUIRED
   ((and (dtq--tramp-alive-or-usable-p job) (dtq--auth-error-p exit-code err-text))
    (dtq-rclone-clear-env-cache)
    (if (and (memq (dtq-job-backend job) '(rsync rclone))
             (< (dtq-job-fallback-count job) 2))
        (progn
          (setf (dtq-job-fallback-count job) (1+ (dtq-job-fallback-count job))
                (dtq-job-backend job) 'tramp-worker
                (dtq-job-state job) 'queued
                (dtq-job-last-probe-at job) (float-time)
                (dtq-job-last-error job)
                (format "Fast backend fallback to TRAMP worker (exit %d)" exit-code))
          (message "[DTQ] %s: falling back to TRAMP worker (will promote back when %s recovers)"
                   (dtq-job-id job) (dtq-job-preferred-backend job)))
      (setf (dtq-job-state job) 'auth-required
            (dtq-job-last-error job)
            (format "Auth required (exit %d): %s" exit-code (string-trim (or err-text ""))))
      (message "[DTQ] AUTH REQUIRED for %s (%s). Press 'a' in %s to re-auth & resume."
               (dtq-job-id job) (dtq-job-machine-key job) dtq-buffer-name)))
   ;; Transient network failure -> retry with backoff, then RESUMABLE
   ((dtq--transient-network-error-p exit-code err-text)
    (when (timerp (dtq-job-retry-timer job))
      (cancel-timer (dtq-job-retry-timer job))
      (setf (dtq-job-retry-timer job) nil))
    (if (< (dtq-job-retries job) (dtq-job-max-retries job))
        (let* ((next-try (1+ (dtq-job-retries job)))
               (delay (* dtq-retry-base-delay (expt 2 (1- next-try)))))
          (setf (dtq-job-retries job) next-try
                (dtq-job-state job) 'resumable
                (dtq-job-last-error job)
                (format "Network interrupted (exit %d), retry %d/%d in %ds"
                        exit-code next-try (dtq-job-max-retries job) delay))
          (setf (dtq-job-retry-timer job)
                (run-at-time delay nil
                             (lambda (jid)
                               (when-let* ((j (dtq--find-job jid)))
                                 (setf (dtq-job-retry-timer j) nil)
                                 (when (eq (dtq-job-state j) 'resumable)
                                   (setf (dtq-job-state j) 'queued)
                                   (dtq--schedule))))
                             (dtq-job-id job))))
      (setf (dtq-job-state job) 'resumable
            (dtq-job-last-error job)
            (format "Retries exhausted (exit %d) — partial preserved, press 'r' to resume" exit-code))
      (setf (dtq-job-retry-exhausted job) t)
      (message "[DTQ] %s paused as RESUMABLE after %d retries (partial preserved)."
               (dtq-job-id job) (dtq-job-max-retries job))))
   ;; Other non-zero failure -> failed (except partial rsync exit codes handled above)
   (t
    (setf (dtq-job-state job) 'failed
          (dtq-job-last-error job)
          (format "Exited %d: %s" exit-code (string-trim (or err-text ""))))))
  (dtq--checkpoint-and-schedule))

(defun dtq--checkpoint-and-schedule ()
  "Report checkpoint errors without stranding the queue after a slot frees."
  (condition-case err
      (dtq-save-state)
    (error (message "[DTQ] Checkpoint failed: %s" (error-message-string err))))
  (dtq--schedule))

(defun dtq--schedule-save-state ()
  "Coalesce non-critical checkpoint saves off the process-filter hot path."
  ;; M-01 & M-07: avoid synchronous disk writes inside process filters; report errors explicitly.
  (if noninteractive
      (condition-case err
          (dtq-save-state)
        (error (message "[DTQ] Deferred state save failed: %s" (error-message-string err))))
    (unless (timerp dtq--save-timer)
      (setq dtq--save-timer
            (run-with-idle-timer
             0.5 nil
             (lambda ()
               (setq dtq--save-timer nil)
               (condition-case err
                   (dtq-save-state)
                 (error (message "[DTQ] Deferred state save failed: %s"
                                 (error-message-string err))))))))))

(defun dtq--schedule-ui-refresh ()
  "Throttle mode-line, echo-area, and queue buffer refreshes without freezing."
  (unless (timerp dtq--ui-refresh-timer)
    (setq dtq--ui-refresh-timer
          (run-at-time 0.25 nil
                       (lambda ()
                         (setq dtq--ui-refresh-timer nil)
                         (while-no-input
                           (dtq--update-mode-line)
                           (dtq--update-echo-area)
                           (dtq--refresh-ui)))))))

(defun dtq--append-log-bounded (buf chunk)
  "Append CHUNK to log BUF, truncating oldest text above `dtq-log-max-bytes'."
  (when (buffer-live-p buf)
    (with-current-buffer buf
      (goto-char (point-max))
      (insert chunk)
      (when (> (buffer-size) dtq-log-max-bytes)
        (delete-region (point-min) (- (point-max) (/ dtq-log-max-bytes 2)))))))

(defun dtq--prepare-rclone (job callback)
  "Prepare JOB off the command loop; call CALLBACK with environment and error."
  (let ((base-env process-environment)
        (program dtq-rclone-program)
        (prefix dtq-rclone-pass-prefix)
        (entry dtq-rclone-config-pass-entry))
    (make-thread
     (lambda ()
       (let* ((default-directory temporary-file-directory)
              (process-environment base-env)
              (dtq-rclone-program program)
              (dtq-rclone-pass-prefix prefix)
              (dtq-rclone-config-pass-entry entry)
              (result (condition-case err
                          (cons t (dtq--process-environment-for-job job))
                        ((error quit) (cons nil err)))))
         (run-at-time 0 nil callback (and (car result) (cdr result))
                      (unless (car result) (cdr result)))))
     "dtq-rclone-setup")))

(defun dtq--start-job (job)
  "Prepare the subprocess environment for JOB."
  (if (eq (dtq-job-backend job) 'rclone)
      (let ((generation (cl-incf (dtq-job-setup-generation job))))
        (dtq--prepare-rclone
         job
         (lambda (env failure)
           (when (and (= generation (dtq-job-setup-generation job))
                      (memq job dtq--jobs) (eq (dtq-job-state job) 'running)
                      (not (dtq-job-process job)))
             (condition-case err
                 (if failure (signal (car failure) (cdr failure))
                   (dtq--launch-job job env))
               ((error quit)
                (setf (dtq-job-state job) 'failed
                      (dtq-job-last-error job) (error-message-string err))
                (dtq-save-state)
                (dtq--schedule)))))))
    (dtq--launch-job job (dtq--process-environment-for-job job))))

(defun dtq--launch-job (job environment)
  "Launch JOB with prepared ENVIRONMENT."
  (setf (dtq-job-trashed-items job) nil
        (dtq-job-partial-line job) ""
        (dtq-job-error-class job) nil)
  (let* ((cmd (dtq--build-command job))
         (log-name (format " *dtq-log-%s*" (dtq-job-id job)))
         (log-buf (get-buffer-create log-name))
         ;; The visible log also contains commands and previous attempts.
         (attempt-tail "")
         (process-environment environment))
    ;; Credential helpers can yield to timers and interactive cancellation.
    (unless (and (eq (dtq-job-state job) 'running)
                 (not (dtq-job-process job)))
      (user-error "Transfer no longer awaiting launch"))
    (dtq--append-log-bounded
     log-buf
     (format "\n=== [%s] %s (%s) ===\n$ %s\n"
             (format-time-string "%F %T")
             (dtq-job-id job)
             (dtq-job-backend job)
             (if (eq (dtq-job-backend job) 'tramp-worker)
                 (format "%s -Q --batch -l <0600-worker-script>" (car cmd))
               (mapconcat #'shell-quote-argument cmd " "))))
    (condition-case err
        (let ((proc (make-process
                     :name (format "dtq-%s" (dtq-job-id job))
                     :buffer log-buf
                     :command cmd
                     :connection-type 'pipe
                     :noquery t
                     :filter
                     (lambda (p chunk)
                       (setq attempt-tail (concat attempt-tail chunk))
                       (when (> (length attempt-tail) 600)
                         (setq attempt-tail (substring attempt-tail -600)))
                       (dtq--append-log-bounded (process-buffer p) chunk)
                       (dtq--ingest-output job chunk nil)
                       (dtq--schedule-ui-refresh))
                     :sentinel
                     (lambda (p _event)
                       (when (and (eq p (dtq-job-process job))
                                  (memq (process-status p) '(exit signal)))
                         (condition-case err
                             (dtq--ingest-output job "" t)
                           (error
                            (message "[DTQ] Final output for %s: %s"
                                     (dtq-job-id job) (error-message-string err))))
                         (dtq--handle-job-exit job (process-exit-status p)
                                               attempt-tail))))))
          (setf (dtq-job-process job) proc
                (dtq-job-pid job) (process-id proc)
                (dtq-job-log-buffer job) log-name
                (dtq-job-state job) 'running
                (dtq-job-session-id job) dtq--session-id
                (dtq-job-updated-at job) (float-time))
          (dtq-save-state))
      (error
       (if (dtq-job-process job)
           (message "[DTQ] Running but not persisted: %s" (error-message-string err))
         (signal (car err) (cdr err)))))))

;;; Crash-Safe Atomic Persistence & Restart Recovery

(defun dtq--pid-alive-p (pid)
  "Return non-nil if OS process PID is currently alive."
  (and (integerp pid)
       (> pid 0)
       (zerop (call-process "kill" nil nil nil "-0" (number-to-string pid)))))

(defun dtq--serialize-job (job)
  "Convert JOB into a pure Elisp plist safe for `prin1' persistence."
  (list :id (dtq-job-id job)
        :op (dtq-job-op job)
        :sources (dtq-job-sources job)
        :dest (dtq-job-dest job)
        :machine-key (dtq-job-machine-key job)
        :backend (dtq-job-backend job)
        :preferred-backend (dtq-job-preferred-backend job)
        :remote-stage (dtq-job-remote-stage job)
        :dest-is-dir (dtq-job-dest-is-dir job)
        :state (dtq-job-state job)
        :conflict-policy (dtq-job-conflict-policy job)
        :verify-checksum (dtq-job-verify-checksum job)
        :compress (dtq-job-compress job)
        :progress-pct (dtq-job-progress-pct job)
        :speed (dtq-job-speed job)
        :eta (dtq-job-eta job)
        :bytes-done (dtq-job-bytes-done job)
        :trashed-items (dtq-job-trashed-items job)
        :fallback-count (dtq-job-fallback-count job)
        :retries (dtq-job-retries job)
        :retry-exhausted (dtq-job-retry-exhausted job)
        :max-retries (dtq-job-max-retries job)
        :last-error (dtq-job-last-error job)
        :pid (dtq-job-pid job)
        :created-at (dtq-job-created-at job)
        :updated-at (dtq-job-updated-at job)
        :session-id (dtq-job-session-id job)
        :undo-batch (dtq-job-undo-batch job)))

(defun dtq--deserialize-job (plist)
  "Reconstruct a `dtq-job' from persisted PLIST."
  (unless (and (stringp (plist-get plist :id))
               (memq (plist-get plist :state)
                     '(queued running paused resumable auth-required failed done cancelled))
               (let ((pid (plist-get plist :pid)))
                 (or (null pid) (and (integerp pid) (> pid 0))))
               (memq (plist-get plist :conflict-policy) '(overwrite update skip backup))
               (memq (plist-get plist :op) '(copy move delete trash undo))
               (consp (plist-get plist :sources))
               (cl-every #'stringp (plist-get plist :sources))
               (or (stringp (plist-get plist :dest))
                   (and (null (plist-get plist :dest))
                        (memq (plist-get plist :op) '(delete trash undo)))))
    (error "Invalid saved transfer"))
  (dtq-job--create
   :id (plist-get plist :id)
   :attempted t
   :op (or (plist-get plist :op) 'copy)
   :sources (plist-get plist :sources)
   :dest (plist-get plist :dest)
   :machine-key (or (plist-get plist :machine-key) "local")
   :backend (or (plist-get plist :backend) 'rsync)
   :preferred-backend (or (plist-get plist :preferred-backend) (plist-get plist :backend) 'rsync)
   :remote-stage (let ((st (plist-get plist :remote-stage)))
                   (when (memq st '(same-host direct tunnel)) st))
   :dest-is-dir (let ((di (plist-get plist :dest-is-dir)))
                  (when (memq di '(dir file)) di))
   :state (plist-get plist :state)
   :conflict-policy (plist-get plist :conflict-policy)
   :verify-checksum (plist-get plist :verify-checksum)
   :compress (if (plist-member plist :compress) (plist-get plist :compress) 'auto)
   :progress-pct (or (plist-get plist :progress-pct) 0)
   :speed (or (plist-get plist :speed) "")
   :eta (or (plist-get plist :eta) "")
   :bytes-done (or (plist-get plist :bytes-done) "")
   :trashed-items (plist-get plist :trashed-items)
   :fallback-count (or (plist-get plist :fallback-count) 0)
   :retries (or (plist-get plist :retries) 0)
   :retry-exhausted (plist-get plist :retry-exhausted)
   :max-retries (or (plist-get plist :max-retries) dtq-default-max-retries)
   :last-error (plist-get plist :last-error)
   :pid (plist-get plist :pid)
   :created-at (or (plist-get plist :created-at) 0.0)
   :updated-at (or (plist-get plist :updated-at) 0.0)
   :session-id (plist-get plist :session-id)
   :undo-batch (plist-get plist :undo-batch)))

(defun dtq--start-orphan-watchdog ()
  "Monitor adopted orphan PIDs from previous sessions so slots never leak."
  (unless (timerp dtq--orphan-watchdog-timer)
    (setq dtq--orphan-watchdog-timer
          (run-at-time 5 5
                       (lambda ()
                         (let ((still-orphan nil)
                               (changed nil))
                           (dolist (job dtq--jobs)
                             (when (and (eq (dtq-job-state job) 'running)
                                        (dtq-job-pid job)
                                        (null (dtq-job-process job)))
                               (if (dtq--pid-alive-p (dtq-job-pid job))
                                   (setq still-orphan t)
                                 (setf (dtq-job-state job)
                                       (if (eq (dtq-job-op job) 'copy) 'resumable 'paused)
                                       (dtq-job-pid job) nil
                                       (dtq-job-last-error job) "Orphan exited; check partial results")
                                 (setq changed t))))
                           (unless still-orphan
                             (when (timerp dtq--orphan-watchdog-timer)
                               (cancel-timer dtq--orphan-watchdog-timer)
                               (setq dtq--orphan-watchdog-timer nil)))
                           (when changed
                             (dtq--checkpoint-and-schedule))))))))

(defun dtq-save-state ()
  "Atomically persist queue state to `dtq-state-file' with 0600 permissions."
  (when dtq-state-file
    (when (member (expand-file-name dtq-state-file) dtq--unread-state-files)
      (user-error "Reload %s successfully before saving" dtq-state-file))
    (let* ((dir (file-name-directory dtq-state-file))
           (data (list :version 1
                       :id-counter dtq--id-counter
                       :staging dtq--staging-files
                       :undo-stack dtq--undo-stack
                       :jobs (mapcar #'dtq--serialize-job dtq--jobs))))
      (make-directory dir t)
      (with-file-modes #o600
        (let ((tmp (make-temp-file (expand-file-name ".dtq-state-" dir)))
              (coding-system-for-write 'utf-8-unix))
          (unwind-protect
              (let ((print-length nil) (print-level nil) (print-quoted t)
                    (print-escape-control-characters t))
                (with-temp-file tmp
                  (insert ";; -*- mode: emacs-lisp; coding: utf-8-unix -*-\n")
                  (prin1 data (current-buffer))
                  (insert "\n"))
                (set-file-modes tmp #o600)
                (rename-file tmp dtq-state-file t))
            (when (file-exists-p tmp) (delete-file tmp))))))))

(defun dtq-load-state ()
  "Load persisted queue state from `dtq-state-file' and recover crashed jobs.
Return the number of interrupted RUNNING jobs recovered, or nil on failure."
  (when (cl-some (lambda (job)
                   (or (dtq-job-process job) (dtq-job-retry-timer job)
                       (eq (dtq-job-state job) 'running)))
                 dtq--jobs)
    (user-error "Cannot reload an active transfer queue"))
  (let ((file (and dtq-state-file (expand-file-name dtq-state-file)))
        (recovered 0)
        (has-orphan nil))
    (when (and file (not (file-exists-p file)))
      (setq dtq--unread-state-files (delete file dtq--unread-state-files)))
    (when (and dtq-state-file
               (file-exists-p dtq-state-file)
               (not (file-symlink-p dtq-state-file)))
      (condition-case err
          (let* ((data (with-temp-buffer
                         (insert-file-contents dtq-state-file)
                         (let ((read-circle nil))
                           (read (current-buffer)))))
                 (jobs (if (and (equal (plist-get data :version) 1)
                                (plist-member data :jobs)
                                (proper-list-p (plist-get data :jobs)))
                           (mapcar #'dtq--deserialize-job (plist-get data :jobs))
                         (error "Unsupported or malformed DTQ state")))
                 (ownership (make-hash-table :test #'equal)))
            ;; Never publish a partially checked queue if a PID probe fails.
            (dolist (job jobs)
              ;; Recheck legacy routes and remote stages before publishing the recovered queue.
              (when (and (memq (dtq-job-backend job) '(rsync rsync-remote blitcp rclone container))
                         (not (eq (dtq-job-backend job)
                                  (dtq--classify-backend (dtq-job-sources job)
                                                         (dtq-job-dest job)
                                                         (dtq-job-op job)
                                                         (dtq-job-conflict-policy job)))))
                (let ((fallback (if (eq (dtq-job-backend job) 'blitcp) 'rsync 'tramp-worker)))
                  (setf (dtq-job-backend job) fallback
                        (dtq-job-preferred-backend job) fallback
                        (dtq-job-remote-stage job) nil)))
              (when (eq (dtq-job-backend job) 'rsync-remote)
                (if-let* ((valid-stage (dtq--normalize-remote-stage job)))
                    (setf (dtq-job-remote-stage job) valid-stage)
                  (setf (dtq-job-backend job) 'tramp-worker
                        (dtq-job-remote-stage job) nil)))
              (let ((id (dtq-job-id job)))
                (when (gethash id ownership)
                  (error "Duplicate saved transfer ID: %s" id))
                (puthash id (if (and (dtq-job-pid job)
                                     (not (memq (dtq-job-state job) '(done cancelled)))
                                     (dtq--pid-alive-p (dtq-job-pid job)))
                                'live 'inactive)
                         ownership)))
            (setq dtq--id-counter (max dtq--id-counter (or (plist-get data :id-counter) 0))
                  dtq--staging-files (or (plist-get data :staging) nil)
                  dtq--undo-stack (or (plist-get data :undo-stack) nil)
                  dtq--jobs jobs)
            (dolist (job dtq--jobs)
              (when (or (eq (dtq-job-state job) 'running)
                        (and (dtq-job-pid job)
                             (not (memq (dtq-job-state job) '(done cancelled)))))
                (when (eq (dtq-job-op job) 'trash)
                  (dtq--push-undo-batch (reverse (dtq-job-trashed-items job)))
                  (setf (dtq-job-trashed-items job) nil))
                (setf (dtq-job-state job) 'running)
                (if (eq (gethash (dtq-job-id job) ownership) 'live)
                    (progn
                      (setq has-orphan t)
                      (setf (dtq-job-last-error job)
                            (format "Orphan transfer PID %d still running from previous session"
                                    (dtq-job-pid job))))
                  (setf (dtq-job-state job) 'resumable
                        (dtq-job-pid job) nil
                        (dtq-job-last-error job) "Interrupted by previous session exit (resumable)")
                  (setq recovered (1+ recovered)))))
            (when has-orphan
              (dtq--start-orphan-watchdog))
            (setq dtq--unread-state-files (delete file dtq--unread-state-files))
            (when (or has-orphan (> recovered 0))
              (condition-case save-error
                  (dtq-save-state)
                (error (message "[DTQ] Recovery checkpoint failed: %s"
                                (error-message-string save-error))))))
        (error
         (cl-pushnew file dtq--unread-state-files :test #'equal)
         (setq recovered nil)
         (message "[DTQ] Warning: failed to load state file %s: %s"
                  dtq-state-file (error-message-string err)))))
    (dtq--update-mode-line)
    recovered))

;;;###autoload
(defun dtq-recover-on-startup ()
  "Recover persisted transfer jobs once per Emacs session."
  (interactive)
  (when (and (not dtq--recovered-p) (dtq-load-state))
    (setq dtq--recovered-p t)
    (dolist (job dtq--jobs)
      (when (memq (dtq-job-state job) '(queued resumable))
        (setf (dtq-job-state job)
              (cond ((not (eq (dtq-job-op job) 'copy)) 'paused)
                    ((and dtq-auto-resume-on-startup
                          (not (dtq-job-retry-exhausted job))) 'queued)
                    (t 'resumable)))))
    (when dtq--jobs
      (message "[DTQ] Check recovered jobs in %s before resuming" dtq-buffer-name)
      (dtq--schedule))))

;;; Queue Public Operations

(defun dtq--check-trash-sources (files)
  "Reject the entire FILES selection if Trash cannot handle remote items."
  (when (cl-some #'dtq--tramp-p (ensure-list files))
    (user-error "Remote Trash unsupported; select local files or explicitly disable Trash")))

(defun dtq--shard-sources (sources threads)
  "Split SOURCES into up to THREADS round-robin shard lists."
  (let* ((n (max 1 (min threads (length sources))))
         (buckets (make-vector n nil))
         (i 0))
    (dolist (s sources)
      (push s (aref buckets (mod i n)))
      (setq i (1+ i)))
    (mapcar #'nreverse (append buckets nil))))

(cl-defun dtq-enqueue (op sources dest &key conflict-policy verify-checksum (compress 'auto) undo-batch no-schedule)
  "Enqueue transfer/FS job(s) for OP (`copy'/`move'/`trash'/`delete'/`undo').
Splits multi-source `rclone'/`container', mixed, or parallel rsync jobs."
  (when (eq op 'trash)
    (dtq--check-trash-sources sources))
  (let* ((src-list (if (listp sources) sources (list sources)))
         (first-backend (dtq--classify-backend src-list dest op))
         (mixed-endpoints (> (length (cl-remove-duplicates
                                      (mapcar #'dtq--endpoint-key src-list) :test #'equal))
                             1))
         (must-split (and (not (eq op 'undo)) (> (length src-list) 1)
                          (or (memq first-backend '(rclone container))
                              mixed-endpoints)))
         (parallel-shard (and (not must-split)
                              (eq op 'copy)
                              (> (length src-list) 1)
                              (> dtq-rsync-parallel-threads 1)
                              (memq first-backend '(rsync rsync-remote))
                              (and dest (directory-name-p dest))
                              ;; H-03: never parallel-shard trailing-slash dir contents into same dest
                              (not (cl-some #'directory-name-p src-list))))
         (groups (cond
                  (must-split (mapcar #'list src-list))
                  (parallel-shard (dtq--shard-sources src-list dtq-rsync-parallel-threads))
                  (t (list src-list))))
         (new-jobs nil))
    (dolist (grp groups)
      (let ((job (dtq--make-job
                  :op op
                  :sources grp
                  :dest dest
                  :conflict-policy (or conflict-policy dtq-default-conflict-policy)
                  :verify-checksum verify-checksum
                  :compress compress
                  :undo-batch undo-batch)))
        (push job new-jobs)))
    (let ((pending (append dtq--jobs (reverse new-jobs))))
      (let ((dtq--jobs pending))
        (dtq-save-state))
      (setq dtq--jobs pending))
    (unless no-schedule
      (dtq--schedule))
    (car new-jobs)))

;;;###autoload
(defun dtq-undo-last-trash ()
  "Enqueue an async restore job for the most recently trashed batch."
  (interactive)
  (let* ((saved-stack dtq--undo-stack)
         (saved-external (bound-and-true-p my/trash-undo-stack))
         (saved-jobs dtq--jobs)
         (from-dtq (consp dtq--undo-stack))
         (batch (car (or saved-stack saved-external))))
    (unless batch
      (user-error "No trashed items in DTQ undo stack"))
    (unless (cl-every (lambda (entry) (plist-get entry :file-id)) batch)
      (user-error "Missing file identity; restore manually from Trash"))
    (if from-dtq
        (pop dtq--undo-stack)
      (when (boundp 'my/trash-undo-stack) (pop my/trash-undo-stack)))
    (when (and from-dtq
               (boundp 'my/trash-undo-stack)
               (equal (car my/trash-undo-stack) batch))
      (pop my/trash-undo-stack))
    (unwind-protect
        (let* ((origs (mapcar (lambda (e) (plist-get e :orig)) batch))
               (job (dtq-enqueue 'undo origs nil :undo-batch batch)))
          (message "[DTQ] Queued Trash Undo for %d item(s) (%s)"
                   (length batch) (dtq-job-id job))
          job)
      (when (eq saved-jobs dtq--jobs)
        (setq dtq--undo-stack saved-stack)
        (when (boundp 'my/trash-undo-stack)
          (setq my/trash-undo-stack saved-external))))))

(defun dtq--check-process-owner (job)
  "Do not signal or replace JOB based on a persisted PID alone."
  (when (and (dtq-job-pid job) (not (dtq-job-process job)))
    (user-error "Cannot control unowned PID %d" (dtq-job-pid job))))

(defun dtq-pause-job (job)
  "Pause JOB (sends SIGSTOP if running, or marks paused if queued/resumable)."
  (when job
    (dtq--check-process-owner job)
    (when (timerp (dtq-job-retry-timer job))
      (cancel-timer (dtq-job-retry-timer job))
      (setf (dtq-job-retry-timer job) nil))
    (let ((proc (dtq-job-process job)))
      (when (and proc (process-live-p proc))
        (signal-process proc 'SIGSTOP)))
    (when (memq (dtq-job-state job) '(running queued resumable))
      (setf (dtq-job-state job) 'paused
            (dtq-job-updated-at job) (float-time))
      (dtq-save-state)
      (dtq--update-mode-line)
      (dtq--refresh-ui))))

(defun dtq-resume-job (job)
  "Resume JOB (sends SIGCONT if live paused process, else requeues from partial)."
  (when job
    (dtq--check-process-owner job)
    (when (timerp (dtq-job-retry-timer job))
      (cancel-timer (dtq-job-retry-timer job))
      (setf (dtq-job-retry-timer job) nil))
    (let ((proc (dtq-job-process job)))
      (cond
       ((and proc (process-live-p proc) (eq (dtq-job-state job) 'paused))
        (signal-process proc 'SIGCONT)
        (setf (dtq-job-state job) 'running
              (dtq-job-updated-at job) (float-time))
        (dtq-save-state)
        (dtq--update-mode-line)
        (dtq--refresh-ui))
       ((memq (dtq-job-state job) '(paused resumable auth-required failed))
        (setf (dtq-job-state job) 'queued
              (dtq-job-retries job) 0
              (dtq-job-retry-exhausted job) nil
              (dtq-job-last-error job) nil
              (dtq-job-updated-at job) (float-time))
        (dtq-save-state)
        (dtq--schedule))))))

;;;###autoload
(defun dtq-resume-all ()
  "Resume all paused, resumable, and auth-required jobs in the queue."
  (interactive)
  (let ((count 0))
    (dolist (job dtq--jobs)
      (when (memq (dtq-job-state job) '(paused resumable auth-required))
        (dtq-resume-job job)
        (setq count (1+ count))))
    (dtq--schedule)
    (message "[DTQ] Resumed %d job(s)." count)))

(defun dtq-cancel-job (job)
  "Cancel JOB and terminate its owned process if running."
  (when job
    (dtq--check-process-owner job)
    (when (timerp (dtq-job-retry-timer job))
      (cancel-timer (dtq-job-retry-timer job))
      (setf (dtq-job-retry-timer job) nil))
    (setf (dtq-job-state job) 'cancelled
          (dtq-job-pending-promotion job) nil
          (dtq-job-setup-generation job) (1+ (dtq-job-setup-generation job))
          (dtq-job-updated-at job) (float-time))
    (let ((proc (dtq-job-process job)))
      (when (and proc (process-live-p proc))
        (delete-process proc)))
    (when-let* ((ws (dtq-job-worker-script job)))
      (ignore-errors (when (file-exists-p ws) (delete-file ws)))
      (setf (dtq-job-worker-script job) nil))
    (setf (dtq-job-process job) nil
          (dtq-job-pid job) nil)
    (dtq-save-state)
    (dtq--schedule)))

;;; Staging Cart (Multi-directory batch copy/move)

;;;###autoload
(defun dtq-stage-add ()
  "Add marked Dired files (or file at point) to the transfer staging cart."
  (interactive)
  (let ((files (dired-get-marked-files)))
    (dolist (f files)
      (cl-pushnew f dtq--staging-files :test #'equal))
    (dtq-save-state)
    (message "[DTQ] Staged %d file(s) (total in cart: %d)"
             (length files) (length dtq--staging-files))))

;;;###autoload
(defun dtq-stage-remove ()
  "Remove marked Dired files (or file at point) from the staging cart."
  (interactive)
  (let ((files (dired-get-marked-files)))
    (dolist (f files)
      (setq dtq--staging-files (delete f dtq--staging-files)))
    (dtq-save-state)
    (message "[DTQ] Removed from cart (remaining: %d)" (length dtq--staging-files))))

;;;###autoload
(defun dtq-stage-clear ()
  "Empty the transfer staging cart."
  (interactive)
  (setq dtq--staging-files nil)
  (dtq-save-state)
  (message "[DTQ] Staging cart cleared."))

(defun dtq--dispatch-staged (op dest)
  "Commit staged OP to DEST and the empty cart in one state save."
  (unless dtq--staging-files
    (user-error "DTQ staging cart is empty"))
  (let ((target (or dest (dired-current-directory)))
        (files (reverse dtq--staging-files)))
    (let ((dtq--staging-files nil))
      (dtq-enqueue op files target :no-schedule t))
    (setq dtq--staging-files nil)
    (dtq--schedule)
    (message "[DTQ] Enqueued %d staged file(s) (%s) -> %s" (length files) op target)))

;;;###autoload
(defun dtq-stage-dispatch-copy (&optional dest)
  "Enqueue all staged files as a copy job into DEST (default: current Dired dir)."
  (interactive)
  (dtq--dispatch-staged 'copy dest))

;;;###autoload
(defun dtq-stage-dispatch-move (&optional dest)
  "Enqueue all staged files as a move job into DEST (default: current Dired dir)."
  (interactive)
  (dtq--dispatch-staged 'move dest))

;;; Dired `C`/`R` Interception & Global Minor Mode

(defun dtq--prompt-dest (op files)
  "Prompt user for destination directory/file for OP on FILES."
  (let* ((default (or (dired-dwim-target-directory) (dired-current-directory)))
         (prompt (format "[DTQ %s] %d item(s) to: "
                         (upcase (symbol-name op)) (length files))))
    (read-file-name prompt default default)))

(defun dtq--around-dired-do-copy (orig-fn &optional arg)
  "Intercept `dired-do-copy' to route copies through `dired-transfer-queue'.
Pass `C-u C-u' (prefix 16) to bypass the queue."
  (if (or (not (bound-and-true-p dired-transfer-queue-mode))
          (equal arg '(16)))
      (funcall orig-fn (unless (equal arg '(16)) arg))
    (let* ((files (dired-get-marked-files nil arg))
           (dest (dtq--prompt-dest 'copy files)))
      (dtq-enqueue 'copy files dest)
      (unless arg (dired-unmark-all-files dired-marker-char))
      (message "[DTQ] Queued copy of %d item(s) -> %s" (length files) dest))))

(defun dtq--around-dired-do-rename (orig-fn &optional arg)
  "Intercept `dired-do-rename' to queue cross-volume/remote moves.
Same-machine, same-volume local renames execute immediately via ORIG-FN."
  (if (or (not (bound-and-true-p dired-transfer-queue-mode))
          (equal arg '(16)))
      (funcall orig-fn (unless (equal arg '(16)) arg))
    (let* ((files (dired-get-marked-files nil arg))
           (dest (dtq--prompt-dest 'move files)))
      (if (dtq--should-queue-op-p 'move files dest)
          (progn
            (dtq-enqueue 'move files dest)
            (unless arg (dired-unmark-all-files dired-marker-char))
            (message "[DTQ] Queued move of %d item(s) -> %s" (length files) dest))
        ;; Delegate same-volume local rename to Dired so visiting buffers update cleanly
        (let ((target (if (file-directory-p dest)
                          (expand-file-name (file-name-nondirectory (directory-file-name (car files))) dest)
                        dest)))
          (dired-rename-file (car files) target 1)
          (dired-revert))))))

(defun dtq--queue-delete-files (files &optional marker-char keep-marks)
  "Confirm and enqueue FILES as a `trash' or permanent `delete' job.
Clear MARKER-CHAR marks after enqueue unless KEEP-MARKS is non-nil."
  (when delete-by-moving-to-trash
    (dtq--check-trash-sources files))
  (let* ((use-trash delete-by-moving-to-trash)
         (op (if use-trash 'trash 'delete))
         (verb (if use-trash "Move to Trash" "Permanently DELETE"))
         (prompt (format "[DTQ] %s %d item(s) (%s)? "
                         verb (length files)
                         (mapconcat (lambda (f) (file-name-nondirectory (directory-file-name f)))
                                    (cl-subseq files 0 (min 3 (length files)))
                                    ", "))))
    (when (yes-or-no-p prompt)
      (let ((tdir (when use-trash
                    (or (and (boundp 'trash-directory) trash-directory)
                        (when (eq system-type 'darwin) (expand-file-name "~/.Trash"))))))
        (dtq-enqueue op files tdir)
        (unless keep-marks
          (dired-unmark-all-files (or marker-char dired-marker-char)))
        (message "[DTQ] Queued %s of %d item(s)." op (length files))))))

(defun dtq--around-dired-do-delete (orig-fn &optional arg)
  "Intercept `dired-do-delete' to route Trash/Delete through DTQ.
Pass `C-u C-u' (prefix 16) to bypass the queue."
  (if (or (not (bound-and-true-p dired-transfer-queue-mode))
          (equal arg '(16)))
      (funcall orig-fn (unless (equal arg '(16)) arg))
    (dtq--queue-delete-files (dired-get-marked-files nil arg) dired-marker-char arg)))

(defun dtq--around-dired-do-flagged-delete (orig-fn &optional nomessage)
  "Intercept `dired-do-flagged-delete' (`x') to route `D'-flagged files via DTQ."
  ;; Unlike C/R/D, x does not pass the prefix as a function argument.
  (if (or (not (bound-and-true-p dired-transfer-queue-mode))
          (equal current-prefix-arg '(16)))
      (funcall orig-fn nomessage)
    (let* ((dired-marker-char dired-del-marker)
           (flagged (dired-get-marked-files nil nil nil t))
           ;; A singleton without the t sentinel is the unmarked file at point.
           (files (cond
                   ((eq (car flagged) t) (cdr flagged))
                   ((cdr flagged) flagged))))
      (if files
          (dtq--queue-delete-files files dired-del-marker)
        (unless nomessage (message "(No deletions requested)"))))))

(defun dtq--around-tramp-rclone-send-command (orig-fn vec &rest args)
  "Inject cached `gopass' `RCLONE_CONFIG_*' env vars for TRAMP `/rclone:' calls."
  (if (not (bound-and-true-p dired-transfer-queue-mode))
      (apply orig-fn vec args)
    (let* ((remote (and (tramp-file-name-p vec) (tramp-file-name-host vec)))
           (extra (append
                   (when-let* ((rc-entry (dtq--resolve-rclone-pass-entry))
                               (secret (dtq--read-pass-secret rc-entry)))
                     (list (concat "RCLONE_CONFIG_PASS=" secret)))
                   (dtq--rclone-env-for-remote remote t)))
           (process-environment (append extra process-environment)))
      (apply orig-fn vec args))))

(defun dtq--around-my-trash-undo (orig-fn &rest args)
  "Route `my/trash-undo' through DTQ when `dired-transfer-queue-mode' is active."
  (if (and (bound-and-true-p dired-transfer-queue-mode)
           (or dtq--undo-stack (and (boundp 'my/trash-undo-stack) my/trash-undo-stack)))
      (dtq-undo-last-trash)
    (apply orig-fn args)))

;;;###autoload
(define-minor-mode dired-transfer-queue-mode
  "Global mode routing Dired copies, moves, trash, delete, and undo via DTQ."
  :global t
  :group 'dired-transfer-queue
  (if dired-transfer-queue-mode
      (progn
        ;; Avoid double-intercepting with dired-async-mode
        (when (and (boundp 'dired-async-mode) dired-async-mode (fboundp 'dired-async-mode))
          (dired-async-mode -1))
        (advice-add 'dired-do-copy :around #'dtq--around-dired-do-copy)
        (advice-add 'dired-do-rename :around #'dtq--around-dired-do-rename)
        (advice-add 'dired-do-delete :around #'dtq--around-dired-do-delete)
        (advice-add 'dired-do-flagged-delete :around #'dtq--around-dired-do-flagged-delete)
        (with-eval-after-load 'init-trash
          (when (bound-and-true-p dired-transfer-queue-mode)
            (advice-add 'my/trash-undo :around #'dtq--around-my-trash-undo)))
        (when (fboundp 'my/trash-undo)
          (advice-add 'my/trash-undo :around #'dtq--around-my-trash-undo))
        (with-eval-after-load 'tramp-rclone
          (when (bound-and-true-p dired-transfer-queue-mode)
            (advice-add 'tramp-rclone-send-command :around #'dtq--around-tramp-rclone-send-command)))
        (when (fboundp 'tramp-rclone-send-command)
          (advice-add 'tramp-rclone-send-command :around #'dtq--around-tramp-rclone-send-command))
        (add-to-list 'global-mode-string '(:eval dtq-mode-line-string) t)
        (dtq-recover-on-startup))
    (advice-remove 'dired-do-copy #'dtq--around-dired-do-copy)
    (advice-remove 'dired-do-rename #'dtq--around-dired-do-rename)
    (advice-remove 'dired-do-delete #'dtq--around-dired-do-delete)
    (advice-remove 'dired-do-flagged-delete #'dtq--around-dired-do-flagged-delete)
    (advice-remove 'my/trash-undo #'dtq--around-my-trash-undo)
    (advice-remove 'tramp-rclone-send-command #'dtq--around-tramp-rclone-send-command)))

;;; Mode-line & Dedicated `*Dired Transfer Queue*` UI (Top Command Bar + Evil)

(defun dtq--progress-summary ()
  "Return plist summarizing active progress, ETA, speed, and remaining files."
  (let ((running 0) (queued 0) (resumable 0) (auth 0)
        (pct-sum 0) (rem-sum 0) (tot-sum 0)
        (eta nil) (speed nil))
    (dolist (j dtq--jobs)
      (pcase (dtq-job-state j)
        ('running
         (setq running (1+ running)
               pct-sum (+ pct-sum (dtq-job-progress-pct j)))
         (when (integerp (dtq-job-files-remaining j))
           (setq rem-sum (+ rem-sum (dtq-job-files-remaining j))))
         (when (integerp (dtq-job-files-total j))
           (setq tot-sum (+ tot-sum (dtq-job-files-total j))))
         (when (and (null eta) (not (string-empty-p (dtq-job-eta j))))
           (setq eta (dtq-job-eta j)))
         (when (and (null speed) (not (string-empty-p (dtq-job-speed j))))
           (setq speed (dtq-job-speed j))))
        ('queued
         (setq queued (1+ queued))
         (let ((n (or (dtq-job-files-remaining j) (length (dtq-job-sources j)))))
           (setq rem-sum (+ rem-sum n)
                 tot-sum (+ tot-sum (or (dtq-job-files-total j) n)))))
        ('resumable (setq resumable (1+ resumable)))
        ('auth-required (setq auth (1+ auth)))))
    (list :running running :queued queued :resumable resumable :auth auth
          :pct (if (> running 0) (/ pct-sum running) 0)
          :remaining rem-sum :total tot-sum :eta eta :speed speed)))

(defun dtq--update-echo-area ()
  "Show non-blocking progress/ETA/remaining files in echo area when idle."
  (when (and dtq-echo-area-progress
             (not noninteractive)
             (not (active-minibuffer-window))
             (not (input-pending-p)))
    (let* ((now (float-time))
           (s (dtq--progress-summary))
           (running (plist-get s :running)))
      (when (and (> running 0)
                 (>= (- now dtq--last-echo-time) dtq-echo-area-interval))
        (setq dtq--last-echo-time now)
        (let ((message-log-max nil))
          (message "[DTQ] %d%% | %s | ETA %s | remain %d/%d (run %d, q %d)"
                   (plist-get s :pct)
                   (or (plist-get s :speed) "-")
                   (or (plist-get s :eta) "--:--:--")
                   (plist-get s :remaining)
                   (plist-get s :total)
                   running
                   (plist-get s :queued)))))))

(defun dtq--update-mode-line ()
  "Refresh `dtq-mode-line-string' with live progress, ETA, and remaining count."
  (let* ((s (dtq--progress-summary))
         (running (plist-get s :running))
         (queued (plist-get s :queued))
         (resumable (plist-get s :resumable))
         (auth (plist-get s :auth)))
    (setq dtq-mode-line-string
          (cond
           ((> auth 0)
            (propertize (format " [DTQ: %d AUTH! / %d run]" auth running) 'face 'error))
           ((> running 0)
            (propertize
             (format " [DTQ: %d%% ETA %s | %d left (%dr/%dq)]"
                     (plist-get s :pct)
                     (or (plist-get s :eta) "--:--")
                     (plist-get s :remaining)
                     running queued)
             'face 'mode-line-emphasis))
           ((> queued 0)
            (propertize (format " [DTQ: %d q / %d left]" queued (plist-get s :remaining))
                        'face 'mode-line-emphasis))
           ((> resumable 0)
            (propertize (format " [DTQ: %d resumable]" resumable) 'face 'warning))
           (t ""))))
  (force-mode-line-update t))

(defun dtq-ui--job-at-point ()
  "Return the `dtq-job' at point in `*Dired Transfer Queue*'."
  (when-let* ((id (tabulated-list-get-id)))
    (dtq--find-job id)))

(defun dtq-ui-pause-at-point ()
  "Pause the job at point."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (dtq-pause-job job)
    (user-error "No transfer job at point")))

(defun dtq-ui-resume-at-point ()
  "Resume or retry the job at point."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (dtq-resume-job job)
    (user-error "No transfer job at point")))

(defun dtq-ui-reauth-at-point ()
  "Clear auth caches and asynchronously resume the job at point without blocking."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (progn
        (dtq-rclone-clear-env-cache)
        (setf (dtq-job-fallback-count job) 0)
        (dtq-resume-job job))
    (user-error "No transfer job at point")))

(defun dtq-ui-cancel-at-point ()
  "Cancel the job at point."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (dtq-cancel-job job)
    (user-error "No transfer job at point")))

(defun dtq--kill-job-log (job)
  "Kill the log buffer associated with JOB, if live."
  (when-let* ((log-name (dtq-job-log-buffer job))
              (buf (get-buffer log-name)))
    (kill-buffer buf)))

(defun dtq-ui-delete-at-point ()
  "Remove the job at point from the queue list, cancelling active/paused jobs."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (progn
        (when (memq (dtq-job-state job) '(running paused resumable))
          (dtq-cancel-job job))
        (dtq--kill-job-log job)
        (setq dtq--jobs (delq job dtq--jobs))
        (dtq-save-state)
        (dtq--schedule))
    (user-error "No transfer job at point")))

(defun dtq-ui-clear-finished ()
  "Remove all completed and cancelled jobs from the queue and kill their logs."
  (interactive)
  (dolist (job dtq--jobs)
    (when (memq (dtq-job-state job) '(done cancelled))
      (dtq--kill-job-log job)))
  (setq dtq--jobs
        (cl-remove-if (lambda (j) (memq (dtq-job-state j) '(done cancelled)))
                      dtq--jobs))
  (dtq-save-state)
  (dtq--update-mode-line)
  (dtq--refresh-ui))

(defun dtq-ui-move-up ()
  "Move the job at point up in queue priority."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point))
              (pos (cl-position job dtq--jobs)))
    (when (> pos 0)
      (cl-rotatef (nth (1- pos) dtq--jobs) (nth pos dtq--jobs))
      (dtq-save-state)
      (dtq--refresh-ui))))

(defun dtq-ui-move-down ()
  "Move the job at point down in queue priority."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point))
              (pos (cl-position job dtq--jobs)))
    (when (< pos (1- (length dtq--jobs)))
      (cl-rotatef (nth pos dtq--jobs) (nth (1+ pos) dtq--jobs))
      (dtq-save-state)
      (dtq--refresh-ui))))

(defun dtq-ui-cycle-policy-at-point ()
  "Cycle conflict policy (`overwrite'/`update'/`skip'/`backup') for job at point."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point)))
    (let* ((ring '(overwrite update skip backup))
           (next (or (cadr (memq (dtq-job-conflict-policy job) ring)) (car ring))))
      (setf (dtq-job-conflict-policy job) next)
      (dtq-save-state)
      (dtq--refresh-ui)
      (message "[DTQ] %s conflict policy -> %s" (dtq-job-id job) next))))

(defun dtq-ui-toggle-verify-at-point ()
  "Toggle checksum verification (`-c`) for job at point."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point)))
    (setf (dtq-job-verify-checksum job) (not (dtq-job-verify-checksum job)))
    (dtq-save-state)
    (dtq--refresh-ui)
    (message "[DTQ] %s verify-checksum -> %s"
             (dtq-job-id job) (if (dtq-job-verify-checksum job) "ON" "OFF"))))

(defun dtq-ui-set-parallel-threads (n)
  "Interactively set `dtq-rsync-parallel-threads' to N (1..16)."
  (interactive "nRsync parallel threads (1-16): ")
  (unless (and (integerp n) (>= n 1) (<= n 16))
    (user-error "Thread count must be an integer between 1 and 16"))
  (setq dtq-rsync-parallel-threads n)
  (dtq--schedule)
  (message "[DTQ] rsync parallel threads -> %d" n))

(defun dtq-ui-open-log-at-point ()
  "Open the transfer log buffer for the job at point."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point))
              (log-name (dtq-job-log-buffer job))
              (buf (get-buffer log-name)))
    (pop-to-buffer buf)))

(defun dtq-ui--check-detachable (job)
  "Reject replay, untracked trash operations and transfers with a worker."
  (unless (and (memq (dtq-job-op job) '(copy move))
               (not (dtq-job-attempted job))
               (memq (dtq-job-state job) '(queued paused))
               (not (dtq-job-pid job))
               (not (dtq-job-process job)))
    (user-error "Only new, never-started copies and moves can be detached")))

(defun dtq-ui-handoff-detached-at-point ()
  "Hand off an idle transfer at point to a detached `vtermrs' session."
  (interactive)
  (let ((job (or (dtq-ui--job-at-point) (user-error "No transfer job at point"))))
    (unless (fboundp 'vtermrs-detached-shell-command)
      (user-error "vtermrs-detached-shell-command is not available"))
    (dtq-ui--check-detachable job)
    ;; Cancellation unlinks the queue's script.  Give the worker its own.
    (let ((worker (copy-dtq-job job))
          dispatched
          handed-off)
      (setf (dtq-job-worker-script worker) nil)
      (unwind-protect
          (let* ((cmdline (mapconcat #'shell-quote-argument
                                     (dtq--build-command worker) " "))
                 (env (dtq--process-environment-for-job worker)))
            ;; Credential lookup can yield to the scheduler.
            (dtq-ui--check-detachable job)
            (dtq-cancel-job job)
            (let ((process-environment env))
              (setq dispatched t)
              (vtermrs-detached-shell-command cmdline))
            (setq handed-off t)
            (message "[DTQ] Handed off %s to detached vtermrs session." (dtq-job-id job)))
        (unless handed-off
          (if dispatched
              (progn
                (setf (dtq-job-last-error job)
                      "Detached launch uncertain; check the terminal before retrying")
                (dtq-save-state)
                (dtq--refresh-ui))
            (when-let* ((script (dtq-job-worker-script worker)))
              (when (file-exists-p script) (delete-file script)))))))))

;;; Transient Options Menu

(defun dtq-opt--cycle (current values)
  "Return the element after CURRENT in VALUES, wrapping around."
  (let ((tail (cdr (member current values))))
    (if tail (car tail) (car values))))

(defun dtq-opt--fmt (val)
  "Format option VAL for display in the transient menu."
  (propertize
   (cond
    ((null val) "off")
    ((eq val t) "on")
    ((symbolp val) (symbol-name val))
    ((listp val) (mapconcat #'identity val " "))
    (t (format "%s" val)))
   'face (if val 'transient-value 'transient-inactive-value)))

(defun dtq-opt-cycle-rsync-whole-file ()
  "Cycle `dtq-rsync-whole-file' across `auto', t, and nil."
  (interactive)
  (setq dtq-rsync-whole-file (dtq-opt--cycle dtq-rsync-whole-file '(auto t nil)))
  (message "[DTQ] rsync whole-file: %s" (or dtq-rsync-whole-file "off")))

(defun dtq-opt-toggle-rsync-checksum-mode ()
  "Toggle `dtq-rsync-checksum-mode' between `strict' and `fast'."
  (interactive)
  (setq dtq-rsync-checksum-mode
        (if (eq dtq-rsync-checksum-mode 'strict) 'fast 'strict))
  (message "[DTQ] rsync checksum mode: %s" dtq-rsync-checksum-mode))

(defun dtq-opt-toggle-rsync-inplace ()
  "Toggle `dtq-rsync-inplace'."
  (interactive)
  (setq dtq-rsync-inplace (not dtq-rsync-inplace))
  (message "[DTQ] rsync --inplace: %s" (if dtq-rsync-inplace "on" "off")))

(defun dtq-opt-toggle-rsync-append-verify ()
  "Toggle `dtq-rsync-use-append-verify'."
  (interactive)
  (setq dtq-rsync-use-append-verify (not dtq-rsync-use-append-verify))
  (message "[DTQ] rsync --append-verify: %s" (if dtq-rsync-use-append-verify "on" "off")))

(defun dtq-opt-cycle-rsync-compress-choice ()
  "Cycle `dtq-rsync-compress-choice' across nil, `auto', `zstd', `lz4', `zlib'."
  (interactive)
  (setq dtq-rsync-compress-choice
        (dtq-opt--cycle dtq-rsync-compress-choice '(nil auto zstd lz4 zlib)))
  (message "[DTQ] rsync --compress-choice: %s" (or dtq-rsync-compress-choice "default")))

(defun dtq-opt-set-rsync-extra-args (raw)
  "Set `dtq-rsync-extra-args' from shell-quoted string RAW (empty clears)."
  (interactive
   (list (read-string "Extra rsync args (blank to clear): "
                      (combine-and-quote-strings dtq-rsync-extra-args))))
  (let ((trimmed (string-trim (or raw ""))))
    (setq dtq-rsync-extra-args
          (if (string-empty-p trimmed)
              nil
            (split-string-shell-command trimmed)))
    (message "[DTQ] rsync extra args: %s"
             (if dtq-rsync-extra-args
                 (combine-and-quote-strings dtq-rsync-extra-args)
               "none"))))

(defun dtq-opt-set-ssh-cipher (cipher)
  "Set `dtq-ssh-cipher' to CIPHER (empty clears to SSH default)."
  (interactive
   (list (completing-read
          "SSH cipher (blank for default): "
          '("" "aes128-gcm@openssh.com" "chacha20-poly1305@openssh.com" "aes256-gcm@openssh.com")
          nil nil (or dtq-ssh-cipher ""))))
  (let ((trimmed (string-trim (or cipher ""))))
    (setq dtq-ssh-cipher (unless (string-empty-p trimmed) trimmed))
    (message "[DTQ] SSH cipher: %s" (or dtq-ssh-cipher "default"))))

(defun dtq-opt-set-compress-threshold (mbps)
  "Set `dtq-compress-bandwidth-threshold-mbps' to MBPS (>= 0; 0 disables)."
  (interactive
   (list (read-number "Compression threshold (Mbps, 0 disables): "
                      dtq-compress-bandwidth-threshold-mbps)))
  (unless (and (numberp mbps) (>= mbps 0))
    (user-error "Bandwidth threshold must be >= 0"))
  (setq dtq-compress-bandwidth-threshold-mbps (float mbps))
  (message "[DTQ] Compress bandwidth threshold: %.1f Mbps"
           dtq-compress-bandwidth-threshold-mbps))

(defun dtq-opt-toggle-compress-unknown-wan ()
  "Toggle `dtq-compress-unknown-wan'."
  (interactive)
  (setq dtq-compress-unknown-wan (not dtq-compress-unknown-wan))
  (message "[DTQ] Compress unknown WAN: %s" (if dtq-compress-unknown-wan "on" "off")))

(defun dtq-opt-cycle-prefer-blitcp ()
  "Cycle `dtq-prefer-blitcp-local' across nil, `large', and t."
  (interactive)
  (setq dtq-prefer-blitcp-local
        (dtq-opt--cycle dtq-prefer-blitcp-local '(nil large t)))
  (message "[DTQ] Prefer blitcp local: %s" (or dtq-prefer-blitcp-local "off")))

(defun dtq-opt-set-blitcp-min-size-mib (mib)
  "Set `dtq-blitcp-min-size-bytes' from MIB (>= 0)."
  (interactive
   (list (read-number "blitcp min size (MiB, for `large' mode): "
                      (/ (float dtq-blitcp-min-size-bytes) (* 1024 1024)))))
  (unless (and (numberp mib) (>= mib 0))
    (user-error "blitcp min size must be >= 0"))
  (setq dtq-blitcp-min-size-bytes (round (* mib 1024 1024)))
  (message "[DTQ] blitcp min size: %.1f MiB" (/ (float dtq-blitcp-min-size-bytes) (* 1024 1024))))

(defun dtq-opt-toggle-blitcp-verify ()
  "Toggle `dtq-blitcp-verify'."
  (interactive)
  (setq dtq-blitcp-verify (not dtq-blitcp-verify))
  (message "[DTQ] blitcp --verify: %s" (if dtq-blitcp-verify "on" "off")))

(defun dtq-opt-set-max-concurrent-local (n)
  "Set `dtq-max-concurrent-local' to positive integer N and reschedule."
  (interactive
   (list (read-number "Local pool max concurrent transfers (>= 1): "
                      dtq-max-concurrent-local)))
  (unless (and (integerp n) (>= n 1))
    (user-error "Local concurrency must be an integer >= 1"))
  (setq dtq-max-concurrent-local n)
  (dtq--schedule)
  (message "[DTQ] Local pool max concurrent transfers: %d" n))

(defun dtq-opt-set-max-concurrent-remote (n)
  "Set `dtq-max-concurrent-remote' to positive integer N and reschedule."
  (interactive
   (list (read-number "Remote pool max concurrent transfers (>= 1): "
                      dtq-max-concurrent-remote)))
  (unless (and (integerp n) (>= n 1))
    (user-error "Remote concurrency must be an integer >= 1"))
  (setq dtq-max-concurrent-remote n)
  (dtq--schedule)
  (message "[DTQ] Remote pool max concurrent transfers: %d" n))

(defun dtq-opt-set-max-concurrent-global (n)
  "Set `dtq-max-concurrent-global' to positive integer N (0 for auto/nil)."
  (interactive
   (list (read-number "Global hard cap (0 for auto = local + remote): "
                      (or dtq-max-concurrent-global 0))))
  (unless (and (integerp n) (>= n 0))
    (user-error "Global concurrency must be an integer >= 0 (0 for auto)"))
  (setq dtq-max-concurrent-global (if (zerop n) nil n))
  (dtq--schedule)
  (message "[DTQ] Global hard cap: %s"
           (if dtq-max-concurrent-global
               (format "%d" dtq-max-concurrent-global)
             "auto (local + remote)")))

(defun dtq-opt-cycle-default-conflict-policy ()
  "Cycle `dtq-default-conflict-policy' across overwrite, update, skip, backup."
  (interactive)
  (setq dtq-default-conflict-policy
        (dtq-opt--cycle dtq-default-conflict-policy '(overwrite update skip backup)))
  (message "[DTQ] Default conflict policy: %s" dtq-default-conflict-policy))

(defun dtq-opt-toggle-echo-area-progress ()
  "Toggle `dtq-echo-area-progress'."
  (interactive)
  (setq dtq-echo-area-progress (not dtq-echo-area-progress))
  (message "[DTQ] Echo-area progress: %s" (if dtq-echo-area-progress "on" "off")))

(defun dtq-opt-reset-defaults ()
  "Reset transfer invocation options to their `defcustom' default values."
  (interactive)
  (dolist (sym '(dtq-rsync-whole-file
                 dtq-rsync-checksum-mode
                 dtq-rsync-inplace
                 dtq-rsync-use-append-verify
                 dtq-rsync-compress-choice
                 dtq-rsync-parallel-threads
                 dtq-rsync-extra-args
                 dtq-ssh-cipher
                 dtq-compress-bandwidth-threshold-mbps
                 dtq-compress-unknown-wan
                 dtq-prefer-blitcp-local
                 dtq-blitcp-min-size-bytes
                 dtq-blitcp-verify
                 dtq-max-concurrent-local
                 dtq-max-concurrent-remote
                 dtq-max-concurrent-global
                 dtq-default-conflict-policy
                 dtq-echo-area-progress))
    (when-let* ((std (get sym 'standard-value)))
      (set sym (eval (car std) t))))
  (dtq--schedule)
  (message "[DTQ] Reset transfer options to defaults."))

;;;###autoload (autoload 'dired-transfer-queue-options "dired-transfer-queue" nil t)
(transient-define-prefix dired-transfer-queue-options ()
  "Configure `dired-transfer-queue' rsync, blitcp, compression, and queue options."
  [["rsync"
    ("w" dtq-opt-cycle-rsync-whole-file
     :description (lambda () (format "Whole-file (-W): %s" (dtq-opt--fmt dtq-rsync-whole-file)))
     :transient t)
    ("c" dtq-opt-toggle-rsync-checksum-mode
     :description (lambda () (format "Checksum mode:    %s" (dtq-opt--fmt dtq-rsync-checksum-mode)))
     :transient t)
    ("i" dtq-opt-toggle-rsync-inplace
     :description (lambda () (format "Inplace:          %s" (dtq-opt--fmt dtq-rsync-inplace)))
     :transient t)
    ("a" dtq-opt-toggle-rsync-append-verify
     :description (lambda () (format "Append-verify:    %s" (dtq-opt--fmt dtq-rsync-use-append-verify)))
     :transient t)
    ("z" dtq-opt-cycle-rsync-compress-choice
     :description (lambda () (format "Compress choice:  %s" (dtq-opt--fmt (or dtq-rsync-compress-choice 'default))))
     :transient t)
    ("t" dtq-ui-set-parallel-threads
     :description (lambda () (format "Parallel threads: %s" (dtq-opt--fmt dtq-rsync-parallel-threads)))
     :transient t)
    ("e" dtq-opt-set-rsync-extra-args
     :description (lambda () (format "Extra args:       %s" (dtq-opt--fmt dtq-rsync-extra-args)))
     :transient t)
    ("s" dtq-opt-set-ssh-cipher
     :description (lambda () (format "SSH cipher:       %s" (dtq-opt--fmt (or dtq-ssh-cipher 'default))))
     :transient t)]
   ["Compression & blitcp"
    ("b" dtq-opt-set-compress-threshold
     :description (lambda () (format "Compress Mbps:    %s" (dtq-opt--fmt (format "%.1f" dtq-compress-bandwidth-threshold-mbps))))
     :transient t)
    ("W" dtq-opt-toggle-compress-unknown-wan
     :description (lambda () (format "Compress WAN:     %s" (dtq-opt--fmt dtq-compress-unknown-wan)))
     :transient t)
    ("B" dtq-opt-cycle-prefer-blitcp
     :description (lambda () (format "Prefer blitcp:    %s" (dtq-opt--fmt dtq-prefer-blitcp-local)))
     :transient t)
    ("M" dtq-opt-set-blitcp-min-size-mib
     :description (lambda ()
                    (format "blitcp min MiB:   %s"
                            (dtq-opt--fmt (format "%.0f" (/ (float dtq-blitcp-min-size-bytes) (* 1024 1024))))))
     :transient t)
    ("v" dtq-opt-toggle-blitcp-verify
     :description (lambda () (format "blitcp --verify:  %s" (dtq-opt--fmt dtq-blitcp-verify)))
     :transient t)]
   ["Queue & UI"
    ("l" dtq-opt-set-max-concurrent-local
     :description (lambda () (format "Local max jobs:   %s" (dtq-opt--fmt dtq-max-concurrent-local)))
     :transient t)
    ("r" dtq-opt-set-max-concurrent-remote
     :description (lambda () (format "Remote max jobs:  %s" (dtq-opt--fmt dtq-max-concurrent-remote)))
     :transient t)
    ("g" dtq-opt-set-max-concurrent-global
     :description (lambda () (format "Global hard cap:  %s" (dtq-opt--fmt (or dtq-max-concurrent-global 'auto))))
     :transient t)
    ("P" dtq-opt-cycle-default-conflict-policy
     :description (lambda () (format "Conflict policy:  %s" (dtq-opt--fmt dtq-default-conflict-policy)))
     :transient t)
    ("E" dtq-opt-toggle-echo-area-progress
     :description (lambda () (format "Echo progress:    %s" (dtq-opt--fmt dtq-echo-area-progress)))
     :transient t)
    ("0" "Reset defaults" dtq-opt-reset-defaults :transient t)
    ("q" "Done" transient-quit-one)]])

(defalias 'dtq-options-menu #'dired-transfer-queue-options)

(defun dtq-ui--command-bar ()
  "Build the sticky top command bar string for `header-line-format'."
  (let ((items '(("p" "Pause" dtq-ui-pause-at-point)
                 ("r" "Resume" dtq-ui-resume-at-point)
                 ("R" "ResumeAll" dtq-resume-all)
                 ("a" "ReAuth" dtq-ui-reauth-at-point)
                 ("x" "Cancel" dtq-ui-cancel-at-point)
                 ("d" "Delete" dtq-ui-delete-at-point)
                 ("c" "ClearDone" dtq-ui-clear-finished)
                 ("K" "Up" dtq-ui-move-up)
                 ("J" "Down" dtq-ui-move-down)
                 ("P" "Policy" dtq-ui-cycle-policy-at-point)
                 ("V" "Verify" dtq-ui-toggle-verify-at-point)
                 ("O" "Options" dired-transfer-queue-options)
                 ("u" "UndoTrash" dtq-undo-last-trash)
                 ("D" "Detach" dtq-ui-handoff-detached-at-point)
                 ("RET" "Log" dtq-ui-open-log-at-point)
                 ("q" "Quit" quit-window))))
    (mapconcat
     (lambda (item)
       (pcase-let ((`(,key ,label ,fn) item))
         (let ((map (make-sparse-keymap)))
           (define-key map [header-line mouse-1] fn)
           (concat (propertize (format "[%s]" key) 'face 'bold 'local-map map 'mouse-face 'highlight)
                   (propertize label 'local-map map 'mouse-face 'highlight)))))
     items
     " ")))

(defun dtq--state-face (state)
  "Return display face for job STATE."
  (pcase state
    ('running       'success)
    ('queued        'shadow)
    ('paused        'warning)
    ('resumable     'warning)
    ('auth-required 'error)
    ('done          'font-lock-comment-face)
    ('failed        'error)
    ('cancelled     'shadow)
    (_              'default)))

(defun dtq--tabulated-entries ()
  "Build `tabulated-list-entries' from `dtq--jobs'."
  (mapcar
   (lambda (job)
     (let* ((st (dtq-job-state job))
            (st-str (propertize (upcase (symbol-name st)) 'face (dtq--state-face st)))
            (src-desc (if (= (length (dtq-job-sources job)) 1)
                          (file-name-nondirectory (directory-file-name (car (dtq-job-sources job))))
                        (format "%d items" (length (dtq-job-sources job)))))
            (prog (format "%3d%%" (dtq-job-progress-pct job)))
            (remain (cond
                     ((eq st 'done) "0")
                     ((and (integerp (dtq-job-files-remaining job))
                           (integerp (dtq-job-files-total job)))
                      (format "%d/%d" (dtq-job-files-remaining job) (dtq-job-files-total job)))
                     ((integerp (dtq-job-files-remaining job))
                      (format "%d" (dtq-job-files-remaining job)))
                     (t "-")))
            (speed-eta (string-trim (format "%s %s" (dtq-job-speed job) (dtq-job-eta job))))
            (backend-str (concat (symbol-name (dtq-job-backend job))
                                 (if (dtq-job-verify-checksum job) "[V]" "")))
            (dest-label (pcase (dtq-job-op job)
                          ('delete "[PERMANENT DELETE]")
                          ('trash  (or (dtq-job-dest job) "[TRASH]"))
                          ('undo   "[RESTORE FROM TRASH]")
                          (_       (or (dtq-job-dest job) "-"))))
            (route (format "%s -> %s%s"
                           src-desc
                           dest-label
                           (if (dtq-job-last-error job)
                               (format "  (%s)" (dtq-job-last-error job))
                             ""))))
       (list (dtq-job-id job)
             (vector (dtq-job-id job)
                     st-str
                     (symbol-name (dtq-job-op job))
                     backend-str
                     (dtq-job-machine-key job)
                     prog
                     remain
                     (if (string-empty-p speed-eta) "-" speed-eta)
                     route))))
   dtq--jobs))

(defun dtq--refresh-ui ()
  "Refresh `*Dired Transfer Queue*' buffer if live."
  (interactive)
  (when-let* ((buf (get-buffer dtq-buffer-name)))
    (when (buffer-live-p buf)
      (with-current-buffer buf
        (when (derived-mode-p 'dtq-queue-mode)
          (let ((inhibit-read-only t)
                (cur-id (tabulated-list-get-id)))
            (setq tabulated-list-entries (dtq--tabulated-entries))
            (tabulated-list-print t)
            (when cur-id
              (goto-char (point-min))
              (while (and (not (eobp)) (not (equal (tabulated-list-get-id) cur-id)))
                (forward-line 1)))))))))

(defvar dtq-queue-mode-map
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "p") #'dtq-ui-pause-at-point)
    (define-key map (kbd "r") #'dtq-ui-resume-at-point)
    (define-key map (kbd "R") #'dtq-resume-all)
    (define-key map (kbd "a") #'dtq-ui-reauth-at-point)
    (define-key map (kbd "x") #'dtq-ui-cancel-at-point)
    (define-key map (kbd "d") #'dtq-ui-delete-at-point)
    (define-key map (kbd "c") #'dtq-ui-clear-finished)
    (define-key map (kbd "K") #'dtq-ui-move-up)
    (define-key map (kbd "J") #'dtq-ui-move-down)
    (define-key map (kbd "P") #'dtq-ui-cycle-policy-at-point)
    (define-key map (kbd "V") #'dtq-ui-toggle-verify-at-point)
    (define-key map (kbd "t") #'dtq-ui-set-parallel-threads)
    (define-key map (kbd "O") #'dired-transfer-queue-options)
    (define-key map (kbd "u") #'dtq-undo-last-trash)
    (define-key map (kbd "D") #'dtq-ui-handoff-detached-at-point)
    (define-key map (kbd "RET") #'dtq-ui-open-log-at-point)
    (define-key map (kbd "o") #'dtq-ui-open-log-at-point)
    (define-key map (kbd "g") #'dtq--refresh-ui)
    (define-key map (kbd "q") #'quit-window)
    map)
  "Keymap for `dtq-queue-mode'.")

(defun dtq--setup-evil-keys ()
  "Configure Evil normal/motion state keybindings for `dtq-queue-mode'."
  (when (fboundp 'evil-set-initial-state)
    (evil-set-initial-state 'dtq-queue-mode 'normal))
  (when (fboundp 'evil-define-key*)
    (evil-define-key* '(normal motion) dtq-queue-mode-map
      (kbd "p") #'dtq-ui-pause-at-point
      (kbd "r") #'dtq-ui-resume-at-point
      (kbd "R") #'dtq-resume-all
      (kbd "a") #'dtq-ui-reauth-at-point
      (kbd "x") #'dtq-ui-cancel-at-point
      (kbd "d") #'dtq-ui-delete-at-point
      (kbd "c") #'dtq-ui-clear-finished
      (kbd "K") #'dtq-ui-move-up
      (kbd "J") #'dtq-ui-move-down
      (kbd "P") #'dtq-ui-cycle-policy-at-point
      (kbd "V") #'dtq-ui-toggle-verify-at-point
      (kbd "t") #'dtq-ui-set-parallel-threads
      (kbd "O") #'dired-transfer-queue-options
      (kbd "u") #'dtq-undo-last-trash
      (kbd "D") #'dtq-ui-handoff-detached-at-point
      (kbd "RET") #'dtq-ui-open-log-at-point
      (kbd "o") #'dtq-ui-open-log-at-point
      (kbd "gr") #'dtq--refresh-ui
      (kbd "q") #'quit-window)))

(define-derived-mode dtq-queue-mode tabulated-list-mode "DTQ"
  "Major mode for managing the TeraCopy-style Dired Transfer Queue."
  (setq tabulated-list-format
        [("ID" 9 t)
         ("State" 14 t)
         ("Op" 6 t)
         ("Backend" 15 t)
         ("Machine" 18 t)
         ("Prog" 5 nil)
         ("Remain" 9 nil)
         ("Speed / ETA" 20 nil)
         ("Transfer" 0 nil)])
  (setq tabulated-list-padding 2)
  (setq tabulated-list-use-header-line nil)
  (tabulated-list-init-header)
  ;; Set sticky top command bar AFTER `tabulated-list-init-header' so it is never overwritten.
  (setq header-line-format (concat " " (dtq-ui--command-bar)))
  (when (fboundp 'evil-normalize-keymaps)
    (evil-normalize-keymaps)))

(with-eval-after-load 'evil
  (dtq--setup-evil-keys))
(when (featurep 'evil)
  (dtq--setup-evil-keys))

;;;###autoload
(defun dired-transfer-queue-open ()
  "Open the dedicated `*Dired Transfer Queue*' manager buffer."
  (interactive)
  (let ((buf (get-buffer-create dtq-buffer-name)))
    (with-current-buffer buf
      (unless (derived-mode-p 'dtq-queue-mode)
        (dtq-queue-mode))
      (dtq--refresh-ui))
    (pop-to-buffer buf)))

(provide 'dired-transfer-queue)
;;; dired-transfer-queue.el ends here
