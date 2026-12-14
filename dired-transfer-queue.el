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

(defcustom dtq-max-concurrent-global 4
  "Maximum total number of transfer jobs running concurrently across all machines."
  :type 'integer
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

(defcustom dtq-rsync-program "rsync"
  "Path or executable name for rsync."
  :type 'string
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

(defcustom dtq-auto-resume-on-startup nil
  "When non-nil, automatically requeue recovered RESUMABLE jobs on Emacs startup."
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
  (backend 'rsync :type symbol)            ; 'rsync | 'rclone | 'container | 'tramp-worker
  (preferred-backend 'rsync :type symbol)  ; original fast backend for promotion
  (state 'queued :type symbol)             ; 'queued | 'running | 'paused | 'auth-required | 'resumable | 'done | 'failed | 'cancelled
  (conflict-policy 'overwrite :type symbol)
  (verify-checksum nil :type boolean)
  (compress 'auto)                         ; 'auto | t | nil
  (progress-pct 0 :type integer)
  (speed "" :type string)
  (eta "" :type string)
  (bytes-done "" :type string)
  (retries 0 :type integer)
  (max-retries 3 :type integer)
  (last-error nil :type (or null string))
  (pid nil :type (or null integer))
  (process nil)                            ; live process object (never persisted)
  (retry-timer nil)                        ; backoff timer (never persisted)
  (log-buffer nil :type (or null string))
  (created-at 0.0 :type number)
  (updated-at 0.0 :type number)
  (last-saved-pct 0 :type integer)
  (last-probe-at 0.0 :type number)
  (session-id nil :type (or null string))
  (undo-batch nil :type list)
  (trashed-items nil :type list))

;;; Internal State

(defvar dtq--jobs nil
  "Ordered list of `dtq-job' structs in the transfer queue.")

(defvar dtq--id-counter 0
  "Monotonic counter for generating unique job IDs.")

(defvar dtq--staging-files nil
  "List of staged source files collected across Dired buffers.")

(defcustom dtq-undo-max-entries 100
  "Maximum number of trashed batches persisted in `dtq--undo-stack'."
  :type 'integer
  :group 'dired-transfer-queue)

(defvar dtq--undo-stack nil
  "Crash-persisted stack of trashed batches for queued Undo.")

(defvar dtq--session-id
  (format "%d-%d" (emacs-pid) (floor (float-time)))
  "Unique identifier for the current Emacs session.")

(defvar dtq--rsync-supports-info-progress2 'unknown
  "Cached boolean indicating whether local rsync supports `--info=progress2'.")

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
    (let ((hops (ignore-errors (tramp-compute-multi-hops vec))))
      (or hops (list vec)))))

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

(defun dtq--classify-backend (sources dest &optional op)
  "Choose the initial transfer backend symbol for SOURCES -> DEST and OP."
  (if (memq op '(trash delete undo))
      'tramp-worker
    (let* ((src (car sources))
           (s-vec (dtq--dissect src))
           (d-vec (dtq--dissect dest))
           (remote-vec (or d-vec s-vec)))
      (cond
       ;; Local to local -> rsync (resumable, progress, checksum skip)
       ((and (null s-vec) (null d-vec))
        'rsync)
       ;; Both remote -> check if rclone-to-rclone, else tramp-worker
       ((and s-vec d-vec)
        (if (and (dtq--rclone-method-p (tramp-file-name-method s-vec))
                 (dtq--rclone-method-p (tramp-file-name-method d-vec)))
            'rclone
          'tramp-worker))
       ;; Single remote side (upload or download)
       (remote-vec
        (let* ((hops (dtq--compute-hops remote-vec))
               (methods (mapcar #'tramp-file-name-method hops)))
          (cond
           ;; All hops are SSH-family (single or multi-hop)
           ((cl-every #'dtq--ssh-method-p methods)
            'rsync)
           ;; Single-hop rclone
           ((and (= (length methods) 1) (dtq--rclone-method-p (car methods)))
            'rclone)
           ;; Single-hop container (docker/podman/incus/lxd)
           ((and (= (length methods) 1) (dtq--container-method-p (car methods)))
            'container)
           ;; Anything else (sudo, smb, ftp, ssh|sudo, ssh|docker, custom) -> TRAMP worker
           (t
            'tramp-worker))))))))

(defun dtq--should-compress-p (job)
  "Return non-nil if rsync compression should be enabled for JOB."
  (let ((pref (dtq-job-compress job))
        (mkey (dtq-job-machine-key job))
        (same (dtq--same-machine-p (car (dtq-job-sources job)) (dtq-job-dest job))))
    (cond
     ((null pref) nil)
     ((cl-some (lambda (h) (or (equal h mkey) (string-match-p (regexp-quote h) mkey)))
               dtq-no-compress-hosts)
      nil)
     ((eq pref t) t)
     ;; 'auto: disabled on same-machine, enabled on cross-machine / multi-hop
     (t (not same)))))

(defun dtq--make-job (&rest args)
  "Construct a `dtq-job' from plist ARGS with derived routing fields."
  (let* ((op (or (plist-get args :op) 'copy))
         (sources (plist-get args :sources))
         (dest (plist-get args :dest))
         (backend (or (plist-get args :backend)
                      (dtq--classify-backend sources dest op)))
         (preferred (or (plist-get args :preferred-backend) backend))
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
     :state (or (plist-get args :state) 'queued)
     :conflict-policy (or (plist-get args :conflict-policy) dtq-default-conflict-policy)
     :verify-checksum (plist-get args :verify-checksum)
     :compress (if (plist-member args :compress) (plist-get args :compress) 'auto)
     :max-retries (or (plist-get args :max-retries) dtq-default-max-retries)
     :undo-batch (plist-get args :undo-batch)
     :created-at now
     :updated-at now
     :session-id dtq--session-id)))

;;; Auth Bridge (auth-source-pass inside Emacs + gopass->pass SSH_ASKPASS outside)

(defun dtq--askpass-script-path ()
  "Return path to the 0700 SSH_ASKPASS helper script."
  (expand-file-name "cache/dtq-askpass.sh" user-emacs-directory))

(defun dtq--ensure-askpass-script ()
  "Create or verify the 0700 gopass->pass SSH_ASKPASS helper script."
  (let ((path (dtq--askpass-script-path)))
    (unless (file-exists-p path)
      (make-directory (file-name-directory path) t)
      (with-temp-file path
        (insert "#!/bin/sh\n"
                "# Auto-generated by dired-transfer-queue.el (gopass -> pass fallback)\n"
                "set -eu\n"
                "ENTRY=\"${DTQ_PASS_ENTRY:-}\"\n"
                "[ -n \"$ENTRY\" ] || exit 1\n"
                "if command -v gopass >/dev/null 2>&1; then\n"
                "  exec gopass show -o \"$ENTRY\" 2>/dev/null || true\n"
                "fi\n"
                "if command -v pass >/dev/null 2>&1; then\n"
                "  pass show \"$ENTRY\" 2>/dev/null | head -n 1\n"
                "  exit 0\n"
                "fi\n"
                "exit 1\n"))
      (set-file-modes path #o700))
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
                   (when (file-exists-p (expand-file-name (concat cand ".gpg") store-dir))
                     cand))
                 candidates)))))

(defun dtq--read-pass-secret (entry)
  "Read first-line secret for ENTRY via `gopass' first, falling back to `pass'."
  (when (and (stringp entry) (not (string-empty-p entry)))
    (let ((out
           (cond
            ((executable-find "gopass")
             (with-output-to-string
               (with-current-buffer standard-output
                 (ignore-errors (call-process "gopass" nil t nil "show" "-o" entry)))))
            ((executable-find "pass")
             (car (split-string
                   (with-output-to-string
                     (with-current-buffer standard-output
                       (ignore-errors (call-process "pass" nil t nil "show" entry))))
                   "\n" t))))))
      (when (and (stringp out) (not (string-empty-p (string-trim out))))
        (string-trim-right out "\r?\n")))))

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
  (when (and (stringp entry) (not (string-empty-p entry)))
    (let ((out
           (cond
            ((executable-find "gopass")
             (with-output-to-string
               (with-current-buffer standard-output
                 (ignore-errors (call-process "gopass" nil t nil "show" "-n" entry)))))
            ((executable-find "pass")
             (with-output-to-string
               (with-current-buffer standard-output
                 (ignore-errors (call-process "pass" nil t nil "show" entry))))))))
      (when (and (stringp out) (not (string-empty-p (string-trim out))))
        out))))

(defun dtq--rclone-obscure (plain)
  "Obscure PLAIN password via `rclone obscure -' over stdin (never CLI argv)."
  (if (and (stringp plain) (executable-find dtq-rclone-program))
      (with-temp-buffer
        (insert plain)
        (if (zerop (call-process-region (point-min) (point-max)
                                        dtq-rclone-program t t nil "obscure" "-"))
            (string-trim (buffer-string))
          plain))
    plain))

(defun dtq--rclone-env-for-remote (remote)
  "Project `gopass'/`pass' entry `rclone/<REMOTE>' to `RCLONE_CONFIG_*' env vars.
Reads fresh on each invocation so password rotations take effect immediately."
  (when (and (stringp remote) (not (string-empty-p remote)))
    (let* ((entry (concat dtq-rclone-pass-prefix remote))
           (text (dtq--read-pass-full entry))
           (norm-remote (upcase (replace-regexp-in-string "[^[:alnum:]]" "_" remote)))
           (vars nil))
      (when text
        (dolist (line (split-string text "\n" t))
          (when (string-match "\\`\\([[:alnum:]_-]+\\):[ \t]*\\(.*\\)\\'" line)
            (let* ((raw-key (downcase (match-string 1 line)))
                   (val (string-trim (match-string 2 line)))
                   (norm-key (upcase (replace-regexp-in-string "[^[:alnum:]]" "_" raw-key))))
              (unless (string-empty-p val)
                (when (equal raw-key "pass")
                  (setq val (dtq--rclone-obscure val)))
                (push (format "RCLONE_CONFIG_%s_%s=%s" norm-remote norm-key val) vars))))))
      (nreverse vars))))

(defun dtq--rclone-remotes-in-job (job)
  "Return deduplicated list of rclone remote names referenced by JOB."
  (let ((remotes nil))
    (dolist (p (cons (dtq-job-dest job) (dtq-job-sources job)))
      (when-let* ((vec (dtq--dissect p)))
        (when (dtq--rclone-method-p (tramp-file-name-method vec))
          (cl-pushnew (tramp-file-name-host vec) remotes :test #'equal))))
    (nreverse remotes)))

(defun dtq--process-environment-for-job (job)
  "Build `process-environment' for JOB with SSH_ASKPASS or rclone gopass env."
  (let* ((remote-vec (or (dtq--dissect (dtq-job-dest job))
                         (dtq--dissect (car (dtq-job-sources job)))))
         (entry (dtq--resolve-pass-entry remote-vec))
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

(defun dtq--format-ssh-hop (vec)
  "Format a TRAMP VEC as an SSH jump/target string (user@host:port)."
  (let ((user (tramp-file-name-user vec))
        (host (tramp-file-name-host vec))
        (port (tramp-file-name-port vec)))
    (concat (if (and user (not (string-empty-p user))) (concat user "@") "")
            host
            (if (and port (not (string-empty-p port))) (concat ":" port) ""))))

(defun dtq--format-rsync-endpoint (path)
  "Convert local or TRAMP SSH PATH into an rsync endpoint string."
  (if-let* ((vec (dtq--dissect path)))
      (let ((user (tramp-file-name-user vec))
            (host (tramp-file-name-host vec))
            (localname (tramp-file-name-localname vec)))
        (format "%s%s:%s"
                (if (and user (not (string-empty-p user))) (concat user "@") "")
                host
                localname))
    (expand-file-name path)))

(defun dtq--build-ssh-transport (vec)
  "Build the `ssh ...' transport string for `rsync -e' from TRAMP VEC."
  (let* ((hops (dtq--compute-hops vec))
         (target (car (last hops)))
         (proxies (butlast hops))
         (port (tramp-file-name-port target))
         (parts (list "ssh"
                      "-o" (format "ServerAliveInterval=%d" dtq-ssh-server-alive-interval)
                      "-o" (format "ServerAliveCountMax=%d" dtq-ssh-server-alive-count-max)
                      "-o" "ConnectTimeout=20")))
    (when (and port (not (string-empty-p port)))
      (setq parts (append parts (list "-p" port))))
    (when proxies
      (setq parts (append parts
                          (list "-J" (mapconcat #'dtq--format-ssh-hop proxies ",")))))
    (mapconcat #'identity parts " ")))

(defun dtq--build-rsync-command (job)
  "Build argv list for Tier 1 `rsync' execution of JOB."
  (let* ((args (list dtq-rsync-program
                     "-a"
                     "--partial"
                     "--partial-dir=.rsync-partial"
                     "--human-readable"))
         (remote-vec (or (dtq--dissect (dtq-job-dest job))
                         (dtq--dissect (car (dtq-job-sources job))))))
    (if (dtq--rsync-supports-info-progress2-p)
        (setq args (append args '("--append-verify" "--info=progress2")))
      (setq args (append args '("--progress"))))
    (when (dtq--should-compress-p job)
      (setq args (append args (list "-z" (concat "--skip-compress=" dtq-skip-compress-extensions)))))
    (pcase (dtq-job-conflict-policy job)
      ('update (setq args (append args '("-u"))))
      ('skip   (setq args (append args '("--ignore-existing"))))
      ('backup (setq args (append args '("-b")))))
    (when (dtq-job-verify-checksum job)
      (setq args (append args '("-c"))))
    (when (eq (dtq-job-op job) 'move)
      (setq args (append args '("--remove-source-files"))))
    (when remote-vec
      (setq args (append args (list "-e" (dtq--build-ssh-transport remote-vec)))))
    (append args
            (mapcar #'dtq--format-rsync-endpoint (dtq-job-sources job))
            (list (dtq--format-rsync-endpoint (dtq-job-dest job))))))

(defun dtq--format-rclone-endpoint (path)
  "Convert local or `/rclone:remote:/path' PATH into an rclone endpoint."
  (if-let* ((vec (dtq--dissect path)))
      (format "%s:%s"
              (tramp-file-name-host vec)
              (string-remove-prefix "/" (tramp-file-name-localname vec)))
    (expand-file-name path)))

(defun dtq--build-rclone-command (job)
  "Build argv list for Tier 2 `rclone' execution of JOB."
  (let* ((subcmd (if (eq (dtq-job-op job) 'move) "move" "copy"))
         (args (list dtq-rclone-program subcmd "--progress" "--stats=1s")))
    (pcase (dtq-job-conflict-policy job)
      ('update (setq args (append args '("--update"))))
      ('skip   (setq args (append args '("--ignore-existing")))))
    (when (dtq-job-verify-checksum job)
      (setq args (append args '("--checksum"))))
    (append args
            (list (dtq--format-rclone-endpoint (car (dtq-job-sources job)))
                  (dtq--format-rclone-endpoint (dtq-job-dest job))))))

(defun dtq--build-container-command (job)
  "Build argv list for container (`docker'/`podman'/`incus'/`lxd') JOB."
  (let* ((src (car (dtq-job-sources job)))
         (dst (dtq-job-dest job))
         (s-vec (dtq--dissect src))
         (d-vec (dtq--dissect dst))
         (vec (or d-vec s-vec))
         (method (tramp-file-name-method vec))
         (ctr (tramp-file-name-host vec)))
    (pcase method
      ((or "docker" "podman")
       (list method "cp"
             (if s-vec (format "%s:%s" ctr (tramp-file-name-localname s-vec)) (expand-file-name src))
             (if d-vec (format "%s:%s" ctr (tramp-file-name-localname d-vec)) (expand-file-name dst))))
      ((or "incus" "lxd")
       (let ((bin (if (equal method "lxd") "lxc" "incus")))
         (if d-vec
             (list bin "file" "push" "-r" (expand-file-name src)
                   (format "%s%s" ctr (tramp-file-name-localname d-vec)))
           (list bin "file" "pull" "-r"
                 (format "%s%s" ctr (tramp-file-name-localname s-vec))
                 (expand-file-name dst))))))))

(defun dtq--build-tramp-worker-command (job)
  "Build argv list for Tier 3 async TRAMP worker (`emacs -Q --batch') for JOB.
Serializes current Emacs TRAMP proxy/connection tables and `auth-source-pass'
so Emacs-only connections not exposed in `~/.ssh/config' still work."
  (let* ((tramp-rpc-dir (when-let* ((lib (locate-library "tramp-rpc")))
                          (file-name-directory lib)))
         (payload
          `(progn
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
                    (dest ,(dtq-job-dest job))
                    (op ',(dtq-job-op job))
                    (policy ',(dtq-job-conflict-policy job))
                    (undo-batch ',(dtq-job-undo-batch job))
                    (tdir ,(or (and (eq (dtq-job-op job) 'trash) (dtq-job-dest job))
                               (and (boundp 'trash-directory) trash-directory)
                               (when (eq system-type 'darwin) (expand-file-name "~/.Trash"))))
                    (total (max 1 (if (eq op 'undo) (length undo-batch) (length sources))))
                    (idx 0))
               (pcase op
                 ('trash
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
                           (before (when (and files-dir (file-directory-p files-dir))
                                     (directory-files files-dir t "\\`[^.]" t))))
                      (when (and files-dir (not (file-directory-p files-dir)))
                        (make-directory files-dir t))
                      (if (file-directory-p orig)
                          (delete-directory orig t t)
                        (delete-file orig t))
                      (when (and files-dir (file-directory-p files-dir))
                        (let* ((after (directory-files files-dir t "\\`[^.]" t))
                               (added (cl-set-difference after before :test #'string=))
                               (trashed (or (car added)
                                            (let ((direct (expand-file-name
                                                           (file-name-nondirectory orig)
                                                           files-dir)))
                                              (when (file-exists-p direct) direct)))))
                          (when trashed
                            (princ (format "[DTQ-TRASH-RECORD %S]\n"
                                           (list :orig orig :trash trashed :info nil))))))
                      (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total))))))
                 ('delete
                  (setq delete-by-moving-to-trash nil)
                  (dolist (src sources)
                    (setq idx (1+ idx))
                    (when (file-exists-p src)
                      (if (file-directory-p src)
                          (delete-directory src t nil)
                        (delete-file src nil)))
                    (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total)))))
                 ('undo
                  (setq delete-by-moving-to-trash nil)
                  (dolist (entry undo-batch)
                    (setq idx (1+ idx))
                    (let* ((orig (plist-get entry :orig))
                           (trashed (plist-get entry :trash))
                           (info (plist-get entry :info))
                           (parent (file-name-directory orig)))
                      (when (and trashed (file-exists-p trashed))
                        (when (and parent (not (file-directory-p parent)))
                          (make-directory parent t))
                        (rename-file trashed orig t)
                        (when (and info (file-exists-p info))
                          (ignore-errors (delete-file info)))))
                    (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total)))))
                 (_
                  (dolist (src sources)
                    (setq idx (1+ idx))
                    (let* ((target (if (file-directory-p dest)
                                       (expand-file-name (file-name-nondirectory (directory-file-name src)) dest)
                                     dest))
                           (ok-if-exists (not (eq policy 'skip))))
                      (unless (and (eq policy 'skip) (file-exists-p target))
                        (if (file-directory-p src)
                            (progn
                              (copy-directory src target t t t)
                              (when (eq op 'move) (delete-directory src t)))
                          (if (eq op 'move)
                              (rename-file src target ok-if-exists)
                            (copy-file src target ok-if-exists t t t))))
                      (princ (format "[DTQ-PROGRESS %d%%]\n" (/ (* idx 100) total))))))))))
         (emacs-bin (expand-file-name invocation-name invocation-directory)))
    (list emacs-bin "-Q" "--batch" "--eval" (prin1-to-string payload))))

(defun dtq--build-command (job)
  "Build command argv list for JOB according to its active backend."
  (pcase (dtq-job-backend job)
    ('rsync        (dtq--build-rsync-command job))
    ('rclone       (dtq--build-rclone-command job))
    ('container    (dtq--build-container-command job))
    ('tramp-worker (dtq--build-tramp-worker-command job))
    (_             (dtq--build-tramp-worker-command job))))

;;; Progress Parsing & Error Classification

(defun dtq--parse-progress-line (job text)
  "Update JOB progress and trash records from subprocess output TEXT."
  (let ((pos 0))
    (while (string-match "\\[DTQ-TRASH-RECORD \\((.*?)\\)\\]" text pos)
      (setq pos (match-end 0))
      (when-let* ((rec (ignore-errors (car (read-from-string (match-string 1 text))))))
        (push rec (dtq-job-trashed-items job)))))
  (cond
   ;; rsync --info=progress2: "  1,234,567  42%  123.45MB/s    0:01:23"
   ((string-match "\\([0-9.,]+[KMGTP]?B?\\)[ \t]+\\([0-9]+\\)%[ \t]+\\([^ \t]+/s\\)[ \t]+\\([0-9]+:[0-9]+:[0-9]+\\)" text)
    (setf (dtq-job-bytes-done job) (match-string 1 text)
          (dtq-job-progress-pct job) (string-to-number (match-string 2 text))
          (dtq-job-speed job) (match-string 3 text)
          (dtq-job-eta job) (match-string 4 text)))
   ;; TRAMP worker or generic percentage: "[DTQ-PROGRESS 50%]" or "42%"
   ((string-match "\\[DTQ-PROGRESS \\([0-9]+\\)%\\]" text)
    (setf (dtq-job-progress-pct job) (string-to-number (match-string 1 text))))
   ;; rclone: "Transferred: ... 45%, 20.5 MiB/s, ETA 2m10s"
   ((string-match "\\([0-9]+\\)%,[ \t]*\\([^,]+/s\\),[ \t]*ETA[ \t]*\\([^ \t\n]+\\)" text)
    (setf (dtq-job-progress-pct job) (string-to-number (match-string 1 text))
          (dtq-job-speed job) (match-string 2 text)
          (dtq-job-eta job) (match-string 3 text))))
  (setf (dtq-job-updated-at job) (float-time))
  ;; Checkpoint to disk every >=5% progress for crash recovery
  (when (>= (abs (- (dtq-job-progress-pct job) (dtq-job-last-saved-pct job))) 5)
    (setf (dtq-job-last-saved-pct job) (dtq-job-progress-pct job))
    (dtq-save-state)))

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

(defun dtq--fast-backend-ready-p (job)
  "Probe whether JOB's `preferred-backend' (`rsync'/`rclone') is reachable again."
  (pcase (dtq-job-preferred-backend job)
    ('rsync
     (when (executable-find dtq-rsync-program)
       (if-let* ((vec (or (dtq--dissect (dtq-job-dest job))
                          (dtq--dissect (car (dtq-job-sources job))))))
           (let* ((ssh-parts (split-string (dtq--build-ssh-transport vec)))
                  (target (dtq--format-ssh-hop vec))
                  (process-environment (dtq--process-environment-for-job job)))
             (zerop (apply #'call-process (car ssh-parts) nil nil nil
                           (append (cdr ssh-parts) (list "-o" "BatchMode=yes" target "command -v rsync")))))
         t)))
    ('rclone
     (and (executable-find dtq-rclone-program)
          (if-let* ((vec (or (dtq--dissect (dtq-job-dest job))
                             (dtq--dissect (car (dtq-job-sources job))))))
              (zerop (call-process dtq-rclone-program nil nil nil
                                   "lsd" (format "%s:" (tramp-file-name-host vec)) "--max-depth" "1"))
            nil)))
    (_ nil)))

(defun dtq--maybe-promote-backend (job)
  "Probe and promote a `tramp-worker' fallback JOB back to `preferred-backend'."
  (when (and (eq (dtq-job-backend job) 'tramp-worker)
             (memq (dtq-job-preferred-backend job) '(rsync rclone)))
    (setf (dtq-job-last-probe-at job) (float-time))
    (when (dtq--fast-backend-ready-p job)
      (setf (dtq-job-backend job) (dtq-job-preferred-backend job))
      (dtq-save-state)
      t)))

;;; Per-Machine Concurrency Scheduler

(defun dtq--machine-limit (machine-key)
  "Return configured max concurrency for MACHINE-KEY."
  (or (cdr (assoc machine-key dtq-machine-concurrency-alist))
      (cdr (cl-find-if (lambda (entry)
                         (and (not (equal (car entry) "*"))
                              (string-match-p (regexp-quote (car entry)) machine-key)))
                       dtq-machine-concurrency-alist))
      (cdr (assoc "*" dtq-machine-concurrency-alist))
      1))

(defun dtq--machine-auth-blocked-p (machine-key)
  "Return non-nil if MACHINE-KEY has any job blocked in `auth-required'."
  (cl-some (lambda (j)
             (and (equal (dtq-job-machine-key j) machine-key)
                  (eq (dtq-job-state j) 'auth-required)))
           dtq--jobs))

(defun dtq--running-count (&optional machine-key)
  "Return count of currently running jobs (globally, or for MACHINE-KEY)."
  (cl-count-if (lambda (j)
                 (and (eq (dtq-job-state j) 'running)
                      (or (null machine-key)
                          (equal (dtq-job-machine-key j) machine-key))))
               dtq--jobs))

(defun dtq--schedule ()
  "Start queued jobs respecting global, per-machine, and auth-isolation caps."
  (dolist (job dtq--jobs)
    (when (and (eq (dtq-job-state job) 'queued)
               (< (dtq--running-count) dtq-max-concurrent-global))
      (let ((mkey (dtq-job-machine-key job)))
        (when (and (not (dtq--machine-auth-blocked-p mkey))
                   (< (dtq--running-count mkey) (dtq--machine-limit mkey)))
          ;; If previously demoted to tramp-worker, try promoting back to fast backend
          (when (and (eq (dtq-job-backend job) 'tramp-worker)
                     (memq (dtq-job-preferred-backend job) '(rsync rclone))
                     (>= (- (float-time) (dtq-job-last-probe-at job))
                         dtq-promotion-probe-interval))
            (ignore-errors (dtq--maybe-promote-backend job)))
          (dtq--start-job job)))))
  (dtq--update-mode-line)
  (dtq--refresh-ui))

;;; Execution & Sentinel Lifecycle

(defun dtq--push-undo-batch (items)
  "Push trashed ITEMS batch onto `dtq--undo-stack' and sync `my/trash-undo-stack'."
  (when items
    (push items dtq--undo-stack)
    (when (> (length dtq--undo-stack) dtq-undo-max-entries)
      (setcdr (nthcdr (1- dtq-undo-max-entries) dtq--undo-stack) nil))
    (when (boundp 'my/trash-undo-stack)
      (push items my/trash-undo-stack))))

(defun dtq--revert-affected-dired-buffers (job)
  "Revert open Dired buffers visiting directories touched by JOB."
  (let ((dirs (delq nil
                    (append
                     (mapcar (lambda (p) (unless (dtq--tramp-p p) (file-name-directory p)))
                             (dtq-job-sources job))
                     (when (and (dtq-job-dest job) (not (dtq--tramp-p (dtq-job-dest job))))
                       (list (if (file-directory-p (dtq-job-dest job))
                                 (dtq-job-dest job)
                               (file-name-directory (dtq-job-dest job)))))))))
    (when dirs
      (let ((norm (mapcar (lambda (d) (file-name-as-directory (expand-file-name d))) dirs)))
        (dolist (buf (buffer-list))
          (when (buffer-live-p buf)
            (with-current-buffer buf
              (when (and (derived-mode-p 'dired-mode)
                         default-directory
                         (not (dtq--tramp-p default-directory))
                         (member (file-name-as-directory (expand-file-name default-directory)) norm))
                (ignore-errors (revert-buffer nil t t))))))))))

(defun dtq--handle-job-exit (job exit-code err-text)
  "Transition JOB state after process termination with EXIT-CODE and ERR-TEXT."
  (setf (dtq-job-process job) nil
        (dtq-job-pid job) nil
        (dtq-job-updated-at job) (float-time))
  (cond
   ((eq (dtq-job-state job) 'cancelled)
    nil)
   ((zerop exit-code)
    (setf (dtq-job-state job) 'done
          (dtq-job-progress-pct job) 100
          (dtq-job-eta job) "0:00:00"
          (dtq-job-last-error job) nil)
    (when (and (eq (dtq-job-op job) 'trash) (dtq-job-trashed-items job))
      (dtq--push-undo-batch (nreverse (dtq-job-trashed-items job))))
    (dtq--revert-affected-dired-buffers job)
    (message "[DTQ] Completed %s (%s %s)"
             (dtq-job-id job) (dtq-job-op job) (or (dtq-job-dest job) (dtq-job-machine-key job))))
   ;; Auth or hop/rsync mismatch on fast backend -> rescue with TRAMP worker first, else AUTH_REQUIRED
   ((dtq--auth-error-p exit-code err-text)
    (if (and (memq (dtq-job-backend job) '(rsync rclone))
             (dtq--tramp-alive-or-usable-p job))
        (progn
          (setf (dtq-job-backend job) 'tramp-worker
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
      (message "[DTQ] %s paused as RESUMABLE after %d retries (partial preserved)."
               (dtq-job-id job) (dtq-job-max-retries job))))
   ;; Other non-zero failure -> still resumable if rsync partial exists, else failed
   (t
    (setf (dtq-job-state job) (if (eq (dtq-job-backend job) 'rsync) 'resumable 'failed)
          (dtq-job-last-error job)
          (format "Exited %d: %s" exit-code (string-trim (or err-text ""))))))
  (dtq-save-state)
  (dtq--schedule))

(defun dtq--start-job (job)
  "Launch the subprocess for JOB."
  (let* ((cmd (dtq--build-command job))
         (log-name (format " *dtq-log-%s*" (dtq-job-id job)))
         (log-buf (get-buffer-create log-name))
         (process-environment (dtq--process-environment-for-job job)))
    (with-current-buffer log-buf
      (goto-char (point-max))
      (insert (format "\n=== [%s] %s (%s) ===\n$ %s\n"
                      (format-time-string "%F %T")
                      (dtq-job-id job)
                      (dtq-job-backend job)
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
                       (when (buffer-live-p (process-buffer p))
                         (with-current-buffer (process-buffer p)
                           (goto-char (point-max))
                           (insert chunk)))
                       (dtq--parse-progress-line job chunk)
                       (dtq--update-mode-line)
                       (dtq--refresh-ui))
                     :sentinel
                     (lambda (p _event)
                       (when (memq (process-status p) '(exit signal))
                         (let* ((code (process-exit-status p))
                                (tail (when (buffer-live-p (process-buffer p))
                                        (with-current-buffer (process-buffer p)
                                          (buffer-substring-no-properties
                                           (max (point-min) (- (point-max) 600))
                                           (point-max))))))
                           (dtq--handle-job-exit job code tail)))))))
          (setf (dtq-job-process job) proc
                (dtq-job-pid job) (process-id proc)
                (dtq-job-log-buffer job) log-name
                (dtq-job-state job) 'running
                (dtq-job-session-id job) dtq--session-id
                (dtq-job-updated-at job) (float-time))
          (dtq-save-state))
      (error
       (dtq--handle-job-exit job 127 (error-message-string err))))))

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
        :state (dtq-job-state job)
        :conflict-policy (dtq-job-conflict-policy job)
        :verify-checksum (dtq-job-verify-checksum job)
        :compress (dtq-job-compress job)
        :progress-pct (dtq-job-progress-pct job)
        :speed (dtq-job-speed job)
        :eta (dtq-job-eta job)
        :bytes-done (dtq-job-bytes-done job)
        :retries (dtq-job-retries job)
        :max-retries (dtq-job-max-retries job)
        :last-error (dtq-job-last-error job)
        :pid (dtq-job-pid job)
        :created-at (dtq-job-created-at job)
        :updated-at (dtq-job-updated-at job)
        :session-id (dtq-job-session-id job)
        :undo-batch (dtq-job-undo-batch job)))

(defun dtq--deserialize-job (plist)
  "Reconstruct a `dtq-job' from persisted PLIST."
  (dtq-job--create
   :id (plist-get plist :id)
   :op (or (plist-get plist :op) 'copy)
   :sources (plist-get plist :sources)
   :dest (plist-get plist :dest)
   :machine-key (or (plist-get plist :machine-key) "local")
   :backend (or (plist-get plist :backend) 'rsync)
   :preferred-backend (or (plist-get plist :preferred-backend) (plist-get plist :backend) 'rsync)
   :state (or (plist-get plist :state) 'queued)
   :conflict-policy (or (plist-get plist :conflict-policy) dtq-default-conflict-policy)
   :verify-checksum (plist-get plist :verify-checksum)
   :compress (if (plist-member plist :compress) (plist-get plist :compress) 'auto)
   :progress-pct (or (plist-get plist :progress-pct) 0)
   :speed (or (plist-get plist :speed) "")
   :eta (or (plist-get plist :eta) "")
   :bytes-done (or (plist-get plist :bytes-done) "")
   :retries (or (plist-get plist :retries) 0)
   :max-retries (or (plist-get plist :max-retries) dtq-default-max-retries)
   :last-error (plist-get plist :last-error)
   :pid (plist-get plist :pid)
   :created-at (or (plist-get plist :created-at) 0.0)
   :updated-at (or (plist-get plist :updated-at) 0.0)
   :session-id (plist-get plist :session-id)
   :undo-batch (plist-get plist :undo-batch)))

(defun dtq-save-state ()
  "Atomically persist queue state to `dtq-state-file' with 0600 permissions."
  (when dtq-state-file
    (let* ((dir (file-name-directory dtq-state-file))
           (tmp (format "%s.tmp.%d" dtq-state-file (emacs-pid)))
           (data (list :version 1
                       :id-counter dtq--id-counter
                       :staging dtq--staging-files
                       :undo-stack dtq--undo-stack
                       :jobs (mapcar #'dtq--serialize-job dtq--jobs))))
      (make-directory dir t)
      (let ((coding-system-for-write 'utf-8-unix))
        (with-temp-file tmp
          (insert ";; -*- mode: emacs-lisp; coding: utf-8-unix -*-\n")
          (prin1 data (current-buffer))
          (insert "\n")))
      (ignore-errors (set-file-modes tmp #o600))
      (rename-file tmp dtq-state-file t))))

(defun dtq-load-state ()
  "Load persisted queue state from `dtq-state-file' and recover crashed jobs.
Returns the number of interrupted RUNNING jobs recovered as RESUMABLE."
  (let ((recovered 0))
    (when (and dtq-state-file (file-exists-p dtq-state-file))
      (condition-case err
          (let* ((data (with-temp-buffer
                         (insert-file-contents dtq-state-file)
                         (read (current-buffer))))
                 (jobs (mapcar #'dtq--deserialize-job (plist-get data :jobs))))
            (setq dtq--id-counter (max dtq--id-counter (or (plist-get data :id-counter) 0))
                  dtq--staging-files (or (plist-get data :staging) nil)
                  dtq--undo-stack (or (plist-get data :undo-stack) nil)
                  dtq--jobs jobs)
            (dolist (job dtq--jobs)
              (when (and (eq (dtq-job-state job) 'running)
                         (not (equal (dtq-job-session-id job) dtq--session-id)))
                (if (dtq--pid-alive-p (dtq-job-pid job))
                    (setf (dtq-job-last-error job)
                          (format "Orphan transfer PID %d still running from previous session"
                                  (dtq-job-pid job)))
                  (setf (dtq-job-state job) 'resumable
                        (dtq-job-pid job) nil
                        (dtq-job-last-error job) "Interrupted by previous session exit (resumable)")
                  (setq recovered (1+ recovered)))))
            (when (> recovered 0)
              (dtq-save-state)))
        (error
         (message "[DTQ] Warning: failed to load state file %s: %s"
                  dtq-state-file (error-message-string err)))))
    (dtq--update-mode-line)
    recovered))

;;;###autoload
(defun dtq-recover-on-startup ()
  "Recover persisted transfer jobs after Emacs startup or crash restart."
  (interactive)
  (let ((recovered (dtq-load-state))
        (pending (cl-count-if (lambda (j)
                                (memq (dtq-job-state j) '(queued resumable auth-required)))
                              dtq--jobs)))
    (when (> pending 0)
      (if dtq-auto-resume-on-startup
          (progn
            (dtq-resume-all)
            (message "[DTQ] Auto-resumed %d pending/recovered transfer(s)." pending))
        (message "[DTQ] Recovered %d interrupted job(s) (%d pending). Open %s and press 'R' to resume."
                 recovered pending dtq-buffer-name)))))

;;; Queue Public Operations

(cl-defun dtq-enqueue (op sources dest &key conflict-policy verify-checksum compress undo-batch no-schedule)
  "Enqueue a transfer/FS job for OP (`copy'/`move'/`trash'/`delete'/`undo')."
  (let ((job (dtq--make-job
              :op op
              :sources (if (listp sources) sources (list sources))
              :dest dest
              :conflict-policy (or conflict-policy dtq-default-conflict-policy)
              :verify-checksum verify-checksum
              :compress (if compress compress 'auto)
              :undo-batch undo-batch)))
    (setq dtq--jobs (append dtq--jobs (list job)))
    (dtq-save-state)
    (unless no-schedule
      (dtq--schedule))
    job))

;;;###autoload
(defun dtq-undo-last-trash ()
  "Enqueue an async restore job for the most recently trashed batch."
  (interactive)
  (let ((batch (or (pop dtq--undo-stack)
                   (when (and (boundp 'my/trash-undo-stack) my/trash-undo-stack)
                     (pop my/trash-undo-stack)))))
    (unless batch
      (user-error "No trashed items in DTQ undo stack"))
    (when (and (boundp 'my/trash-undo-stack)
               (equal (car my/trash-undo-stack) batch))
      (pop my/trash-undo-stack))
    (let* ((origs (mapcar (lambda (e) (plist-get e :orig)) batch))
           (job (dtq-enqueue 'undo origs nil :undo-batch batch)))
      (message "[DTQ] Queued Trash Undo for %d item(s) (%s)"
               (length batch) (dtq-job-id job))
      job)))

(defun dtq-pause-job (job)
  "Pause JOB (sends SIGSTOP if running, or marks paused if queued)."
  (when job
    (when (timerp (dtq-job-retry-timer job))
      (cancel-timer (dtq-job-retry-timer job))
      (setf (dtq-job-retry-timer job) nil))
    (let ((proc (dtq-job-process job)))
      (when (and proc (process-live-p proc))
        (signal-process proc 'SIGSTOP)))
    (when (memq (dtq-job-state job) '(running queued))
      (setf (dtq-job-state job) 'paused
            (dtq-job-updated-at job) (float-time))
      (dtq-save-state)
      (dtq--update-mode-line)
      (dtq--refresh-ui))))

(defun dtq-resume-job (job)
  "Resume JOB (sends SIGCONT if live paused process, else requeues from partial)."
  (when job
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
        ;; On explicit resume, try promoting fallback job back to fast backend
        (ignore-errors (dtq--maybe-promote-backend job))
        (setf (dtq-job-state job) 'queued
              (dtq-job-retries job) 0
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
  "Cancel JOB and terminate its active process if running."
  (when job
    (when (timerp (dtq-job-retry-timer job))
      (cancel-timer (dtq-job-retry-timer job))
      (setf (dtq-job-retry-timer job) nil))
    (setf (dtq-job-state job) 'cancelled
          (dtq-job-updated-at job) (float-time))
    (let ((proc (dtq-job-process job)))
      (when (and proc (process-live-p proc))
        (ignore-errors (signal-process proc 'SIGCONT))
        (ignore-errors (delete-process proc))))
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

;;;###autoload
(defun dtq-stage-dispatch-copy (&optional dest)
  "Enqueue all staged files as a copy job into DEST (default: current Dired dir)."
  (interactive)
  (unless dtq--staging-files
    (user-error "DTQ staging cart is empty"))
  (let ((target (or dest (dired-current-directory)))
        (files (nreverse (copy-sequence dtq--staging-files))))
    (setq dtq--staging-files nil)
    (dtq-enqueue 'copy files target)
    (message "[DTQ] Enqueued %d staged file(s) -> %s" (length files) target)))

;;;###autoload
(defun dtq-stage-dispatch-move (&optional dest)
  "Enqueue all staged files as a move job into DEST (default: current Dired dir)."
  (interactive)
  (unless dtq--staging-files
    (user-error "DTQ staging cart is empty"))
  (let ((target (or dest (dired-current-directory)))
        (files (nreverse (copy-sequence dtq--staging-files))))
    (setq dtq--staging-files nil)
    (dtq-enqueue 'move files target)
    (message "[DTQ] Enqueued %d staged file(s) (move) -> %s" (length files) target)))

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
      (dired-unmark-all-marks)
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
            (dired-unmark-all-marks)
            (message "[DTQ] Queued move of %d item(s) -> %s" (length files) dest))
        ;; Same local volume O(1) rename
        (let ((target (if (file-directory-p dest)
                          (expand-file-name (file-name-nondirectory (car files)) dest)
                        dest)))
          (rename-file (car files) target 1)
          (dired-revert))))))

(defun dtq--queue-delete-files (files)
  "Confirm and enqueue FILES as a `trash' or permanent `delete' job."
  (let* ((any-remote (cl-some #'dtq--tramp-p files))
         (use-trash (and delete-by-moving-to-trash
                         (not (and any-remote
                                   (bound-and-true-p
                                    remote-file-name-inhibit-delete-by-moving-to-trash)))))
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
        (dired-unmark-all-marks)
        (message "[DTQ] Queued %s of %d item(s)." op (length files))))))

(defun dtq--around-dired-do-delete (orig-fn &optional arg)
  "Intercept `dired-do-delete' to route Trash/Delete through DTQ.
Pass `C-u C-u' (prefix 16) to bypass the queue."
  (if (or (not (bound-and-true-p dired-transfer-queue-mode))
          (equal arg '(16)))
      (funcall orig-fn (unless (equal arg '(16)) arg))
    (dtq--queue-delete-files (dired-get-marked-files nil arg))))

(defun dtq--around-dired-do-flagged-delete (orig-fn &optional nomessage)
  "Intercept `dired-do-flagged-delete' (`x') to route Trash/Delete through DTQ."
  (if (not (bound-and-true-p dired-transfer-queue-mode))
      (funcall orig-fn nomessage)
    (let ((files (dired-get-marked-files nil nil nil nil dired-del-marker)))
      (if files
          (dtq--queue-delete-files files)
        (unless nomessage (message "(No deletions requested)"))))))

(defun dtq--around-tramp-rclone-send-command (orig-fn vec &rest args)
  "Inject fresh `gopass' `RCLONE_CONFIG_*' env vars for TRAMP `/rclone:' calls."
  (let* ((remote (and (tramp-file-name-p vec) (tramp-file-name-host vec)))
         (extra (append
                 (when-let* ((rc-entry (dtq--resolve-rclone-pass-entry))
                             (secret (dtq--read-pass-secret rc-entry)))
                   (list (concat "RCLONE_CONFIG_PASS=" secret)))
                 (dtq--rclone-env-for-remote remote)))
         (process-environment (append extra process-environment)))
    (apply orig-fn vec args)))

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
          (advice-add 'my/trash-undo :around #'dtq--around-my-trash-undo))
        (when (fboundp 'my/trash-undo)
          (advice-add 'my/trash-undo :around #'dtq--around-my-trash-undo))
        (with-eval-after-load 'tramp-rclone
          (advice-add 'tramp-rclone-send-command :around #'dtq--around-tramp-rclone-send-command))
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

(defun dtq--update-mode-line ()
  "Refresh `dtq-mode-line-string' with live queue counts."
  (let ((running (cl-count 'running dtq--jobs :key #'dtq-job-state))
        (queued (cl-count 'queued dtq--jobs :key #'dtq-job-state))
        (resumable (cl-count 'resumable dtq--jobs :key #'dtq-job-state))
        (auth (cl-count 'auth-required dtq--jobs :key #'dtq-job-state)))
    (setq dtq-mode-line-string
          (cond
           ((> auth 0)
            (propertize (format " [DTQ: %d AUTH! / %d run]" auth running) 'face 'error))
           ((or (> running 0) (> queued 0))
            (propertize (format " [DTQ: %d run / %d q]" running queued) 'face 'mode-line-emphasis))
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
  "Re-authenticate (trigger TRAMP/pass refresh) and resume the job at point."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (let ((remote (or (and (dtq--tramp-p (dtq-job-dest job)) (dtq-job-dest job))
                        (cl-find-if #'dtq--tramp-p (dtq-job-sources job)))))
        (when remote
          (ignore-errors (file-exists-p remote)))
        (dtq-resume-job job))
    (user-error "No transfer job at point")))

(defun dtq-ui-cancel-at-point ()
  "Cancel the job at point."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (dtq-cancel-job job)
    (user-error "No transfer job at point")))

(defun dtq-ui-delete-at-point ()
  "Remove a non-running job at point from the queue list."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (progn
        (when (eq (dtq-job-state job) 'running)
          (dtq-cancel-job job))
        (setq dtq--jobs (delq job dtq--jobs))
        (dtq-save-state)
        (dtq--update-mode-line)
        (dtq--refresh-ui))
    (user-error "No transfer job at point")))

(defun dtq-ui-clear-finished ()
  "Remove all completed and cancelled jobs from the queue."
  (interactive)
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
      (dtq--refresh-ui)
      (forward-line -1))))

(defun dtq-ui-move-down ()
  "Move the job at point down in queue priority."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point))
              (pos (cl-position job dtq--jobs)))
    (when (< pos (1- (length dtq--jobs)))
      (cl-rotatef (nth pos dtq--jobs) (nth (1+ pos) dtq--jobs))
      (dtq-save-state)
      (dtq--refresh-ui)
      (forward-line 1))))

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

(defun dtq-ui-open-log-at-point ()
  "Open the transfer log buffer for the job at point."
  (interactive)
  (when-let* ((job (dtq-ui--job-at-point))
              (log-name (dtq-job-log-buffer job))
              (buf (get-buffer log-name)))
    (pop-to-buffer buf)))

(defun dtq-ui-handoff-detached-at-point ()
  "Hand off the job at point to a detached `vtermrs' session if available."
  (interactive)
  (if-let* ((job (dtq-ui--job-at-point)))
      (if (fboundp 'vtermrs-detached-shell-command)
          (let ((cmdline (mapconcat #'shell-quote-argument (dtq--build-command job) " ")))
            (dtq-cancel-job job)
            (vtermrs-detached-shell-command cmdline)
            (message "[DTQ] Handed off %s to detached vtermrs session." (dtq-job-id job)))
        (user-error "vtermrs-detached-shell-command is not available"))
    (user-error "No transfer job at point")))

(defun dtq-ui--command-bar ()
  "Build the sticky top command bar string for `header-line-format'."
  (let ((items '(("p" "Pause" dtq-ui-pause-at-point)
                 ("r" "Resume" dtq-ui-resume-at-point)
                 ("R" "ResumeAll" dtq-resume-all)
                 ("a" "ReAuth" dtq-ui-reauth-at-point)
                 ("x" "Cancel" dtq-ui-cancel-at-point)
                 ("d" "Delete" dtq-ui-delete-at-point)
                 ("c" "ClearDone" dtq-ui-clear-finished)
                 ("K/J" "Reorder" dtq-ui-move-up)
                 ("P" "Policy" dtq-ui-cycle-policy-at-point)
                 ("V" "Verify" dtq-ui-toggle-verify-at-point)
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
                     (if (string-empty-p speed-eta) "-" speed-eta)
                     route))))
   dtq--jobs))

(defun dtq--refresh-ui ()
  "Refresh `*Dired Transfer Queue*' buffer if live."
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
