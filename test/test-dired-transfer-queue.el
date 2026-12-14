;;; test-dired-transfer-queue.el --- ERT tests for dired-transfer-queue -*- lexical-binding: t; -*-

;;; Commentary:
;; Verifies:
;; 1. Per-machine concurrency scheduling (parallel across hosts, serialized per host).
;; 2. 3-tier TRAMP router: multi-hop rsync synthesis, rclone, container, TRAMP worker fallback.
;; 3. Compression policy: disabled on same-machine, enabled with --skip-compress on remote/multi-hop.
;; 4. Same-volume local R immediate vs cross-volume R and all C queued.
;; 5. Retry/backoff -> RESUMABLE with partial preservation, AUTH_REQUIRED host isolation,
;;    and fast-path promotion from tramp-worker back to rsync/rclone.
;; 6. Crash-safe atomic persistence and recovery across Emacs restarts.
;; 7. *Dired Transfer Queue* top command bar (header-line-format) and Evil keybindings.

;;; Code:

(require 'ert)
(require 'cl-lib)
(require 'tramp)

(add-to-list 'load-path default-directory)
(require 'dired-transfer-queue)

(defmacro dtq-test--with-clean-state (&rest body)
  "Run BODY with an isolated in-memory queue and temp state file."
  (declare (indent 0))
  `(let* ((tmp-dir (make-temp-file "dtq-test-" t))
          (dtq-state-file (expand-file-name "queue.eld" tmp-dir))
          (dtq--jobs nil)
          (dtq--id-counter 0)
          (dtq--staging-files nil)
          (dtq--session-id "test-session-1")
          (dtq-max-concurrent-global 4)
          (dtq-machine-concurrency-alist '(("local" . 1) ("vol:" . 1) ("nas" . 1) ("*" . 2)))
          (dtq-no-compress-hosts nil)
          (dtq-auto-resume-on-startup nil)
          (dtq--rsync-supports-info-progress2 t))
     (unwind-protect
         (progn ,@body)
       (delete-directory tmp-dir t))))

;;; 1. Routing, multi-hop synthesis, and compression policy

(ert-deftest dtq-test-local-copy-uses-rsync-no-compression ()
  "Local-to-local copy routes to rsync with partial and NO -z compression."
  (dtq-test--with-clean-state
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/tmp/src/bigdir")
                               :dest "/Volumes/ext/dest/"))
           (cmd (dtq--build-rsync-command job)))
      (should (eq (dtq-job-backend job) 'rsync))
      (should (equal (dtq-job-machine-key job) "vol:ext"))
      (should (member "--partial" cmd))
      (should (member "--" cmd))
      (should-not (member "--append-verify" cmd))
      (should-not (member "-z" cmd))
      (should-not (cl-some (lambda (a) (string-prefix-p "--skip-compress" a)) cmd)))))

(ert-deftest dtq-test-remote-multihop-rsync-enables-compression-and-proxyjump ()
  "Multi-hop TRAMP SSH path synthesizes ssh -J and enables compression with --skip-compress."
  (dtq-test--with-clean-state
    (let* ((dest "/ssh:bastion|ssh:alice@10.0.0.5#2222:/data/backup/")
           (job (dtq--make-job :op 'copy
                               :sources '("/tmp/archive.tar")
                               :dest dest))
           (cmd (dtq--build-rsync-command job))
           (e-idx (cl-position "-e" cmd :test #'equal))
           (ssh-cmd (and e-idx (nth (1+ e-idx) cmd))))
      (should (eq (dtq-job-backend job) 'rsync))
      (should (member "-z" cmd))
      (should (cl-some (lambda (a) (string-prefix-p "--skip-compress=" a)) cmd))
      (should ssh-cmd)
      (should (string-match-p "-p 2222" ssh-cmd))
      (should (string-match-p "-J bastion" ssh-cmd))
      (should (string-match-p "ServerAliveInterval=" ssh-cmd))
      (should (cl-some (lambda (a) (string-equal a "alice@10.0.0.5:/data/backup/")) cmd)))))

(ert-deftest dtq-test-rclone-and-container-and-fallback-routing ()
  "rclone:, docker:, and sudo: TRAMP paths route to their expected backends."
  (dtq-test--with-clean-state
    (let ((j-rclone (dtq--make-job :op 'copy
                                   :sources '("/rclone:gdrive:/docs/a.pdf")
                                   :dest "/tmp/out/"))
          (j-docker (dtq--make-job :op 'copy
                                   :sources '("/docker:web1:/var/log/app.log")
                                   :dest "/tmp/out/"))
          (j-sudo   (dtq--make-job :op 'copy
                                   :sources '("/sudo:root@localhost:/etc/hosts")
                                   :dest "/tmp/out/")))
      (should (eq (dtq-job-backend j-rclone) 'rclone))
      (should (equal (dtq-job-machine-key j-rclone) "rclone:gdrive"))
      (should (eq (dtq-job-backend j-docker) 'container))
      (should (equal (dtq-job-machine-key j-docker) "docker:web1"))
      (should (eq (dtq-job-backend j-sudo) 'tramp-worker)))))

(ert-deftest dtq-test-tramp-worker-command-injects-emacs-tramp-config ()
  "Tier 3 TRAMP worker writes 0600 script file (no --eval argv) with TRAMP/auth config."
  (dtq-test--with-clean-state
    (let* ((tramp-default-proxies-alist '(("internal\\.corp" nil "/ssh:jump:")))
           (job (dtq--make-job :op 'copy
                               :sources '("/sudo:root@internal.corp:/etc/conf")
                               :dest "/tmp/out/"))
           (cmd (dtq--build-tramp-worker-command job))
           (script-file (cadr (member "-l" cmd))))
      (unwind-protect
          (progn
            (should (member "--batch" cmd))
            (should-not (member "--eval" cmd))
            (should (and script-file (file-exists-p script-file)))
            (let ((body (with-temp-buffer
                          (insert-file-contents script-file)
                          (buffer-string))))
              (should (string-match-p "tramp-default-proxies-alist" body))
              (should (string-match-p "auth-source-pass" body))))
        (when (and script-file (file-exists-p script-file))
          (delete-file script-file))))))

;;; 2. Same-volume immediate rename vs cross-volume / copy queuing

(ert-deftest dtq-test-should-queue-rename-vs-copy ()
  "Same-volume local rename is immediate; cross-volume rename and all copies are queued."
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq--path-device-id)
               (lambda (p) (if (string-prefix-p "/vol2" p) 2 1))))
      ;; Same local volume rename -> immediate (nil)
      (should-not (dtq--should-queue-op-p 'move '("/vol1/a.txt") "/vol1/b.txt"))
      ;; Cross local volume rename -> queued (t)
      (should (dtq--should-queue-op-p 'move '("/vol1/a.txt") "/vol2/b.txt"))
      ;; Same local volume copy -> queued (t)
      (should (dtq--should-queue-op-p 'copy '("/vol1/a.txt") "/vol1/b.txt"))
      ;; Remote rename -> queued (t)
      (should (dtq--should-queue-op-p 'move '("/ssh:host:/a") "/ssh:host:/b")))))

;;; 3. Per-machine concurrency scheduler & AUTH_REQUIRED isolation

(ert-deftest dtq-test-per-machine-concurrency-and-auth-isolation ()
  "Same-machine jobs serialize while different-machine jobs run in parallel; AUTH_REQUIRED isolates only that host."
  (dtq-test--with-clean-state
    (let ((started nil))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (job)
                   (setf (dtq-job-state job) 'running)
                   (push (dtq-job-id job) started))))
        (let ((j-loc-1 (dtq-enqueue 'copy '("/a") "/b" :no-schedule t))
              (j-loc-2 (dtq-enqueue 'copy '("/c") "/d" :no-schedule t))
              (j-nas-1 (dtq-enqueue 'copy '("/a") "/ssh:nas:/x" :no-schedule t))
              (j-nas-2 (dtq-enqueue 'copy '("/b") "/ssh:nas:/y" :no-schedule t))
              (j-web-1 (dtq-enqueue 'copy '("/a") "/ssh:web:/z" :no-schedule t)))
          (dtq--schedule)
          ;; local limit=1, nas limit=1, web limit=2 -> 3 jobs start in parallel
          (should (eq (dtq-job-state j-loc-1) 'running))
          (should (eq (dtq-job-state j-loc-2) 'queued))
          (should (eq (dtq-job-state j-nas-1) 'running))
          (should (eq (dtq-job-state j-nas-2) 'queued))
          (should (eq (dtq-job-state j-web-1) 'running))
          ;; Now mark nas-1 as auth-required -> nas-2 must stay queued, while local-2 starts when local-1 finishes
          (setf (dtq-job-state j-nas-1) 'auth-required)
          (setf (dtq-job-state j-loc-1) 'done)
          (dtq--schedule)
          (should (eq (dtq-job-state j-loc-2) 'running))
          (should (eq (dtq-job-state j-nas-2) 'queued)))))))

;;; 4. Retry exhaustion -> RESUMABLE, fallback -> fast-path promotion

(ert-deftest dtq-test-retry-exhaustion-becomes-resumable-and-promotes-back ()
  "Transient errors retry up to max-retries then become resumable; fallback jobs promote back to rsync."
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/f") "/ssh:nas:/data/" :no-schedule t)))
      (setf (dtq-job-max-retries job) 2
            (dtq-job-retries job) 2
            (dtq-job-state job) 'running)
      ;; Exhausted transient network error (rsync exit 12) -> resumable
      (dtq--handle-job-exit job 12 "connection unexpectedly closed")
      (should (eq (dtq-job-state job) 'resumable))
      ;; Auth error on rsync -> falls back to tramp-worker while keeping preferred-backend='rsync
      (setf (dtq-job-state job) 'running
            (dtq-job-backend job) 'rsync
            (dtq-job-preferred-backend job) 'rsync)
      (cl-letf (((symbol-function 'dtq--tramp-alive-or-usable-p) (lambda (_j) t))
                ((symbol-function 'dtq--schedule) #'ignore))
        (dtq--handle-job-exit job 255 "Permission denied (publickey)")
        (should (eq (dtq-job-backend job) 'tramp-worker))
        (should (eq (dtq-job-preferred-backend job) 'rsync))
        (should (eq (dtq-job-state job) 'queued)))
      ;; When rsync probe succeeds again, promotion switches backend back to 'rsync
      (cl-letf (((symbol-function 'dtq--fast-backend-ready-p) (lambda (_j) t)))
        (should (dtq--maybe-promote-backend job))
        (should (eq (dtq-job-backend job) 'rsync))))))

;;; 5. Crash-safe atomic persistence & restart recovery

(ert-deftest dtq-test-crash-recovery-reclassifies-stale-running-to-resumable ()
  "State persists atomically to disk and recovers dead RUNNING jobs as RESUMABLE on restart."
  (dtq-test--with-clean-state
    (let ((j1 (dtq-enqueue 'copy '("/tmp/big.iso") "/ssh:nas:/iso/" :no-schedule t))
          (j2 (dtq-enqueue 'copy '("/tmp/q.iso") "/ssh:nas:/iso/" :no-schedule t)))
      (setf (dtq-job-state j1) 'running
            (dtq-job-pid j1) 999999
            (dtq-job-progress-pct j1) 47)
      (dtq-save-state)
      (should (file-exists-p dtq-state-file))
      ;; Simulate fresh Emacs startup (new session ID, empty memory)
      (setq dtq--jobs nil
            dtq--session-id "test-session-2")
      (cl-letf (((symbol-function 'dtq--pid-alive-p) (lambda (_pid) nil)))
        (let ((recovered (dtq-load-state)))
          (should (= (length dtq--jobs) 2))
          (should (= recovered 1))
          (let ((r1 (dtq--find-job (dtq-job-id j1)))
                (r2 (dtq--find-job (dtq-job-id j2))))
            (should (eq (dtq-job-state r1) 'resumable))
            (should (= (dtq-job-progress-pct r1) 47))
            (should (eq (dtq-job-state r2) 'queued))))))))

;;; 6. UI: top command bar (header-line-format) & Evil support

(ert-deftest dtq-test-queue-buffer-has-top-command-bar-and-evil-support ()
  "Queue buffer sets sticky header-line command bar and configures Evil normal/motion bindings."
  (dtq-test--with-clean-state
    (let ((buf (get-buffer-create "*Dired Transfer Queue Test*")))
      (unwind-protect
          (with-current-buffer buf
            (dtq-queue-mode)
            (should (stringp header-line-format))
            (should (string-match-p "Pause" header-line-format))
            (should (string-match-p "Resume" header-line-format))
            (should (eq (lookup-key dtq-queue-mode-map (kbd "p")) #'dtq-ui-pause-at-point))
            (should (eq (lookup-key dtq-queue-mode-map (kbd "r")) #'dtq-ui-resume-at-point))
            (should (eq (lookup-key dtq-queue-mode-map (kbd "R")) #'dtq-resume-all))
            (should (eq (lookup-key dtq-queue-mode-map (kbd "u")) #'dtq-undo-last-trash)))
        (kill-buffer buf)))))

;;; 7. Queued Trash, Permanent Delete, and Crash-Persistent Undo

(ert-deftest dtq-test-queued-trash-and-undo-e2e-with-persistence ()
  "Queued trash moves files to trash, persists undo stack, and queued undo restores them."
  (dtq-test--with-clean-state
    (let* ((dtq--undo-stack nil)
           (work-dir (make-temp-file "dtq-trash-work-" t))
           (trash-dir (make-temp-file "dtq-trash-bin-" t))
           (trash-directory trash-dir)
           (f1 (expand-file-name "sample.txt" work-dir)))
      (unwind-protect
          (progn
            (with-temp-file f1 (insert "queued-trash-payload"))
            (let ((j-trash (dtq-enqueue 'trash (list f1) trash-dir)))
              (let ((deadline (+ (float-time) 10)))
                (while (and (not (eq (dtq-job-state j-trash) 'done))
                            (< (float-time) deadline))
                  (accept-process-output nil 0.1)))
              (should (eq (dtq-job-state j-trash) 'done))
              (should-not (file-exists-p f1))
              (should (= (length dtq--undo-stack) 1))
              ;; Simulate Emacs restart: clear memory and reload state file
              (setq dtq--undo-stack nil
                    dtq--jobs nil)
              (dtq-load-state)
              (should (= (length dtq--undo-stack) 1))
              ;; Queue undo restore
              (let ((j-undo (dtq-undo-last-trash)))
                (let ((deadline (+ (float-time) 10)))
                  (while (and (not (eq (dtq-job-state j-undo) 'done))
                              (< (float-time) deadline))
                    (accept-process-output nil 0.1)))
                (should (eq (dtq-job-state j-undo) 'done))
                (should (file-exists-p f1))
                (should (equal (with-temp-buffer
                                 (insert-file-contents f1)
                                 (buffer-string))
                               "queued-trash-payload"))
                (should (null dtq--undo-stack)))))
        (let ((delete-by-moving-to-trash nil))
          (ignore-errors (delete-directory work-dir t))
          (ignore-errors (delete-directory trash-dir t)))))))

(ert-deftest dtq-test-queued-permanent-delete-e2e ()
  "Queued permanent delete removes files and directories without touching trash."
  (dtq-test--with-clean-state
    (let* ((dtq--undo-stack nil)
           (work-dir (make-temp-file "dtq-del-work-" t))
           (sub (expand-file-name "subdir" work-dir))
           (f1 (expand-file-name "a.txt" sub)))
      (unwind-protect
          (progn
            (make-directory sub t)
            (with-temp-file f1 (insert "delete-me"))
            (let ((j-del (dtq-enqueue 'delete (list sub) nil)))
              (let ((deadline (+ (float-time) 10)))
                (while (and (not (eq (dtq-job-state j-del) 'done))
                            (< (float-time) deadline))
                  (accept-process-output nil 0.1)))
              (should (eq (dtq-job-state j-del) 'done))
              (should-not (file-exists-p sub))
              (should (null dtq--undo-stack))))
        (let ((delete-by-moving-to-trash nil))
          (ignore-errors (delete-directory work-dir t)))))))

;;; 8. Mounted Volume Parallelism (AFP/SMB/External) & rclone pass bridge

(ert-deftest dtq-test-mounted-volumes-get-distinct-machine-keys-and-run-parallel ()
  "Different /Volumes/<name> mounts get distinct vol: keys and run in parallel."
  (dtq-test--with-clean-state
    (let ((started nil))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (job)
                   (setf (dtq-job-state job) 'running)
                   (push (dtq-job-id job) started))))
        (let ((j-afp-1 (dtq-enqueue 'copy '("/tmp/a") "/Volumes/AFP_NAS/a" :no-schedule t))
              (j-afp-2 (dtq-enqueue 'copy '("/tmp/b") "/Volumes/AFP_NAS/b" :no-schedule t))
              (j-usb-1 (dtq-enqueue 'copy '("/tmp/c") "/Volumes/USB_SSD/c" :no-schedule t)))
          (should (equal (dtq-job-machine-key j-afp-1) "vol:AFP_NAS"))
          (should (equal (dtq-job-machine-key j-usb-1) "vol:USB_SSD"))
          (dtq--schedule)
          ;; AFP_NAS and USB_SSD run in parallel, while 2nd AFP_NAS job waits
          (should (eq (dtq-job-state j-afp-1) 'running))
          (should (eq (dtq-job-state j-afp-2) 'queued))
          (should (eq (dtq-job-state j-usb-1) 'running)))))))

(ert-deftest dtq-test-rclone-injects-config-pass-from-gopass ()
  "rclone jobs inject RCLONE_CONFIG_PASS when dtq-rclone-config-pass-entry is set."
  (dtq-test--with-clean-state
    (let ((dtq-rclone-config-pass-entry "rclone/config"))
      (cl-letf (((symbol-function 'dtq--read-pass-secret)
                 (lambda (entry)
                   (when (equal entry "rclone/config") "super-secret-pass"))))
        (let* ((job (dtq--make-job :op 'copy
                                   :sources '("/tmp/f.bin")
                                   :dest "/rclone:gdrive:/backup/"))
               (env (dtq--process-environment-for-job job)))
          (should (member "RCLONE_CONFIG_PASS=super-secret-pass" env)))))))

(ert-deftest dtq-test-rclone-projects-gopass-secrets-and-reflects-rotation ()
  "rclone/<remote> fields project to RCLONE_CONFIG_<REMOTE>_* and reflect password changes immediately."
  (dtq-test--with-clean-state
    (let ((current-secret "secret-v1"))
      (cl-letf (((symbol-function 'dtq--read-pass-full)
                 (lambda (entry)
                   (cond
                    ((equal entry "rclone/gdrive")
                     (format "ignored-line1\nclient_id: cid-123\nclient_secret: %s\n" current-secret))
                    ((equal entry "rclone/my-dav")
                     (format "pw\ntype: webdav\nurl: https://dav.example.com\nuser: alice\npass: %s\n" current-secret)))))
                ((symbol-function 'dtq--rclone-obscure)
                 (lambda (plain) (concat "OBS:" plain))))
        ;; 1. OAuth remote: client_id + client_secret projected without touching rclone.conf
        (let* ((j-gd (dtq--make-job :op 'copy :sources '("/tmp/a") :dest "/rclone:gdrive:/dir/"))
               (env1 (dtq--process-environment-for-job j-gd)))
          (should (member "RCLONE_CONFIG_GDRIVE_CLIENT_ID=cid-123" env1))
          (should (member "RCLONE_CONFIG_GDRIVE_CLIENT_SECRET=secret-v1" env1)))
        ;; 2. Rotate secret in gopass -> immediately picked up on next invocation
        (setq current-secret "secret-v2")
        (let* ((j-dav (dtq--make-job :op 'copy :sources '("/tmp/a") :dest "/rclone:my-dav:/dir/"))
               (env2 (dtq--process-environment-for-job j-dav)))
          (should (member "RCLONE_CONFIG_MY_DAV_TYPE=webdav" env2))
          (should (member "RCLONE_CONFIG_MY_DAV_URL=https://dav.example.com" env2))
          (should (member "RCLONE_CONFIG_MY_DAV_USER=alice" env2))
          (should (member "RCLONE_CONFIG_MY_DAV_PASS=OBS:secret-v2" env2)))))))

;;; 9. Audit Regression Tests (Security, Data Integrity, Chunking, Idempotency)

(ert-deftest dtq-test-audit-read-eval-blocked-and-chunked-trash-record ()
  "Subprocess output cannot trigger read-eval RCE, and split chunks with `)' parse cleanly."
  (dtq-test--with-clean-state
    (let ((pwned nil)
          (rsync-job (dtq--make-job :op 'copy :sources '("/a") :dest "/b"))
          (trash-job (dtq--make-job :op 'trash :sources '("/tmp/report (final)[1].pdf") :dest "/tmp/trash")))
      ;; Malicious output on rsync job must be ignored completely
      (dtq--ingest-output rsync-job "[DTQ-TRASH-RECORD (#.(setq pwned t))]\n")
      (should-not pwned)
      (should (null (dtq-job-trashed-items rsync-job)))
      ;; Malicious output even on trash job must not eval #.
      (dtq--ingest-output trash-job "[DTQ-TRASH-RECORD (#.(setq pwned t))]\n")
      (should-not pwned)
      ;; Chunk-split record with parentheses and brackets in filename
      (let* ((rec '(:orig "/tmp/report (final)[1].pdf" :trash "/tmp/trash/report (final)[1].pdf" :info nil))
             (wire (format "[DTQ-TRASH-RECORD %S]\n" rec))
             (mid (/ (length wire) 2)))
        (dtq--ingest-output trash-job (substring wire 0 mid))
        (should (null (dtq-job-trashed-items trash-job)))
        (dtq--ingest-output trash-job (substring wire mid))
        (should (= (length (dtq-job-trashed-items trash-job)) 1))
        (should (equal (plist-get (car (dtq-job-trashed-items trash-job)) :orig)
                       "/tmp/report (final)[1].pdf"))))))

(ert-deftest dtq-test-audit-multi-source-rclone-splits-and-compress-nil-preserved ()
  "Multi-source rclone/container splits jobs (no dropped files) and :compress nil is respected."
  (dtq-test--with-clean-state
    (dtq-enqueue 'copy '("/tmp/a.txt" "/tmp/b.txt") "/rclone:gdrive:/dir/" :no-schedule t)
    (should (= (length dtq--jobs) 2))
    (should (equal (dtq-job-sources (nth 0 dtq--jobs)) '("/tmp/a.txt")))
    (should (equal (dtq-job-sources (nth 1 dtq--jobs)) '("/tmp/b.txt")))
    ;; Container move routes to tramp-worker so source is actually deleted
    (let ((j-cmove (dtq--make-job :op 'move :sources '("/docker:web:/a") :dest "/tmp/out/")))
      (should (eq (dtq-job-backend j-cmove) 'tramp-worker)))
    ;; Explicit :compress nil disables compression even for remote rsync
    (let* ((j-nocomp (dtq-enqueue 'copy '("/tmp/a") "/ssh:nas:/dir/" :compress nil :no-schedule t))
           (cmd (dtq--build-rsync-command j-nocomp)))
      (should-not (member "-z" cmd))
      (should (member "-s" cmd)))))

(ert-deftest dtq-test-audit-startup-recovery-idempotent-and-refresh-interactive ()
  "dtq-recover-on-startup does not wipe live running jobs on repeat calls, and dtq--refresh-ui is interactive."
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil))
      (should (commandp #'dtq--refresh-ui))
      (let ((j (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
        (setf (dtq-job-state j) 'running
              (dtq-job-process j) 'fake-live-proc)
        (setq dtq--recovered-p t)
        ;; Second call must be a no-op and preserve live process slot
        (dtq-recover-on-startup)
        (should (eq (dtq-job-process (car dtq--jobs)) 'fake-live-proc))))))

(provide 'test-dired-transfer-queue)
;;; test-dired-transfer-queue.el ends here
