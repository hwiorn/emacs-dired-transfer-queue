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
          (dtq-prefer-blitcp-local nil)
          (dtq--rsync-supports-info-progress2 t)
          (dtq--rsync-compress-alg nil)
          (dtq--host-speed-mbps (make-hash-table :test #'equal)))
     (unwind-protect
         (progn ,@body)
       (delete-directory tmp-dir t))))

;;; 1. Routing, multi-hop synthesis, and compression policy

(defun dtq-test--overwrite-copy (remote)
  "Check equal metadata copies with local rsync or a local rclone REMOTE."
  (dtq-test--with-clean-state
    (let* ((dtq--rsync-supports-info-progress2 'unknown)
           (src (expand-file-name "item" tmp-dir))
           (dir (expand-file-name "out/" tmp-dir))
           (target (expand-file-name "item" dir))
           (default-directory (file-name-as-directory tmp-dir))
           (dest (if remote "/rclone:dtqtest:/out/" dir))
           (process-environment (copy-sequence process-environment)))
      (make-directory dir)
      (write-region "new" nil src nil 'silent)
      (write-region "old" nil target nil 'silent)
      (set-file-times target (file-attribute-modification-time (file-attributes src)))
      (when remote
        (setenv "RCLONE_CONFIG" null-device)
        (setenv "RCLONE_CONFIG_DTQTEST_TYPE" "local"))
      (let ((cmd (dtq--build-command (dtq--make-job :sources (list src) :dest dest))))
        (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd)))))
      (when (eq dtq-default-conflict-policy 'backup)
        (let ((backups (directory-files dir t "^item[.]dtq-.*~$")))
          (should (= 1 (length backups)))
          (should (equal "old" (with-temp-buffer
                                 (insert-file-contents (car backups))
                                 (buffer-string))))))
      (should (equal "new" (with-temp-buffer
                             (insert-file-contents target)
                             (buffer-string)))))))

(ert-deftest dtq-rsync-backup-preserves-generations ()
  (skip-unless (executable-find dtq-rsync-program))
  (dtq-test--with-clean-state
    (let* ((dtq--rsync-supports-info-progress2 'unknown)
           (src (expand-file-name "item" tmp-dir))
           (dir (expand-file-name "out/" tmp-dir))
           (target (expand-file-name "item" dir))
           (job (dtq--make-job :sources (list src) :dest dir :conflict-policy 'backup)))
      (make-directory dir)
      (write-region "a" nil (concat target "~") nil 'silent)
      (write-region "bb" nil target nil 'silent)
      (dolist (data '("ccc" "dddd"))
        (write-region data nil src nil 'silent)
        (let ((cmd (dtq--build-command job)))
          (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))))
      (should (equal "dddd" (with-temp-buffer
                              (insert-file-contents target)
                              (buffer-string))))
      (should (equal '("a" "bb" "ccc")
                     (sort (mapcar (lambda (path)
                                     (with-temp-buffer
                                       (insert-file-contents path)
                                       (buffer-string)))
                                   (directory-files dir t "^item.+"))
                           #'string<))))))

(ert-deftest dtq-rsync-backup-equal-metadata ()
  (skip-unless (executable-find dtq-rsync-program))
  (let ((dtq-default-conflict-policy 'backup))
    (dtq-test--overwrite-copy nil)))

(ert-deftest dtq-six-rsync-overwrite-copy ()
  (skip-unless (executable-find dtq-rsync-program))
  (dtq-test--overwrite-copy nil))

(ert-deftest dtq-six-rclone-overwrite-copy ()
  (skip-unless (executable-find dtq-rclone-program))
  (dtq-test--overwrite-copy t))

(ert-deftest dtq-safe-transfer-rsync-move-checks-content ()
  (dtq-test--with-clean-state
    (let ((dtq-rsync-use-append-verify t))
      (dolist (modern '(t nil))
        (let* ((dtq--rsync-supports-info-progress2 modern)
               (cmd (dtq--build-command
                     (dtq--make-job :op 'move :sources '("/src/a") :dest "/out/"))))
          (should (member "-c" cmd))
          (should-not (member "--append-verify" cmd))
          (should (member "--remove-source-files" cmd)))))))

(ert-deftest dtq-safe-transfer-rclone-overwrite-move-forces-transfer ()
  (dtq-test--with-clean-state
    (let ((cmd (dtq--build-command
                (dtq--make-job :op 'move :sources '("/src/a") :dest "/rclone:demo:/out/"))))
      (should (member "--ignore-times" cmd)))))

(ert-deftest dtq-safe-transfer-rclone-update-move-preserves-skipped-source ()
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'move :sources '("/rclone:demo:/a")
                              :dest "/out/" :conflict-policy 'update)))
      (should (eq (dtq-job-backend job) 'tramp-worker))
      (should (eq (dtq-job-preferred-backend job) 'tramp-worker))
      (should-error (dtq--build-rclone-command job) :type 'user-error))))

(ert-deftest dtq-safe-transfer-rclone-download-keeps-basename ()
  (dtq-test--with-clean-state
    (dolist (pair '((copy "/out/" "copyto" "/out/photos")
                    (move "/rclone:other:/" "moveto" "other:photos")))
      (let ((cmd (dtq--build-command
                  (dtq--make-job :op (car pair) :sources '("/rclone:demo:/data/photos")
                                 :dest (cadr pair)))))
        (should (equal (nth 1 cmd) (nth 2 pair)))
        (should (equal (car (last cmd)) (nth 3 pair)))
        (should-not (member "--delete-empty-src-dirs" cmd))))))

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

(ert-deftest dtq-test-dired-prefix-preserves-unrelated-marks ()
  "A prefix selects files at point independently of other marks."
  (let* ((dir (make-temp-file "dtq-prefix-" t))
         (a (expand-file-name "a" dir))
         (b (expand-file-name "b" dir))
         (dired-transfer-queue-mode t)
         (delete-by-moving-to-trash nil)
         buf queued)
    (unwind-protect
        (progn
          (with-temp-file a)
          (with-temp-file b)
          (setq buf (dired-noselect dir))
          (with-current-buffer buf
            (should (dired-goto-file a))
            (dired-mark 1)
            (cl-letf (((symbol-function 'dtq--prompt-dest) (lambda (&rest _) dir))
                      ((symbol-function 'dtq--should-queue-op-p) (lambda (&rest _) t))
                      ((symbol-function 'yes-or-no-p) (lambda (&rest _) t))
                      ((symbol-function 'dtq-enqueue)
                       (lambda (_op files _dest) (setq queued files))))
              (dolist (fn '(dtq--around-dired-do-copy dtq--around-dired-do-rename
                            dtq--around-dired-do-delete))
                (setq queued nil)
                (should (dired-goto-file b))
                (funcall fn #'ert-fail '(4))
                (should (equal queued (list b)))
                (should (equal (dired-get-marked-files nil 'marked) (list a)))))))
      (when buf (kill-buffer buf))
      (delete-directory dir t))))

(ert-deftest dtq-test-dired-prefix-bypasses-flagged-delete ()
  "Dired x takes no interactive prefix parameter; check the raw prefix."
  (let ((current-prefix-arg '(16))
        (dired-transfer-queue-mode t))
    (cl-letf (((symbol-function 'dired-get-marked-files) #'ert-fail))
      (should (equal (dtq--around-dired-do-flagged-delete #'list t) '(t))))))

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

(ert-deftest dtq-safe-orphan-control ()
  (dtq-test--with-clean-state
    (let ((j (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          sent)
      (setf (dtq-job-state j) 'running (dtq-job-pid j) 12345)
      (cl-letf (((symbol-function 'signal-process) (lambda (&rest _) (setq sent t)))
                ((symbol-function 'dtq--pid-alive-p) (lambda (_) t)))
        (should-error (dtq-pause-job j) :type 'user-error)
        (should-error (dtq-cancel-job j) :type 'user-error)
        (should-not sent)))))

(ert-deftest dtq-safe-startup-holds-delete ()
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil) (dtq-auto-resume-on-startup t))
      (dtq-enqueue 'delete '("/tmp/never-run") nil :no-schedule t)
      (setq dtq--jobs nil dtq--session-id "new")
      (cl-letf (((symbol-function 'dtq--start-job) (lambda (_) (ert-fail "replay"))))
        (dtq-recover-on-startup)
        (dtq--schedule)
        (should (eq (dtq-job-state (car dtq--jobs)) 'paused))))))

(ert-deftest dtq-safe-startup-holds-queue ()
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil))
      (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)
      (setq dtq--jobs nil dtq--session-id "new")
      (dtq-recover-on-startup)
      (should (eq (dtq-job-state (car dtq--jobs)) 'resumable)))))

(ert-deftest dtq-safe-setup-failure ()
  (dtq-test--with-clean-state
    (let ((j (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
      (cl-letf (((symbol-function 'dtq--build-command) (lambda (_) (error "setup"))))
        (dtq--schedule)
        (should (eq (dtq-job-state j) 'failed))))))

(ert-deftest dtq-safe-paused-slot ()
  (dtq-test--with-clean-state
    (let ((j (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
      (setf (dtq-job-state j) 'paused (dtq-job-process j) 'stopped)
      (should (= 1 (dtq--running-count "local"))))))

(ert-deftest dtq-safe-roundtrip ()
  (dtq-test--with-clean-state
    (let ((j (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          (print-length 2) (print-level 2))
      (setf (dtq-job-fallback-count j) 2)
      (dtq-save-state)
      (setq dtq--jobs nil)
      (dtq-load-state)
      (should (= 2 (dtq-job-fallback-count (car dtq--jobs)))))))

(ert-deftest dtq-safe-partial-trash ()
  (dtq-test--with-clean-state
    (let ((dtq--undo-stack nil)
          (j (dtq-enqueue 'trash '("/tmp/a" "/tmp/b") nil :no-schedule t)))
      (setf (dtq-job-trashed-items j) '((:orig "/tmp/a" :trash "/tmp/trash/a")))
      (dtq--handle-job-exit j 1 "partial")
      (should (equal (caar dtq--undo-stack) (car (dtq-job-trashed-items j)))))))

(ert-deftest dtq-test-flagged-delete-only-selects-deletion-marks ()
  "Dired x must never fall back to the file at point."
  (let* ((dir (make-temp-file "dtq-flags-" t))
         (a (expand-file-name "a" dir))
         (b (expand-file-name "b" dir))
         (dired-transfer-queue-mode t)
         (delete-by-moving-to-trash nil)
         buf calls)
    (unwind-protect
        (progn
          (with-temp-file a)
          (with-temp-file b)
          (setq buf (dired-noselect dir))
          (with-current-buffer buf
            (cl-letf (((symbol-function 'dtq--queue-delete-files)
                       (lambda (files marker) (push (list files marker) calls))))
              (should (dired-goto-file b))
              (dtq--around-dired-do-flagged-delete #'ert-fail t)
              (should-not calls)
              (should (dired-goto-file a))
              (dired-flag-file-deletion 1)
              (should (dired-goto-file b))
              (dtq--around-dired-do-flagged-delete #'ert-fail t)
              (should (equal (pop calls) (list (list a) dired-del-marker)))
              (dired-flag-file-deletion 1)
              (dtq--around-dired-do-flagged-delete #'ert-fail t)
              (should (equal (pop calls) (list (list a b) dired-del-marker))))))
      (when buf (kill-buffer buf))
      (delete-directory dir t))))


(ert-deftest dtq-test-route-a-hop-failure ()
  (cl-letf (((symbol-function 'tramp-compute-multi-hops)
             (lambda (&rest _) (error "Proxy unavailable"))))
    (dolist (path '("/ssh:gw|ssh:h:/x" "/ssh:gw|docker:web:/x"))
      (should (eq 'tramp-worker (dtq--classify-backend (list path) "/out/"))))
    (should-error (dtq--build-ssh-transport-args (dtq--dissect "/ssh:direct:/x")))))

(ert-deftest dtq-test-route-a-mixed-ssh ()
  (dolist (other '("/ssh:b@h:/y" "/ssh:gw|ssh:a@h:/y"))
    (should (eq 'tramp-worker
                (dtq--classify-backend (list "/ssh:a@h:/x" other) "/out/" 'move)))))

(ert-deftest dtq-test-route-a-proxied-rclone ()
  (cl-letf (((symbol-function 'tramp-compute-multi-hops)
             (lambda (vec) (list (dtq--dissect "/ssh:gw:/") vec))))
    (should (eq 'tramp-worker
                (dtq--classify-backend '("/rclone:one:/x") "/rclone:two:/out/")))))

(ert-deftest dtq-test-route-a-stale-backend ()
  (let ((dtq--rsync-supports-info-progress2 t))
    (dolist (backend '(rsync rclone container))
      (should-error
       (dtq--build-command
        (dtq--make-job :sources '("/sudo:root@localhost:/x") :dest "/out/"
                       :backend backend)) :type 'user-error))))

(ert-deftest dtq-test-route-a-askpass ()
  (let ((process-environment nil))
    (cl-letf (((symbol-function 'dtq--resolve-pass-entry) (lambda (_) "target"))
              ((symbol-function 'dtq--ensure-askpass-script) (lambda () "/helper")))
      (dolist (dest '("/ssh:jump|ssh:h:/x" "/docker:web:/x" "/sudo:root@localhost:/x" "/ssh:direct:/x"))
        (let ((env (dtq--process-environment-for-job
                    (dtq--make-job :sources '("/src") :dest dest))))
          (should (eq (not (null (member "DTQ_PASS_ENTRY=target" env)))
                      (equal dest "/ssh:direct:/x"))))))))

(ert-deftest dtq-test-route-a-obscure-normalized-key ()
  (cl-letf (((symbol-function 'dtq--read-pass-full) (lambda (_) "key-file-pass: example"))
            ((symbol-function 'dtq--rclone-obscure) (lambda (_) "masked")))
    (should (equal (dtq--rclone-env-for-remote "demo")
                   '("RCLONE_CONFIG_DEMO_KEY_FILE_PASS=masked")))))

(ert-deftest dtq-test-route-a-append ()
  (let* ((dtq--rsync-supports-info-progress2 t)
         (dtq-rsync-use-append-verify t)
         (cmd (dtq--build-rsync-command (dtq--make-job :sources '("/src") :dest "/out/"))))
    (should (member "--append-verify" cmd))
    (should-not (member "--partial-dir=.rsync-partial" cmd))))


(ert-deftest dtq-test-b-trash-record-boundaries ()
  (let ((job (dtq--make-job :op 'trash :sources '("/work/a") :dest "/bin1")))
    (dolist (rec '((:orig "/work/x" :trash "/bin1/a" :info nil)
                   (:orig "/work/a" :trash "/bin1/../x" :info nil)
                   (:orig "/work/a" :trash "/bin1/a" :info "/work/x")))
      (dtq--parse-progress-line job (format "[DTQ-TRASH-RECORD %S]" rec))
      (should-not (dtq-job-trashed-items job)))))

(ert-deftest dtq-test-b-undo-enqueue-error ()
  (let* ((batch '((:orig "/work/a" :trash "/bin1/a" :info nil)))
         (dtq--undo-stack (list batch)))
    (cl-letf (((symbol-function 'dtq-enqueue) (lambda (&rest _) (error "Rejected"))))
      (should-error (dtq-undo-last-trash))
      (should (equal dtq--undo-stack (list batch))))))

(ert-deftest dtq-test-b-undo-preserves-unrelated-info ()
  (let* ((user-emacs-directory (make-temp-file "dtq-undo-" t))
         (orig (expand-file-name "restored" user-emacs-directory))
         (trash (make-temp-file (expand-file-name "trash" user-emacs-directory)))
         (info (make-temp-file (expand-file-name "other" user-emacs-directory)))
         (job (dtq--make-job :op 'undo :sources (list orig)
                             :undo-batch (list (list :orig orig :trash trash :info info
                                                     :file-id (file-attribute-file-identifier
                                                               (file-attributes trash)))))))
    (unwind-protect
        (let ((cmd (dtq--build-tramp-worker-command job)))
          (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
          (should (file-exists-p orig))
          (should (file-exists-p info)))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-test-b-directory-move-preserves-late-writes ()
  (let* ((user-emacs-directory (make-temp-file "dtq-move-" t))
         (src (expand-file-name "src" user-emacs-directory))
         (dest (expand-file-name "dest" user-emacs-directory))
         (job (dtq--make-job :op 'move :sources (list src) :dest dest)))
    (unwind-protect
        (let ((cmd (dtq--build-tramp-worker-command job)))
          (make-directory src)
          (with-temp-file (expand-file-name "initial" src) (insert "payload"))
          (should (zerop (apply #'call-process (car cmd) nil nil nil
                                "-Q" "--batch" "--eval"
                                "(advice-add 'copy-directory :after (lambda (dir &rest _) (with-temp-file (concat dir \".copied\")) (with-temp-file (expand-file-name \"late\" dir) (insert \"new\"))))"
                                (last cmd 2))))
          (should (file-exists-p (expand-file-name "initial" dest)))
          (should-not (file-exists-p src))
          (when (file-exists-p (concat src ".copied"))
            (should (file-exists-p (expand-file-name "late" dest)))))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-test-b-trash-no-guessed-record ()
  (let* ((user-emacs-directory (make-temp-file "dtq-bin-" t))
         (src (expand-file-name "a" user-emacs-directory))
         (bin (expand-file-name "bin" user-emacs-directory))
         (job (dtq--make-job :op 'trash :sources (list src) :dest bin)))
    (unwind-protect
        (let ((cmd (dtq--build-tramp-worker-command job)))
          (make-directory bin)
          (with-temp-file src (insert "new"))
          (with-temp-file (expand-file-name "a" bin) (insert "old"))
          (with-temp-buffer
            (apply #'call-process (car cmd) nil t nil "-Q" "--batch" "--eval"
                   "(fset 'move-file-to-trash #'ignore)" (last cmd 2))
            (should-not (string-match-p "^\\[DTQ-TRASH-RECORD " (buffer-string)))
            (should (file-exists-p src))))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-test-b-move-preserves-existing-backup ()
  (let* ((user-emacs-directory (make-temp-file "dtq-backup-" t))
         (src (expand-file-name "source" user-emacs-directory))
         (dest (expand-file-name "target" user-emacs-directory))
         (backup (concat dest "~"))
         (job (dtq--make-job :op 'move :sources (list src) :dest dest
                             :conflict-policy 'backup)))
    (unwind-protect
        (let ((cmd (dtq--build-tramp-worker-command job)))
          (with-temp-file src (insert "new"))
          (with-temp-file dest (insert "old"))
          (with-temp-file backup (insert "oldest"))
          (apply #'call-process (car cmd) nil nil nil (cdr cmd))
          (should (equal "oldest" (with-temp-buffer
                                    (insert-file-contents backup)
                                    (buffer-string))))
          (should (file-exists-p src))
          (should (file-exists-p dest)))
      (delete-directory user-emacs-directory t))))


(ert-deftest dtq-extra-invalid-state ()
  (should-error (dtq--deserialize-job
                 '(:id "x" :op copy :sources ("/a") :dest (invalid)
                   :backend tramp-worker :state queued))))

(ert-deftest dtq-extra-interrupted-trash ()
  (dtq-test--with-clean-state
    (let* ((dtq--undo-stack nil)
           (j (dtq-enqueue 'trash '("/tmp/a") "/tmp/bin" :no-schedule t))
           (rec '(:orig "/tmp/a" :trash "/tmp/bin/a" :info nil)))
      (setf (dtq-job-state j) 'running)
      (dtq--parse-progress-line j (format "[DTQ-TRASH-RECORD %S]" rec))
      (setq dtq--jobs nil dtq--session-id "new")
      (dtq-load-state)
      (should (equal dtq--undo-stack (list (list rec)))))))

(ert-deftest dtq-extra-undo-once ()
  (dtq-test--with-clean-state
    (dtq-enqueue 'undo '("/tmp/a" "/ssh:host:/b") nil :no-schedule t
                 :undo-batch '((:orig "/tmp/a") (:orig "/ssh:host:/b")))
    (should (= (length dtq--jobs) 1))))

(ert-deftest dtq-recovery-never-relaunches-live-pid ()
  (dtq-test--with-clean-state
    (let ((dtq-auto-resume-on-startup t) (dtq--recovered-p nil)
          (job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
      (setf (dtq-job-pid job) 63436)
      (dtq-save-state)
      (setq dtq--jobs nil dtq--session-id "new")
      (cl-letf (((symbol-function 'dtq--pid-alive-p) (lambda (_) t))
                ((symbol-function 'dtq--start-orphan-watchdog) #'ignore)
                ((symbol-function 'dtq--start-job) (lambda (_) (ert-fail "duplicate"))))
        (dtq-recover-on-startup)
        (should (eq 'running (dtq-job-state (car dtq--jobs))))))))

(ert-deftest dtq-second-enqueue-save-failure-rolls-back ()
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq-save-state) (lambda () (error "disk full"))))
      (should-error (dtq-enqueue 'delete '("/tmp/a") nil :no-schedule t))
      (should-not dtq--jobs))))

(ert-deftest dtq-second-cancel-during-setup ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          launched)
      (cl-letf (((symbol-function 'dtq--build-command) (lambda (_) '("dummy")))
                ((symbol-function 'dtq--process-environment-for-job)
                 (lambda (j) (dtq-cancel-job j) nil))
                ((symbol-function 'make-process)
                 (lambda (&rest _) (setq launched t) (error "unexpected launch"))))
        (dtq--schedule)
        (should-not launched)
        (should (eq (dtq-job-state job) 'cancelled))))))

(ert-deftest dtq-second-no-reload-during-transfer ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
      (setf (dtq-job-state job) 'running (dtq-job-process job) 'owned)
      (should-error (dtq-load-state) :type 'user-error)
      (should (eq job (car dtq--jobs))))))

(ert-deftest dtq-second-unknown-version-preserves-queue ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
      (with-temp-file dtq-state-file (insert "(:version 99 :jobs nil)"))
      (dtq-load-state)
      (should (eq job (car dtq--jobs))))))

(ert-deftest dtq-second-sentinel-survives-final-checkpoint-error ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          sentinel)
      (cl-letf (((symbol-function 'dtq--build-command) (lambda (_) '("dummy")))
                ((symbol-function 'dtq--process-environment-for-job) #'ignore)
                ((symbol-function 'make-process)
                 (lambda (&rest args) (setq sentinel (plist-get args :sentinel)) 'mock))
                ((symbol-function 'process-id) (lambda (_) 42))
                ((symbol-function 'process-status) (lambda (_) 'exit))
                ((symbol-function 'process-exit-status) (lambda (_) 0))
                ((symbol-function 'process-buffer) #'ignore))
        (dtq--schedule)
        (setf (dtq-job-partial-line job) "[DTQ-PROGRESS 100%]")
        (let ((calls 0))
          (cl-letf (((symbol-function 'dtq-save-state)
                     (lambda () (when (= 1 (cl-incf calls)) (error "checkpoint")))))
            (funcall sentinel 'mock "finished")))
        (should (eq (dtq-job-state job) 'done))
        (should-not (dtq-job-process job))))))

(ert-deftest dtq-a2-rsync-ipv6-address-boundaries ()
  (let ((path "/ssh:u@[2001:db8::1]#2222:/data"))
    (should (equal (dtq--format-rsync-endpoint path t) "u@[2001:db8::1]:/data"))
    (should (equal (dtq--format-ssh-hop (dtq--dissect path) t)
                   "u@[2001:db8::1]:2222"))))

(ert-deftest dtq-a2-rclone-credential-collision ()
  (let ((job (dtq--make-job :op 'move :sources '("/rclone:team-a:/x")
                            :dest "/rclone:team_a:/out/")))
    (cl-letf (((symbol-function 'dtq--resolve-rclone-pass-entry) #'ignore)
              ((symbol-function 'dtq--read-pass-full) (lambda (name) (concat "user: " name))))
      (should-error (dtq--process-environment-for-job job) :type 'user-error)
      (should-error (dtq--build-rclone-command job) :type 'user-error))))

(ert-deftest dtq-a2-rclone-directory-at-remote-root ()
  (let ((src (make-temp-file "dtq-dir-" t)))
    (unwind-protect
        (dolist (dir '("" "nested/"))
          (let ((job (dtq--make-job :sources (list src)
                                    :dest (concat "/rclone:demo:/" dir))))
            (should (equal (car (last (dtq--build-rclone-command job)))
                           (concat "demo:" dir (file-name-nondirectory src))))))
      (delete-directory src))))

(ert-deftest dtq-b2-undo-rejects-reused-trash-path ()
  (let* ((user-emacs-directory (make-temp-file "dtq-reuse-" t))
         (orig (make-temp-file (expand-file-name "src" user-emacs-directory)))
         (bin (expand-file-name "bin" user-emacs-directory))
         (job (dtq--make-job :op 'trash :sources (list orig) :dest bin)))
    (unwind-protect
        (progn
          (with-temp-buffer
            (let ((cmd (dtq--build-tramp-worker-command job)))
              (should (zerop (apply #'call-process (car cmd) nil t nil (cdr cmd)))))
            (cl-letf (((symbol-function 'dtq-save-state) #'ignore))
              (dolist (line (split-string (buffer-string) "\n" t))
                (dtq--parse-progress-line job line))))
          (let* ((batch (dtq-job-trashed-items job))
                 (path (plist-get (car batch) :trash))
                 (undo (dtq--make-job :op 'undo :sources (list orig) :undo-batch batch))
                 (cmd (dtq--build-tramp-worker-command undo)))
            (should path)
            (rename-file path (concat path ".saved"))
            (with-temp-file path (insert "unrelated"))
            (should-not (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
            (should (file-exists-p path))
            (should-not (file-exists-p orig))))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-detach-rejects-replay-and-destructive-operations ()
  (dolist (spec '((done copy) (cancelled move) (queued delete) (queued trash)
                  (queued undo) (running copy) (paused copy 123)))
    (let ((job (dtq-job--create :state (car spec) :op (cadr spec) :pid (nth 2 spec)))
          touched)
      (cl-letf (((symbol-function 'dtq-ui--job-at-point) (lambda () job))
                ((symbol-function 'dtq--build-command)
                 (lambda (_) (setq touched t) '("true")))
                ((symbol-function 'dtq--process-environment-for-job) #'ignore)
                ((symbol-function 'dtq-cancel-job) #'ignore)
                ((symbol-function 'vtermrs-detached-shell-command) #'ignore))
        (should-error (dtq-ui-handoff-detached-at-point) :type 'user-error)
        (should-not touched)))))

(ert-deftest dtq-detach-worker-script-survives-cancellation ()
  (let* ((user-emacs-directory (file-name-as-directory (make-temp-file "dtq-detach" t)))
         (job (dtq-job--create :id "detach" :backend 'tramp-worker
                               :sources '("/src") :dest "/dst"))
         launched)
    (unwind-protect
        (cl-letf (((symbol-function 'dtq-ui--job-at-point) (lambda () job))
                  ((symbol-function 'dtq-save-state) #'ignore)
                  ((symbol-function 'dtq--schedule) #'ignore)
                  ((symbol-function 'dtq--process-environment-for-job) #'ignore)
                  ((symbol-function 'vtermrs-detached-shell-command)
                   (lambda (cmd)
                     (setq launched (car (last (split-string-shell-command cmd))))
                     (should (file-readable-p launched)))))
          (dtq-ui-handoff-detached-at-point)
          (should launched)
          (should (eq (dtq-job-state job) 'cancelled))
          (should-not (dtq-job-worker-script job)))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-detach-uncertain-dispatch-never-requeues ()
  (let* ((user-emacs-directory (file-name-as-directory (make-temp-file "dtq-error" t)))
         (job (dtq-job--create :id "error" :backend 'tramp-worker
                               :sources '("/src") :dest "/dst"))
         script)
    (unwind-protect
        (cl-letf (((symbol-function 'dtq-ui--job-at-point) (lambda () job))
                  ((symbol-function 'dtq-save-state) #'ignore)
                  ((symbol-function 'dtq--schedule) #'ignore)
                  ((symbol-function 'dtq--process-environment-for-job) #'ignore)
                  ((symbol-function 'vtermrs-detached-shell-command)
                   (lambda (cmd)
                     (let ((path (car (last (split-string-shell-command cmd)))))
                       (when (file-readable-p path) (setq script path)))
                     (user-error "Dispatch failed"))))
          (should-error (dtq-ui-handoff-detached-at-point) :type 'user-error)
          (should script)
          (should (eq (dtq-job-state job) 'cancelled))
          (should (dtq-job-last-error job))
          (should (file-exists-p script)))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-second-invalid-conflict-policy-never-launches ()
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil) (dtq-auto-resume-on-startup t)
          (job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          launched)
      (setf (dtq-job-conflict-policy job) 'invalid)
      (dtq-save-state)
      (setq dtq--jobs nil)
      (cl-letf (((symbol-function 'dtq--start-job) (lambda (_) (setq launched t))))
        (dtq-recover-on-startup)
        (should-not launched)
        (should-not dtq--jobs)))))

(ert-deftest dtq-trash-identifier-wire-shapes ()
  (dtq-test--with-clean-state
    (dolist (id '((123 456) (123 . 456)))
      (let ((job (dtq--make-job :op 'trash :sources '("/tmp/a") :dest "/tmp/bin")))
        (dtq--parse-progress-line
         job (format "[DTQ-TRASH-RECORD %S]"
                     (list :orig "/tmp/a" :trash "/tmp/bin/a" :info nil :file-id id)))
        (should (equal id (plist-get (car (dtq-job-trashed-items job)) :file-id)))))))

(ert-deftest dtq-detach-rejects-recovered-and-retried-moves ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'move '("/tmp/a") "/tmp/b" :no-schedule t)))
      (cl-letf (((symbol-function 'dtq--start-job) #'ignore))
        (dtq--schedule))
      (setf (dtq-job-state job) 'queued)
      (should-error (dtq-ui--check-detachable job) :type 'user-error)
      (should-error (dtq-ui--check-detachable
                     (dtq--deserialize-job (dtq--serialize-job job))) :type 'user-error))))

(ert-deftest dtq-pause-during-preparation-cleans-worker ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          (script (expand-file-name "worker" tmp-dir)))
      (with-temp-file script)
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j)
                   (setf (dtq-job-worker-script j) script)
                   (dtq-pause-job j)
                   (error "Paused"))))
        (dtq--schedule)
        (should (eq (dtq-job-state job) 'paused))
        (should-not (file-exists-p script))))))

(ert-deftest dtq-legacy-reused-trash-path-fails-closed ()
  (dtq-test--with-clean-state
    (let* ((user-emacs-directory tmp-dir)
           (orig (expand-file-name "original" tmp-dir))
           (trash (expand-file-name "reused" tmp-dir))
           (job (dtq--make-job :op 'undo :sources (list orig)
                               :undo-batch (list (list :orig orig :trash trash))))
           (cmd (dtq--build-tramp-worker-command job)))
      (with-temp-file trash (insert "replacement"))
      (should-not (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
      (should (file-exists-p trash))
      (should-not (file-exists-p orig)))))

(ert-deftest dtq-test-probe-unresolvable-ssh-hop-never-fails-fallback-job ()
  "Unresolvable SSH hop in promotion probe must not throw or fail a fallback tramp-worker job."
  (dtq-test--with-clean-state
    (let ((started nil)
          (job (dtq-enqueue 'copy '("/tmp/a") "/ssh:bad-hop|ssh:nas:/data/" :no-schedule t)))
      (setf (dtq-job-backend job) 'tramp-worker
            (dtq-job-preferred-backend job) 'rsync
            (dtq-job-fallback-count job) 1
            (dtq-job-last-probe-at job) 0.0)
      (cl-letf (((symbol-function 'dtq--compute-hops) (lambda (_vec) nil))
                ((symbol-function 'dtq--start-job)
                 (lambda (j)
                   (setq started (dtq-job-id j))
                   (setf (dtq-job-state j) 'running))))
        (should-not (dtq--fast-backend-ready-p job))
        (dtq--schedule)
        (should (equal started (dtq-job-id job)))
        (should (eq (dtq-job-state job) 'running))))))

(ert-deftest dtq-test-orphan-watchdog-holds-non-copy-and-load-saves-live-orphan ()
  "Live orphan flush persists on load, and exited non-copy orphan transitions to paused (not resumable)."
  (dtq-test--with-clean-state
    (let ((j-del (dtq-enqueue 'delete '("/tmp/x") nil :no-schedule t)))
      (setf (dtq-job-state j-del) 'running
            (dtq-job-pid j-del) 424242
            (dtq-job-session-id j-del) "old-session")
      (dtq-save-state)
      (setq dtq--jobs nil
            dtq--session-id "new-session")
      (let ((saved nil)
            (dtq--orphan-watchdog-timer nil))
        (cl-letf (((symbol-function 'dtq--pid-alive-p) (lambda (_pid) t))
                  ((symbol-function 'dtq-save-state) (lambda () (setq saved t))))
          (dtq-load-state)
          (should saved))
        (when (timerp dtq--orphan-watchdog-timer)
          (let ((fn (timer--function dtq--orphan-watchdog-timer)))
            (cancel-timer dtq--orphan-watchdog-timer)
            (setq dtq--orphan-watchdog-timer nil)
            (cl-letf (((symbol-function 'dtq--pid-alive-p) (lambda (_pid) nil))
                      ((symbol-function 'dtq--schedule) #'ignore))
              (funcall fn)
              (should (eq (dtq-job-state (car dtq--jobs)) 'paused)))))))))

(ert-deftest dtq-legacy-undo-remains-on-stack ()
  (dtq-test--with-clean-state
    (let* ((batch '((:orig "/tmp/orig" :trash "/tmp/old")))
           (dtq--undo-stack (list batch)))
      (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
        (should-error (dtq-undo-last-trash) :type 'user-error)
        (should (equal dtq--undo-stack (list batch)))
        (should-not dtq--jobs)))))

(ert-deftest dtq-third-volume-trash-roundtrip ()
  "Exercise a real volume when supplied, otherwise force copy/unlink semantics."
  (dtq-test--with-clean-state
    (let* ((user-emacs-directory tmp-dir)
           (volume (getenv "DTQ_TEST_VOLUME"))
           (dir (make-temp-file (expand-file-name "dtq-src-" (or volume tmp-dir)) t))
           (orig (expand-file-name "report" dir))
           (bin (expand-file-name "trash" tmp-dir))
           (old (expand-file-name "report" bin))
           (job (dtq-enqueue 'trash (list orig) bin :no-schedule t))
           (cmd (dtq--build-tramp-worker-command job))
           (dtq--undo-stack nil))
      (unwind-protect
          (progn
            (make-directory bin)
            (with-temp-file old (insert "older"))
            (with-temp-file orig (insert "payload"))
            (let ((before (file-attribute-file-identifier (file-attributes orig))))
              (with-temp-buffer
                (let ((status
                       (apply #'call-process (car cmd) nil t nil
                              (if volume (cdr cmd)
                                (append '("-Q" "--batch" "--eval"
                                          "(progn (fset 'system-move-file-to-trash (lambda (_) (error \"Wrong Trash\"))) (advice-add 'rename-file :override (lambda (a b &rest _) (copy-file a b nil) (delete-file a))))")
                                        (last cmd 2))))))
                  (unless (zerop status) (ert-fail (buffer-string)))
                  (dtq--ingest-output job (buffer-string) t)))
              (let* ((record (car (dtq-job-trashed-items job)))
                     (path (plist-get record :trash))
                     (id (plist-get record :file-id)))
                (should path)
                (should-not (equal path old))
                (should-not (equal id before))
                (should (equal id (file-attribute-file-identifier (file-attributes path))))
                (should-not (file-exists-p orig))
                (dtq--handle-job-exit job 0 "")
                (setq dtq--jobs nil dtq--undo-stack nil)
                (dtq-load-state)
                (let* ((undo (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
                               (dtq-undo-last-trash)))
                       (restore (dtq--build-tramp-worker-command undo)))
                  (should (zerop (apply #'call-process (car restore) nil nil nil (cdr restore)))))
                (should-not (file-exists-p path))
                (should (equal "payload" (with-temp-buffer (insert-file-contents orig) (buffer-string))))
                (should (equal "older" (with-temp-buffer (insert-file-contents old) (buffer-string)))))))
        (delete-directory dir t)))))

(ert-deftest dtq-three-watchdog-preserves-launch-reservation ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          (dtq--orphan-watchdog-timer nil)
          tick)
      (cl-letf (((symbol-function 'run-at-time)
                 (lambda (_delay _repeat callback) (setq tick callback) nil))
                ((symbol-function 'dtq--start-job)
                 (lambda (_) (funcall tick))))
        (dtq--start-orphan-watchdog)
        (dtq--schedule)
        (should (eq (dtq-job-state job) 'running))
        (should (= 1 (dtq--running-count)))))))

(ert-deftest dtq-three-rejects-duplicate-job-ids ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t)))
      (let ((dtq--jobs (list job job))) (dtq-save-state))
      (setq dtq--jobs nil)
      (dtq-load-state)
      (should-not dtq--jobs))))

(ert-deftest dtq-three-rejects-invalid-recovery-fields ()
  (dtq-test--with-clean-state
    (let ((data (dtq--serialize-job
                 (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))))
      (dolist (field '((:pid . -1) (:pid . "123") (:state . nil) (:state . bogus)))
        (should-error (dtq--deserialize-job
                       (plist-put (copy-sequence data) (car field) (cdr field))))))))

(ert-deftest dtq-three-probe-error-never-publishes-unchecked-jobs ()
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil) (dtq-auto-resume-on-startup t)
          (dtq-machine-concurrency-alist (list (cons "local" 2))) launched)
      (dolist (pid '(123 456))
        (setf (dtq-job-pid (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
              pid))
      (dtq-save-state)
      (setq dtq--jobs nil)
      (cl-letf (((symbol-function 'dtq--pid-alive-p) (lambda (_) (error "probe failed")))
                ((symbol-function 'dtq--start-job) (lambda (_) (setq launched t))))
        (dtq-recover-on-startup)
        (should-not launched)
        (should-not dtq--jobs)))))

(ert-deftest dtq-a3-no-probe-through-stale-direct-route ()
  (let ((job (dtq-job--create :op 'copy :sources '("/src")
                              :dest "/rclone:drive:/out/" :backend 'tramp-worker
                              :preferred-backend 'rclone :fallback-count 1))
        calls)
    (cl-letf (((symbol-function 'tramp-compute-multi-hops)
               (lambda (vec) (list (dtq--dissect "/ssh:gw:/") vec)))
              ((symbol-function 'executable-find) (lambda (&rest _) t))
              ((symbol-function 'dtq--process-environment-for-job)
               (lambda (_) (push 'environment calls) nil))
              ((symbol-function 'call-process) (lambda (&rest _) (push 'sync calls) 1))
              ((symbol-function 'make-process) (lambda (&rest _) (push 'async calls) (error "Blocked"))))
      (should-not (dtq--fast-backend-ready-p job))
      (dtq--probe-promote-async job)
      (should-not calls))))

(ert-deftest dtq-a3-rsync-avoids-ambiguous-remote-operands ()
  (dolist (src '("/ssh:h::module" "/ssh:h:-arg" "/ssh:u%domain@h:/file"))
    (should (eq 'tramp-worker (dtq--classify-backend (list src) "/out/")))))

(ert-deftest dtq-a3-rclone-preserves-qualified-routes ()
  (dolist (dst '("/rclone:drive#22:/out/" "/rclone:u@drive:/out/"))
    (dolist (src '("/src" "/rclone:other:/src"))
      (should (eq 'tramp-worker (dtq--classify-backend (list src) dst))))))

(ert-deftest dtq-remote-trash-refused-before-confirmation ()
  (let ((delete-by-moving-to-trash t))
    (cl-letf (((symbol-function 'yes-or-no-p) (lambda (_) (ert-fail "Unexpected confirmation"))))
      (dolist (remote-file-name-inhibit-delete-by-moving-to-trash '(nil t))
        (dolist (files '(("/ssh:dtq.invalid:/a") ("/local" "/ssh:dtq.invalid:/a")))
          (should-error (dtq--queue-delete-files files) :type 'user-error))))))

(ert-deftest dtq-remote-trash-admission-atomic ()
  (let ((dtq--jobs nil))
    (cl-letf (((symbol-function 'dtq-save-state) (lambda () (ert-fail "Unexpected persistence"))))
      (dolist (files '(("/ssh:dtq.invalid:/a") ("/local" "/ssh:dtq.invalid:/a")))
        (should-error (dtq-enqueue 'trash files nil :no-schedule t) :type 'user-error)
        (should-not dtq--jobs)))))

(ert-deftest dtq-remote-permanent-delete-explicit ()
  (let ((delete-by-moving-to-trash nil)
        (files '("/ssh:dtq.invalid:/a"))
        confirmed queued)
    (cl-letf (((symbol-function 'yes-or-no-p)
               (lambda (prompt)
                 (should (string-match-p "Permanently DELETE" prompt))
                 confirmed))
              ((symbol-function 'dtq-enqueue) (lambda (&rest args) (setq queued args)))
              ((symbol-function 'dired-unmark-all-files) #'ignore))
      (dtq--queue-delete-files files)
      (should-not queued)
      (setq confirmed t)
      (dtq--queue-delete-files files)
      (should (equal queued (list 'delete files nil))))))

(ert-deftest dtq-remote-delete-worker-no-false-success ()
  (let ((user-emacs-directory (make-temp-file "dtq-worker" t)))
    (unwind-protect
        (dolist (exists '(nil t))
          (let* ((job (dtq-job--create :op 'delete :sources '("/ssh:dtq.invalid:/a")))
                 (cmd (dtq--build-tramp-worker-command job))
                 (setup
                  `(progn
                     (require 'tramp)
                     (defun dtq-fake-handler (op &rest args)
                       (pcase op
                         ('expand-file-name (car args))
                         ('file-remote-p "/ssh:dtq.invalid:")
                         ('file-exists-p ,exists)
                         ((or 'file-directory-p 'file-symlink-p) nil)
                         ('delete-file (unless (or delete-by-moving-to-trash (cadr args))
                                         (princ "DELETED")))
                         (_ (error "Unexpected operation: %s" op))))
                     (push '("/ssh:dtq.invalid:" . dtq-fake-handler) file-name-handler-alist))))
            (with-temp-buffer
              (let ((status (call-process (car cmd) nil t nil "-Q" "--batch"
                                          "--eval" (prin1-to-string setup)
                                          "-l" (dtq-job-worker-script job))))
                (if exists
                    (progn (should (equal status 0))
                           (should (string-match-p "DELETED" (buffer-string))))
                  (should-not (equal status 0))
                  (should (string-match-p "Cannot verify remote source" (buffer-string))))))))
      (delete-directory user-emacs-directory t))))

(ert-deftest dtq-third-reclassifies-legacy-fast-routes ()
  (dtq-test--with-clean-state
    (dolist (spec '((rsync "/ssh:h::module") (rclone "/rclone:user@drive:/file")))
      (let ((job (dtq-enqueue 'copy (list (cadr spec)) "/out/" :no-schedule t)))
        (setf (dtq-job-backend job) (car spec)
              (dtq-job-preferred-backend job) (car spec))))
    (dtq-save-state)
    (setq dtq--jobs nil)
    (dtq-load-state)
    (should (= 2 (length dtq--jobs)))
    (dolist (job dtq--jobs)
      (should (eq (dtq-job-backend job) 'tramp-worker))
      (should (eq (dtq-job-preferred-backend job) 'tramp-worker)))))

(ert-deftest dtq-four-stage-rollback ()
  (dtq-test--with-clean-state
    (dolist (dispatch '(dtq-stage-dispatch-copy dtq-stage-dispatch-move))
      (setq dtq--staging-files '("/a" "/b"))
      (cl-letf (((symbol-function 'dtq-save-state) (lambda () (error "Disk full"))))
        (should-error (funcall dispatch "/out/")))
      (should (equal dtq--staging-files '("/a" "/b")))
      (should-not dtq--jobs))))

(ert-deftest dtq-four-header-down ()
  (let* ((bar (dtq-ui--command-bar))
         (pos (string-match (regexp-quote "[J]") bar)))
    (should pos)
    (should (eq (lookup-key (get-text-property pos 'local-map bar)
                            [header-line mouse-1]) 'dtq-ui-move-down))))

(ert-deftest dtq-four-undo-must-restore ()
  (dtq-test--with-clean-state
    (let* ((user-emacs-directory tmp-dir)
           (orig (make-temp-file (expand-file-name "orig" tmp-dir)))
           (trash (make-temp-file (expand-file-name "trash" tmp-dir)))
           (id (file-attribute-file-identifier (file-attributes trash)))
           (job (dtq--make-job :op 'undo :sources (list orig)
                               :undo-batch (list (list :orig orig :trash trash :file-id id)))))
      (dolist (missing '(nil t))
        (when missing (delete-file trash) (delete-file orig))
        (let ((cmd (dtq--build-tramp-worker-command job)))
          (should-not (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd)))))
        (unless missing
          (should (file-exists-p orig))
          (should (equal id (file-attribute-file-identifier (file-attributes trash)))))))))

(ert-deftest dtq-four-trash-cr ()
  (dtq-test--with-clean-state
    (let* ((user-emacs-directory tmp-dir)
           (orig (make-temp-file (expand-file-name "a\rb" tmp-dir)))
           (bin (expand-file-name "bin" tmp-dir))
           (job (dtq-enqueue 'trash (list orig) bin :no-schedule t))
           (cmd (dtq--build-tramp-worker-command job)))
      (make-directory bin)
      (with-temp-buffer
        (should (zerop (apply #'call-process (car cmd) nil t nil (cdr cmd))))
        (dtq--ingest-output job (buffer-string) t))
      (should (equal orig (plist-get (car (dtq-job-trashed-items job)) :orig))))))

(ert-deftest dtq-four-unsupported-policy ()
  (dolist (spec '(("/docker:web:/dir/" skip) ("/podman:web:/dir/" update)
                  ("/docker:web:/dir/" backup) ("/rclone:drive:/dir/" backup)))
    (should-error (dtq--build-command
                   (dtq--make-job :sources '("/tmp/a") :dest (car spec)
                                  :conflict-policy (cadr spec))) :type 'user-error)))

(ert-deftest dtq-four-container-user ()
  (should (eq 'tramp-worker
              (dtq--classify-backend '("/tmp/a") "/docker:alice@web:/dir/" 'copy))))

(ert-deftest dtq-four-probe-env ()
  (let ((job (dtq--make-job :sources '("/tmp/a") :dest "/rclone:drive:/dir/"
                            :backend 'tramp-worker :preferred-backend 'rclone)))
    (cl-letf (((symbol-function 'executable-find) #'identity)
              ((symbol-function 'dtq--resolve-rclone-pass-entry) #'ignore)
              ((symbol-function 'dtq--rclone-env-for-remote)
               (lambda (_) '("DTQ_TEST_PROJECTION=yes")))
              ((symbol-function 'call-process)
               (lambda (&rest _) (if (getenv "DTQ_TEST_PROJECTION") 0 1))))
      (should (dtq--fast-backend-ready-p job))
      (should (eq 'tramp-worker (dtq-job-backend job))))))

(ert-deftest dtq-four-overlap ()
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq--start-job) #'ignore))
      (let* ((copy (dtq-enqueue 'copy '("/tree/sub/a") "/ssh:h:/out/"))
             (delete (dtq-enqueue 'delete '("/tree/") nil))
             (other (dtq-enqueue 'delete '("/tree2") nil)))
        (should (eq 'queued (dtq-job-state delete)))
        (should (eq 'running (dtq-job-state other)))
        (setf (dtq-job-state copy) 'done (dtq-job-state other) 'done)
        (dtq--schedule)
        (should (eq 'running (dtq-job-state delete)))))))

(ert-deftest dtq-four-exhausted-restart ()
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil) (dtq-auto-resume-on-startup t)
          (job (dtq-enqueue 'copy '("/a") "/b" :no-schedule t)))
      (setf (dtq-job-retries job) (dtq-job-max-retries job))
      (cl-letf (((symbol-function 'dtq--start-job) #'ignore))
        (dtq--handle-job-exit job 12 "network interrupted")
        (setq dtq--jobs nil)
        (dtq-recover-on-startup)
        (should (eq 'resumable (dtq-job-state (car dtq--jobs))))))))

(ert-deftest dtq-five-recovery-preserves-unread-state ()
  (dtq-test--with-clean-state
    (let ((dtq--recovered-p nil)
          (job (dtq-enqueue 'copy '("/a") "/b" :no-schedule t)))
      (setf (dtq-job-state job) 'running (dtq-job-pid job) 42)
      (dtq-save-state)
      (setq dtq--jobs nil)
      (cl-letf (((symbol-function 'dtq--pid-alive-p) (lambda (_) (error "probe"))))
        (dtq-recover-on-startup))
      (should-error (dtq-enqueue 'copy '("/c") "/d" :no-schedule t) :type 'user-error)
      (should-not dtq--recovered-p)
      (cl-letf (((symbol-function 'dtq--pid-alive-p) #'ignore))
        (dtq-recover-on-startup))
      (should dtq--recovered-p)
      (should (equal '(("/a")) (mapcar #'dtq-job-sources dtq--jobs)))
      (dtq-enqueue 'copy '("/c") "/d" :no-schedule t)
      (should (= 2 (length dtq--jobs))))))

(ert-deftest dtq-five-exit-checkpoint-does-not-stall-queue ()
  (dtq-test--with-clean-state
    (let ((first (dtq-enqueue 'copy '("/a") "/b" :no-schedule t))
          (next (dtq-enqueue 'copy '("/c") "/d" :no-schedule t))
          launched)
      (setf (dtq-job-state first) 'running)
      (cl-letf (((symbol-function 'dtq-save-state) (lambda () (error "checkpoint")))
                ((symbol-function 'dtq--start-job) (lambda (job) (setq launched job))))
        (dtq--handle-job-exit first 0 ""))
      (should (eq 'done (dtq-job-state first)))
      (should (eq launched next)))))

(ert-deftest dtq-four-undo-partial-retry ()
  (dtq-test--with-clean-state
    (let* ((user-emacs-directory tmp-dir)
           (a (expand-file-name "a" tmp-dir))
           (b (expand-file-name "b" tmp-dir))
           (batch (mapcar (lambda (orig)
                            (let ((trash (make-temp-file orig)))
                              (list :orig orig :trash trash
                                    :file-id (file-attribute-file-identifier
                                              (file-attributes trash)))))
                          (list a b)))
           (job (dtq-enqueue 'undo (list a b) nil :undo-batch batch :no-schedule t)))
      (with-temp-file b (insert "occupied"))
      (cl-labels ((run ()
                    (let ((cmd (dtq--build-tramp-worker-command job)))
                      (with-temp-buffer
                        (prog1 (apply #'call-process (car cmd) nil t nil (cdr cmd))
                          (dtq--ingest-output job (buffer-string) t))))))
        (should-not (zerop (run)))
        (should (file-exists-p a))
        (delete-file b)
        (should (zerop (run)))
        (should (file-exists-p b))))))

(ert-deftest dtq-five-retry-only-current-output ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          (output "timed out"))
      (cl-letf (((symbol-function 'dtq--build-command)
                 (lambda (_) (list "sh" "-c" "echo \"$1\"; exit 1" "sh" output))))
        (cl-labels ((drain ()
                      (with-timeout (5 (ert-fail "Process did not exit"))
                        (while (dtq-job-process job) (accept-process-output nil 0.05)))))
          (unwind-protect
              (progn
                (dtq--schedule)
                (drain)
                (should (eq (dtq-job-state job) 'resumable))
                (setq output "fatal")
                (dtq-resume-job job)
                (drain)
                (should (eq (dtq-job-state job) 'failed))
                (should-not (dtq-job-retry-timer job)))
            (when (timerp (dtq-job-retry-timer job))
              (cancel-timer (dtq-job-retry-timer job)))))))))


(ert-deftest dtq-five-zero-undo-limit ()
  (let ((dtq-undo-max-entries 0)
        (dtq--undo-stack nil))
    (dtq--push-undo-batch '((:orig "/a")))
    (should-not dtq--undo-stack)))


(ert-deftest dtq-test-async-dired-revert-supports-tramp-without-sync-probe ()
  "Dired reverts (including remote TRAMP) run asynchronously on idle without sync remote I/O."
  (dtq-test--with-clean-state
    (let ((dtq--pending-revert-dirs nil)
          (dtq--revert-timer nil)
          (scheduled nil)
          (reverted nil)
          (sync-tramp-io nil)
          (job (dtq--make-job :op 'copy
                              :sources '("/tmp/local.bin")
                              :dest "/ssh:nas:/data/upload/")))
      (cl-letf (((symbol-function 'run-with-idle-timer)
                 (lambda (_secs _rep fn &rest _args)
                   (setq scheduled fn)
                   'fake-idle-timer))
                ((symbol-function 'file-directory-p)
                 (lambda (p)
                   (when (dtq--tramp-p p) (setq sync-tramp-io t))
                   nil)))
        (dtq--revert-affected-dired-buffers job)
        (should-not sync-tramp-io)
        (should (functionp scheduled))
        (should (member "/ssh:nas:/data/upload/" dtq--pending-revert-dirs)))
      ;; Simulate remote Dired buffer being reverted asynchronously on idle
      (let ((buf (generate-new-buffer " *dtq-tramp-dired-test*")))
        (unwind-protect
            (progn
              (with-current-buffer buf
                (setq major-mode 'dired-mode
                      default-directory "/ssh:nas:/data/upload/"))
              (cl-letf (((symbol-function 'revert-buffer)
                         (lambda (&rest _args) (push default-directory reverted))))
                (funcall scheduled)
                (should (member "/ssh:nas:/data/upload/" reverted))))
          (kill-buffer buf))))))

(ert-deftest dtq-test-reauth-at-point-never-blocks-on-sync-tramp-probe ()
  "dtq-ui-reauth-at-point must not call synchronous file-exists-p on remote TRAMP paths."
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/ssh:nas:/data/" :no-schedule t))
          (resumed nil)
          (sync-probe nil))
      (setf (dtq-job-state job) 'auth-required)
      (cl-letf (((symbol-function 'dtq-ui--job-at-point) (lambda () job))
                ((symbol-function 'file-exists-p)
                 (lambda (p) (when (dtq--tramp-p p) (setq sync-probe t)) nil))
                ((symbol-function 'dtq-resume-job)
                 (lambda (j) (setq resumed (dtq-job-id j)))))
        (dtq-ui-reauth-at-point)
        (should-not sync-probe)
        (should (equal resumed (dtq-job-id job)))))))

(ert-deftest dtq-six-input-defers-local-and-remote ()
  (dolist (dir '("/tmp/" "/ssh:nas:/upload/"))
    (with-temp-buffer
      (let ((major-mode 'dired-mode)
            (default-directory dir)
            (dtq--pending-revert-dirs (list dir))
            (dtq--revert-timer nil)
            reverted scheduled)
        (cl-letf (((symbol-function 'input-pending-p) (lambda (&rest _) t))
                  ((symbol-function 'revert-buffer) (lambda (&rest _) (setq reverted t)))
                  ((symbol-function 'run-with-idle-timer)
                   (lambda (&rest _) (setq scheduled t))))
          (dtq--flush-pending-reverts)
          (should-not reverted)
          (should scheduled)
          (should (equal dtq--pending-revert-dirs (list dir))))))))

(ert-deftest dtq-six-no-stat-on-completion ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/mnt/share/out" :no-schedule t))
          probed)
      (cl-letf (((symbol-function 'file-directory-p) (lambda (_) (setq probed t))))
        (let ((dirs (dtq--affected-dirs-for-job job)))
          (should-not probed)
          (should (member "/mnt/share/" dirs))
          (should (member "/mnt/share/out/" dirs)))))))

(ert-deftest dtq-six-remove-auth-barrier ()
  (dtq-test--with-clean-state
    (let ((a (dtq-enqueue 'copy '("/tmp/a") "/tmp/b" :no-schedule t))
          (b (dtq-enqueue 'copy '("/tmp/c") "/tmp/d" :no-schedule t)))
      (setf (dtq-job-state a) 'auth-required)
      (cl-letf (((symbol-function 'dtq-ui--job-at-point) (lambda () a))
                ((symbol-function 'dtq--start-job) #'ignore))
        (dtq--schedule)
        (should (eq (dtq-job-state b) 'queued))
        (dtq-ui-delete-at-point)
        (should (eq (dtq-job-state b) 'running))))))


(ert-deftest dtq-six-rclone-reauth-yields-before-lookup ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/rclone:demo:/out/" :no-schedule t))
          lookup launched)
      (setf (dtq-job-state job) 'auth-required)
      (cl-letf (((symbol-function 'dtq-ui--job-at-point) (lambda () job))
                ((symbol-function 'dtq--resolve-rclone-pass-entry) #'ignore)
                ((symbol-function 'dtq--read-pass-full)
                 (lambda (_) (setq lookup (current-thread)) "type: local"))
                ((symbol-function 'dtq--build-command) (lambda (_) '("dummy")))
                ((symbol-function 'make-process)
                 (lambda (&rest _)
                   (setq launched (getenv "RCLONE_CONFIG_DEMO_TYPE"))
                   (error "Stop before launch"))))
        (dtq-ui-reauth-at-point)
        (let ((until (+ (float-time) 2)))
          (while (and (not launched) (< (float-time) until)) (sleep-for 0.01)))
        (should (equal launched "local"))
        (should (threadp lookup))
        (should-not (eq lookup (current-thread)))
        (should (eq (dtq-job-state job) 'failed))))))


(ert-deftest dtq-six-rclone-probe-yields-before-lookup ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/rclone:demo:/out/" :no-schedule t))
          lookup launched)
      (setf (dtq-job-backend job) 'tramp-worker
            (dtq-job-preferred-backend job) 'rclone
            (dtq-job-state job) 'running)
      (cl-letf (((symbol-function 'executable-find) #'identity)
                ((symbol-function 'dtq--resolve-rclone-pass-entry) #'ignore)
                ((symbol-function 'dtq--read-pass-full)
                 (lambda (_) (setq lookup (current-thread)) "type: local"))
                ((symbol-function 'make-process)
                 (lambda (&rest _)
                   (setq launched (getenv "RCLONE_CONFIG_DEMO_TYPE"))
                   (error "Stop before probe"))))
        (dtq--probe-promote-async job)
        (let ((until (+ (float-time) 2)))
          (while (and (not launched) (< (float-time) until)) (sleep-for 0.01)))
        (should (equal launched "local"))
        (should (threadp lookup))
        (should-not (eq lookup (current-thread)))
        (should (eq (dtq-job-state job) 'running))))))

(ert-deftest dtq-six-cancel-before-rclone-launch ()
  (dtq-test--with-clean-state
    (let ((job (dtq-enqueue 'copy '("/tmp/a") "/rclone:demo:/out/" :no-schedule t))
          launched)
      (setf (dtq-job-state job) 'running)
      (cl-letf (((symbol-function 'dtq--process-environment-for-job) #'ignore)
                ((symbol-function 'dtq--launch-job) (lambda (&rest _) (setq launched t))))
        (let ((worker (dtq--start-job job)))
          (dtq-cancel-job job)
          (thread-join worker)
          (sleep-for 0.02)
          (should-not launched)
          (should (eq (dtq-job-state job) 'cancelled)))))))


(ert-deftest dtq-resumed-rclone-ignores-stale-preparation ()
  (dtq-test--with-clean-state
    (let (callbacks launches)
      (cl-letf (((symbol-function 'dtq--prepare-rclone)
                 (lambda (_ callback) (push callback callbacks)))
                ((symbol-function 'dtq--launch-job)
                 (lambda (_ env) (push env launches))))
        (let ((job (dtq-enqueue 'copy '("/tmp/a") "/rclone:demo:/out/")))
          (dtq-pause-job job)
          (dtq-resume-job job)
          (should (= 2 (length callbacks)))
          (funcall (cadr callbacks) nil '(error "Old lookup failed"))
          (should (eq 'running (dtq-job-state job)))
          (funcall (car callbacks) '("CURRENT=1") nil)
          (should (equal launches '(("CURRENT=1")))))))))

(ert-deftest dtq-refreshes-inserted-dired-subdirectory ()
  (dtq-test--with-clean-state
    (let* ((sub (expand-file-name "sub/" tmp-dir))
           (file (expand-file-name "new" sub))
           (dtq--pending-revert-dirs (list sub))
           (dtq--revert-timer nil))
      (make-directory sub)
      (let ((buf (dired-noselect tmp-dir)))
        (unwind-protect
            (with-current-buffer buf
              (dired-maybe-insert-subdir sub)
              (write-region "new" nil file nil 'silent)
              (should-not (dired-goto-file file))
              (dtq--flush-pending-reverts)
              (should (dired-goto-file file)))
          (kill-buffer buf))))))

(ert-deftest dtq-classifies-remote-to-remote-ssh-copy-and-move ()
  (dtq-test--with-clean-state
    ;; Different SSH hosts (copy) -> rsync-remote starting at 'direct
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/data.tar")
                              :dest "/ssh:bob@hostB:/backup/")))
      (should (eq 'rsync-remote (dtq-job-backend job)))
      (should (eq 'rsync-remote (dtq-job-preferred-backend job)))
      (should (eq 'direct (dtq-job-remote-stage job))))
    ;; Same SSH host & user (copy to dir) -> rsync-remote starting at 'same-host
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/a.tar")
                              :dest "/ssh:alice@hostA:/srv/backup/")))
      (should (eq 'rsync-remote (dtq-job-backend job)))
      (should (eq 'same-host (dtq-job-remote-stage job))))
    ;; Same SSH host but DIFFERENT user -> 'direct, NOT 'same-host
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/a.tar")
                              :dest "/ssh:bob@hostA:/srv/backup/")))
      (should (eq 'rsync-remote (dtq-job-backend job)))
      (should (eq 'direct (dtq-job-remote-stage job))))
    ;; Remote-to-remote SSH move stays on tramp-worker (avoid destructive partial fallback)
    (let ((job (dtq--make-job :op 'move
                              :sources '("/ssh:alice@hostA:/srv/a.tar")
                              :dest "/ssh:bob@hostB:/backup/")))
      (should (eq 'tramp-worker (dtq-job-backend job))))
    ;; Opt-out defcustom disables rsync-remote
    (let ((dtq-enable-remote-to-remote-rsync nil))
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.tar")
                                :dest "/ssh:bob@hostB:/backup/")))
        (should (eq 'tramp-worker (dtq-job-backend job)))))))

(ert-deftest dtq-builds-remote-to-remote-rsync-commands ()
  (dtq-test--with-clean-state
    ;; 1. Same-host remote rsync (no -A, no -z)
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/my file.bin")
                               :dest "/ssh:alice@hostA:/mnt/vol2/"))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should (equal (car cmd) "ssh"))
      (should-not (member "-A" cmd))
      (should (member "alice@hostA" cmd))
      (should (string-match-p "rsync" remote-cmd))
      (should-not (string-match-p " -z " remote-cmd))
      (should (string-match-p "/srv/my\\\\ file\\.bin\\|'/srv/my file.bin'" remote-cmd)))
    ;; 2. Direct hostA -> hostB with -A, BatchMode=yes, compression for high-ratio .log
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA#2222:/srv/app.log")
                               :dest "/ssh:bob@hostB#2200:/backup/"))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should (equal (car cmd) "ssh"))
      (should (member "-A" cmd))
      (should (member "-p" cmd))
      (should (member "2222" cmd))
      (should (member "alice@hostA" cmd))
      (should (string-match-p "-z" remote-cmd))
      (should (string-match-p "BatchMode=yes" remote-cmd))
      (should (string-match-p "StrictHostKeyChecking=accept-new" remote-cmd))
      (should (string-match-p "-p 2200" remote-cmd))
      (should (string-match-p "bob@hostB:/backup/" remote-cmd)))
    ;; 3. Tunnel fallback hostA -> hostB with -R 127.0.0.1:<port>:hostB:2200 & HostKeyAlias
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/a.bin")
                               :dest "/ssh:bob@hostB#2200:/backup/")))
      (setf (dtq-job-remote-stage job) 'tunnel)
      (cl-letf (((symbol-function 'dtq--pick-tunnel-port) (lambda () 45123)))
        (let* ((cmd (dtq--build-command job))
               (remote-cmd (car (last cmd))))
          (should (member "-A" cmd))
          (should (member "ExitOnForwardFailure=yes" cmd))
          (should (member "-R" cmd))
          (should (member "127.0.0.1:45123:hostB:2200" cmd))
          (should (string-match-p "-p 45123" remote-cmd))
          (should (string-match-p "HostKeyAlias=hostB" remote-cmd))
          (should (string-match-p "bob@127\\.0\\.0\\.1:/backup/" remote-cmd)))))))

(ert-deftest dtq-remote-to-remote-cascades-direct-tunnel-tramp-worker ()
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:bob@hostB:/backup/")))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        ;; Step 1: direct fails -> advances to tunnel & re-queues
        (dtq--handle-job-exit job 255 "ssh: connect to host hostB port 22: Connection timed out")
        (should (eq 'rsync-remote (dtq-job-backend job)))
        (should (eq 'tunnel (dtq-job-remote-stage job)))
        (should (eq 'queued (dtq-job-state job)))
        ;; Step 2: tunnel fails -> demotes to tramp-worker & re-queues
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 127 "bash: rsync: command not found")
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (eq 'queued (dtq-job-state job)))
        ;; Step 3: if tramp-worker fails with non-network error -> fails normally (no loop)
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 1 "Permission denied")
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (memq (dtq-job-state job) '(failed auth-required)))))))

(ert-deftest dtq-remote-to-remote-multihop-dest-and-same-host-fallback-directly ()
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      ;; Multi-hop destination skips tunnel and falls back straight to tramp-worker
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:jump|ssh:bob@hostB:/backup/")))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 255 "Connection refused")
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (eq 'queued (dtq-job-state job))))
      ;; Same-host failure falls back straight to tramp-worker
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:alice@hostA:/srv/backup/")))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 127 "rsync: command not found")
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (eq 'queued (dtq-job-state job)))))))

(ert-deftest dtq-persists-remote-stage-across-serialization ()
  (dtq-test--with-clean-state
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/a.bin")
                               :dest "/ssh:bob@hostB:/backup/"))
           (_ (setf (dtq-job-remote-stage job) 'tunnel))
           (restored (dtq--deserialize-job (dtq--serialize-job job))))
      (should (eq 'rsync-remote (dtq-job-backend restored)))
      (should (eq 'tunnel (dtq-job-remote-stage restored))))))

(ert-deftest dtq-remote-multiple-sources-build-command ()
  "H1: Multiple SSH sources from the same endpoint build a valid rsync-remote argv."
  (dtq-test--with-clean-state
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:u@hostA:/x" "/ssh:u@hostA:/y")
                               :dest "/ssh:b@[2001:db8::1]#2233:/backup/"))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should (eq 'rsync-remote (dtq-job-backend job)))
      (should (equal (car cmd) "ssh"))
      (should (string-match-p "/x" remote-cmd))
      (should (string-match-p "/y" remote-cmd))
      (should (string-match-p "b@\\[2001:db8::1\\]:/backup/" remote-cmd)))))

(ert-deftest dtq-posix-quote-roundtrip ()
  "H2: dtq--posix-quote roundtrips spaces, single quotes, empty string, and Unicode via /bin/sh."
  (dolist (sample '("plain" "" "my dir" "O'Br ien" "a'b'c" "한글 파일 '테스트'" "$HOME;`id`"))
    (let* ((quoted (dtq--posix-quote sample))
           (out (with-output-to-string
                  (with-current-buffer standard-output
                    (should (zerop (call-process "/bin/sh" nil t nil
                                                 "-c" (concat "printf '%s' " quoted))))))))
      (should (equal out sample)))))

(ert-deftest dtq-remote-destination-path-roundtrip ()
  "H2/M-R1: same-host special paths roundtrip via /bin/sh; direct/tunnel keep unquoted-safe dests."
  (dtq-test--with-clean-state
    ;; same-host handles spaces, single quotes, and Unicode cleanly via single POSIX shell layer
    (let* ((dest-path "/my dir/O'Brien/한글/")
           (job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/my file.bin")
                               :dest (concat "/ssh:alice@hostA:" dest-path)))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd)))
           (parsed-dest
            (with-output-to-string
              (with-current-buffer standard-output
                (should (zerop (call-process "/bin/sh" nil t nil
                                             "-c"
                                             (format "set -- %s; eval \"printf '%%s' \\\"\\${$#}\\\"\"" remote-cmd))))))))
      (should (eq 'rsync-remote (dtq-job-backend job)))
      (should (eq 'same-host (dtq-job-remote-stage job)))
      (should (equal parsed-dest dest-path)))
    ;; direct & tunnel pass unquoted-safe destination paths cleanly (identical on GNU rsync 3.2.4+ & openrsync)
    (dolist (stage '(direct tunnel))
      (let* ((dest-path "/backup/data_2026/")
             (job (dtq--make-job :op 'copy
                                 :sources '("/ssh:alice@hostA:/srv/a.bin")
                                 :dest (concat "/ssh:bob@hostB#2200:" dest-path))))
        (setf (dtq-job-remote-stage job) stage)
        (cl-letf (((symbol-function 'dtq--pick-tunnel-port) (lambda () 45123)))
          (let* ((cmd (dtq--build-command job))
                 (remote-cmd (car (last cmd)))
                 (host-a-arg
                  (with-output-to-string
                    (with-current-buffer standard-output
                      (should (zerop (call-process "/bin/sh" nil t nil
                                                   "-c"
                                                   (format "set -- %s; eval \"printf '%%s' \\\"\\${$#}\\\"\"" remote-cmd))))))))
            (should (string-suffix-p (concat ":" dest-path) host-a-arg))))))))

(ert-deftest dtq-remote-directory-trailing-slash-equivalence ()
  "H3: rsync-remote strips trailing slash from non-root source dirs to match tramp-worker."
  (dtq-test--with-clean-state
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/data/project/")
                               :dest "/ssh:bob@hostB:/backup/"))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should (string-match-p " -- /data/project " remote-cmd))
      (should-not (string-match-p "/data/project/" remote-cmd)))))

(ert-deftest dtq-remote-partial-fallback-skip ()
  "H4: tramp-worker fallback after partial directory copy completes missing files under skip/update/backup."
  (dtq-test--with-clean-state
    (let* ((src-dir (expand-file-name "project" tmp-dir))
           (dst-root (expand-file-name "backup/" tmp-dir))
           (dst-proj (expand-file-name "project" dst-root)))
      (make-directory src-dir t)
      (make-directory dst-proj t)
      (write-region "aaa" nil (expand-file-name "a.txt" src-dir) nil 'silent)
      (write-region "bbb" nil (expand-file-name "b.txt" src-dir) nil 'silent)
      ;; Simulate partial copy: a.txt already exists with earlier content, b.txt missing
      (write-region "existing-a" nil (expand-file-name "a.txt" dst-proj) nil 'silent)
      (let* ((job (dtq--make-job :op 'copy :sources (list src-dir) :dest dst-root
                                 :backend 'tramp-worker :conflict-policy 'skip))
             (cmd (dtq--build-tramp-worker-command job)))
        (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
        ;; Existing a.txt preserved (skip), missing b.txt copied!
        (should (equal "existing-a" (with-temp-buffer
                                      (insert-file-contents (expand-file-name "a.txt" dst-proj))
                                      (buffer-string))))
        (should (equal "bbb" (with-temp-buffer
                               (insert-file-contents (expand-file-name "b.txt" dst-proj))
                               (buffer-string))))))))

(ert-deftest dtq-load-state-revalidates-remote-stage ()
  "H5: dtq-load-state demotes incompatible saved tunnel stage when tunnel is disabled."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/a.bin")
                              :dest "/ssh:bob@hostB:/backup/")))
      (setf (dtq-job-remote-stage job) 'tunnel)
      (setq dtq--jobs (list job))
      (dtq-save-state)
      (setq dtq--jobs nil)
      (let ((dtq-rsync-remote-allow-tunnel nil))
        (dtq-load-state)
        (should (= 1 (length dtq--jobs)))
        (should (eq 'tramp-worker (dtq-job-backend (car dtq--jobs))))
        (should (null (dtq-job-remote-stage (car dtq--jobs))))))))

(ert-deftest dtq-remote-openrsync-capabilities ()
  "M1/M6: Default remote rsync omits --skip-compress, respects dtq-remote-rsync-program, and classifies errors."
  (dtq-test--with-clean-state
    (let* ((dtq-remote-rsync-program "/opt/homebrew/bin/rsync")
           (job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/app.log")
                               :dest "/ssh:bob@hostB:/backup/"))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should (string-match-p "/opt/homebrew/bin/rsync" remote-cmd))
      (should (string-match-p " -z " remote-cmd))
      (should-not (string-match-p "--skip-compress=" remote-cmd)))
    ;; Unrecognized option skips tunnel and falls back straight to tramp-worker
    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:bob@hostB:/backup/")))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 1 "rsync: unrecognized option `--skip-compress=zip'")
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (eq 'queued (dtq-job-state job))))
      ;; Disk full stops as failed instead of cascading blindly
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:bob@hostB:/backup/")))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 11 "rsync: write failed: No space left on device (28)")
        (should (eq 'failed (dtq-job-state job)))))))

(ert-deftest dtq-remote-resume-promotes-fast-backend ()
  "M2: direct->tunnel does not exhaust fallback-count, so tramp-worker can promote back to rsync-remote."
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq--schedule) #'ignore)
              ((symbol-function 'dtq--fast-backend-ready-p) (lambda (_j) t)))
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:bob@hostB:/backup/")))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 255 "Connection timed out")
        (should (eq 'tunnel (dtq-job-remote-stage job)))
        (should (= 0 (dtq-job-fallback-count job)))
        (setf (dtq-job-state job) 'running)
        (dtq--handle-job-exit job 255 "Connection timed out")
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (= 1 (dtq-job-fallback-count job)))
        (should (dtq--maybe-promote-backend job))
        (should (eq 'rsync-remote (dtq-job-backend job)))
        (should (eq 'direct (dtq-job-remote-stage job)))))))

(ert-deftest dtq-remote-shared-endpoint-concurrency ()
  "M3/N-R4: A->B and A->C rsync-remote jobs share ssh:hostA concurrency cap and auth-blocked state."
  (dtq-test--with-clean-state
    (let* ((dtq-machine-concurrency-alist '(("ssh:hostA" . 1) ("*" . 2)))
           (j1 (dtq--make-job :op 'copy :sources '("/ssh:a@hostA:/a") :dest "/ssh:b@hostB:/b/"))
           (j2 (dtq--make-job :op 'copy :sources '("/ssh:a@hostA:/c") :dest "/ssh:c@hostC:/d/"))
           (started nil))
      (should (eq 'rsync-remote (dtq-job-backend j1)))
      (should (eq 'rsync-remote (dtq-job-backend j2)))
      (setq dtq--jobs (list j1 j2))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j) (push (dtq-job-id j) started))))
        (dtq--schedule)
        (should (= 1 (length started)))
        (should (eq 'running (dtq-job-state j1)))
        (should (eq 'queued (dtq-job-state j2))))
      ;; Auth-blocking j1 also blocks j2 via shared ssh:hostA endpoint
      (setf (dtq-job-state j1) 'auth-required)
      (should (dtq--machine-auth-blocked-p (dtq-job-machine-key j2))))))

(ert-deftest dtq-remote-launch-error-fallback ()
  "M4: Pre-launch error on rsync-remote falls back to tramp-worker instead of failing."
  (dtq-test--with-clean-state
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/a.bin")
                               :dest "/ssh:bob@hostB:/backup/"))
           (backends-seen nil))
      (setq dtq--jobs (list job))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j)
                   (push (dtq-job-backend j) backends-seen)
                   (when (eq (dtq-job-backend j) 'rsync-remote)
                     (error "Cannot start ssh")))))
        (dtq--schedule)
        (should (equal '(tramp-worker rsync-remote) backends-seen))
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (eq 'running (dtq-job-state job)))))))

(ert-deftest dtq-remote-multihop-and-ipv6-tunnel-commands ()
  "P1: Multi-hop -J args and IPv6 reverse tunnel forwarding format properly."
  (dtq-test--with-clean-state
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:jump1|ssh:alice@hostA:/srv/a.bin")
                               :dest "/ssh:jump2|ssh:bob@hostB#2222:/backup/"))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should (member "-J" cmd))
      (should (member "jump1" cmd))
      (should (string-match-p "-J jump2" remote-cmd))
      (should (string-match-p "-p 2222" remote-cmd)))
    (let* ((job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/a.bin")
                               :dest "/ssh:bob@[2001:db8::1]#2233:/backup/")))
      (setf (dtq-job-remote-stage job) 'tunnel)
      (cl-letf (((symbol-function 'dtq--pick-tunnel-port) (lambda () 45123)))
        (let* ((cmd (dtq--build-command job))
               (remote-cmd (car (last cmd))))
          (should (member "127.0.0.1:45123:[2001:db8::1]:2233" cmd))
          (should (string-match-p "HostKeyAlias=2001:db8::1" remote-cmd)))))))

(ert-deftest dtq-remote-omitted-user-tilde-and-ambiguous-dest-route-to-worker ()
  "H-R1/H-R3/M-R1/M-R2: Ambiguous account, relative/tilde, non-dir, or special-char direct dests use tramp-worker."
  (dtq-test--with-clean-state
    ;; Omitted destination user on hostA->hostB -> tramp-worker (preserve local SSH account)
    (should (eq 'tramp-worker
                (dtq-job-backend (dtq--make-job :op 'copy
                                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                                :dest "/ssh:hostB:/backup/"))))
    ;; Tilde/relative source or dest -> tramp-worker
    (should (eq 'tramp-worker
                (dtq-job-backend (dtq--make-job :op 'copy
                                                :sources '("/ssh:alice@hostA:~/project/")
                                                :dest "/ssh:bob@hostB:/backup/"))))
    ;; Single source to non-trailing-slash dest -> tramp-worker (avoid retry nesting ambiguity)
    (should (eq 'tramp-worker
                (dtq-job-backend (dtq--make-job :op 'copy
                                                :sources '("/ssh:alice@hostA:/data/project/")
                                                :dest "/ssh:bob@hostB:/backup/renamed"))))
    ;; Direct hostA->hostB with spaces in dest -> tramp-worker (GNU rsync 3.2.4+ vs openrsync parity)
    (should (eq 'tramp-worker
                (dtq-job-backend (dtq--make-job :op 'copy
                                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                                :dest "/ssh:bob@hostB:/my dir/"))))))

(ert-deftest dtq-remote-backup-disables-append-verify ()
  "H-R2: Remote rsync backup policy excludes --append-verify even when dtq-rsync-use-append-verify is t."
  (dtq-test--with-clean-state
    (let* ((dtq-rsync-use-append-verify t)
           (job (dtq--make-job :op 'copy
                               :sources '("/ssh:alice@hostA:/srv/a.bin")
                               :dest "/ssh:bob@hostB:/backup/"
                               :conflict-policy 'backup))
           (cmd (dtq--build-command job))
           (remote-cmd (car (last cmd))))
      (should-not (string-match-p "--append-verify" remote-cmd))
      (should (string-match-p "--partial-dir=\\.rsync-partial" remote-cmd))
      (should (string-match-p " -c " remote-cmd)))))

(ert-deftest dtq-worker-preserves-initial-dest-intent-on-retry ()
  "H-R3/N-R3: Worker emits [DTQ-DEST-INTENT] without main-thread I/O and retry never nests."
  (dtq-test--with-clean-state
    (let* ((src-dir (expand-file-name "project/" tmp-dir))
           (dst-renamed (expand-file-name "renamed" tmp-dir)))
      (make-directory src-dir t)
      (write-region "a" nil (expand-file-name "a.txt" src-dir) nil 'silent)
      (write-region "b" nil (expand-file-name "b.txt" src-dir) nil 'silent)
      ;; N-R3: dtq--make-job performs zero main-thread stat on non-trailing-slash dest
      (let ((job (dtq--make-job :op 'copy :sources (list src-dir) :dest dst-renamed
                                :backend 'tramp-worker :conflict-policy 'skip)))
        (should (null (dtq-job-dest-is-dir job)))
        ;; First worker run emits [DTQ-DEST-INTENT file] before mutating dest
        (let* ((cmd (dtq--build-tramp-worker-command job))
               (out (with-output-to-string
                      (with-current-buffer standard-output
                        (should (zerop (apply #'call-process (car cmd) nil t nil (cdr cmd))))))))
          (should (string-match-p "\\[DTQ-DEST-INTENT file\\]" out))
          (dtq--ingest-output job out t)
          (should (eq 'file (dtq-job-dest-is-dir job))))
        ;; Simulate partial state (delete b.txt) and retry -> must NOT nest renamed/project/
        (delete-file (expand-file-name "b.txt" dst-renamed))
        (let ((cmd2 (dtq--build-tramp-worker-command job)))
          (should (zerop (apply #'call-process (car cmd2) nil nil nil (cdr cmd2)))))
        (should (file-exists-p (expand-file-name "b.txt" dst-renamed)))
        (should-not (file-exists-p (expand-file-name "project" dst-renamed)))))))

(ert-deftest dtq-worker-symlink-dir-boundary-and-skip-file-conflict ()
  "H-R4/M-R3: Worker never merges into symlinked target dirs and skips dir-over-file under skip."
  (dtq-test--with-clean-state
    (let* ((src-dir (expand-file-name "srcproj" tmp-dir))
           (outside (expand-file-name "outside" tmp-dir))
           (dst-root (expand-file-name "dst/" tmp-dir))
           (dst-link (expand-file-name "srcproj" dst-root)))
      (make-directory src-dir t)
      (make-directory outside t)
      (make-directory dst-root t)
      (write-region "secret" nil (expand-file-name "new.txt" src-dir) nil 'silent)
      ;; Symlink dst/srcproj -> outside
      (make-symbolic-link outside dst-link)
      ;; Under skip: symlink is untouched and outside/ receives nothing
      (let* ((job (dtq--make-job :op 'copy :sources (list src-dir) :dest dst-root
                                 :backend 'tramp-worker :conflict-policy 'skip))
             (cmd (dtq--build-tramp-worker-command job)))
        (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
        (should (file-symlink-p dst-link))
        (should-not (file-exists-p (expand-file-name "new.txt" outside))))
      ;; Under backup: symlink is backed up, real dir created, outside/ still untouched
      (let* ((job (dtq--make-job :op 'copy :sources (list src-dir) :dest dst-root
                                 :backend 'tramp-worker :conflict-policy 'backup))
             (cmd (dtq--build-tramp-worker-command job)))
        (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
        (should-not (file-symlink-p dst-link))
        (should (file-directory-p dst-link))
        (should (file-exists-p (expand-file-name "new.txt" dst-link)))
        (should-not (file-exists-p (expand-file-name "new.txt" outside))))
      ;; M-R3: regular file at target under skip -> skips cleanly with exit 0
      (let* ((dst-root2 (expand-file-name "dst2/" tmp-dir))
             (dst-file (expand-file-name "srcproj" dst-root2)))
        (make-directory dst-root2 t)
        (write-region "keep-me" nil dst-file nil 'silent)
        (let* ((job (dtq--make-job :op 'copy :sources (list src-dir) :dest dst-root2
                                   :backend 'tramp-worker :conflict-policy 'skip))
               (cmd (dtq--build-tramp-worker-command job)))
          (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
          (should (file-regular-p dst-file)))))))

(ert-deftest dtq-worker-blocks-self-recursive-directory-copy ()
  "H-R5/N-R2: Worker refuses self-recursive copy BEFORE creating target directory."
  (dtq-test--with-clean-state
    (let* ((src-dir (expand-file-name "selfproj" tmp-dir))
           (dst-inside (expand-file-name "backup/" src-dir)))
      (make-directory src-dir t)
      (write-region "x" nil (expand-file-name "a.txt" src-dir) nil 'silent)
      (let* ((job (dtq--make-job :op 'copy :sources (list src-dir) :dest dst-inside
                                 :backend 'tramp-worker :conflict-policy 'overwrite))
             (cmd (dtq--build-tramp-worker-command job)))
        (should-not (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
        ;; N-R2: source tree must remain completely untouched
        (should-not (file-exists-p dst-inside))))))

(ert-deftest dtq-worker-update-equal-mtime-different-size ()
  "M-R4: Worker update policy copies files when mtime is equal but size differs."
  (dtq-test--with-clean-state
    (let* ((src (expand-file-name "u.txt" tmp-dir))
           (dst (expand-file-name "u-dst.txt" tmp-dir))
           (ts (encode-time 0 0 12 1 1 2025)))
      (write-region "longer-content" nil src nil 'silent)
      (write-region "short" nil dst nil 'silent)
      (set-file-times src ts)
      (set-file-times dst ts)
      (let* ((job (dtq--make-job :op 'copy :sources (list src) :dest dst
                                 :backend 'tramp-worker :conflict-policy 'update))
             (cmd (dtq--build-tramp-worker-command job)))
        (should (zerop (apply #'call-process (car cmd) nil nil nil (cdr cmd))))
        (should (equal "longer-content"
                       (with-temp-buffer (insert-file-contents dst) (buffer-string))))))))

(ert-deftest dtq-async-probe-defers-promotion-while-worker-running ()
  "M-R5: Async probe defers promotion until queued->running and ignores cancelled/stale jobs."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/a.bin")
                              :dest "/ssh:bob@hostB:/backup/")))
      (setq dtq--jobs (list job))
      (setf (dtq-job-backend job) 'tramp-worker
            (dtq-job-preferred-backend job) 'rsync-remote
            (dtq-job-fallback-count job) 1
            (dtq-job-state job) 'running)
      (let ((captured-sentinel nil))
        (cl-letf (((symbol-function 'make-process)
                   (lambda (&rest plist)
                     (setq captured-sentinel (plist-get plist :sentinel))
                     'fake-probe))
                  ((symbol-function 'process-status) (lambda (_p) 'exit))
                  ((symbol-function 'process-exit-status) (lambda (_p) 0)))
          (dtq--launch-probe job '("true") process-environment)
          (funcall captured-sentinel 'fake-probe "finished\n")
          ;; Must NOT mutate backend while tramp-worker is active
          (should (eq 'tramp-worker (dtq-job-backend job)))
          (should (dtq-job-pending-promotion job))
          ;; Cancelled state must NEVER promote
          (setf (dtq-job-state job) 'cancelled)
          (should-not (dtq--apply-pending-promotion job))
          (should (eq 'tramp-worker (dtq-job-backend job)))
          ;; Once queued, deferred promotion applies cleanly
          (setf (dtq-job-state job) 'queued)
          (should (dtq--apply-pending-promotion job))
          (should (eq 'rsync-remote (dtq-job-backend job)))
          (should (eq 'direct (dtq-job-remote-stage job)))
          (should-not (dtq-job-pending-promotion job)))))))

(ert-deftest dtq-composite-machine-key-concurrency-honored ()
  "M-R6: Explicit composite machine-key limit is honored alongside shared endpoint limits."
  (dtq-test--with-clean-state
    (let* ((dtq-machine-concurrency-alist
            '(("ssh:hostA<->ssh:hostB" . 1) ("ssh:hostA" . 2) ("ssh:hostB" . 2) ("*" . 2)))
           (j1 (dtq--make-job :op 'copy :sources '("/ssh:a@hostA:/1") :dest "/ssh:b@hostB:/d1/"))
           (j2 (dtq--make-job :op 'copy :sources '("/ssh:a@hostA:/2") :dest "/ssh:b@hostB:/d2/"))
           (started nil))
      (setq dtq--jobs (list j1 j2))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j) (push (dtq-job-id j) started))))
        (dtq--schedule)
        (should (= 1 (length started)))
        (should (eq 'running (dtq-job-state j1)))
        (should (eq 'queued (dtq-job-state j2)))))))

(ert-deftest dtq-long-error-output-preserves-error-class ()
  "M-R7: Early unsupported/filesystem error lines survive >600 chars of trailing usage text."
  (dtq-test--with-clean-state
    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      (let ((job (dtq--make-job :op 'copy
                                :sources '("/ssh:alice@hostA:/srv/a.bin")
                                :dest "/ssh:bob@hostB:/backup/"))
            (long-tail (make-string 900 ?x)))
        (push job dtq--jobs)
        (setf (dtq-job-state job) 'running)
        (dtq--ingest-output job (concat "rsync: unrecognized option `--foo'\n" long-tail "\n") t)
        (dtq--handle-job-exit job 1 (substring long-tail 0 600))
        (should (eq 'tramp-worker (dtq-job-backend job)))
        (should (eq 'queued (dtq-job-state job)))))))

(ert-deftest dtq-adaptive-compression-heuristic ()
  "Compression engages only for slow links or high-ratio non-LAN payloads."
  (dtq-test--with-clean-state
    ;; 1. LAN host -> OFF even for highly compressible .log
    (let ((j-lan (dtq--make-job :op 'copy :sources '("/tmp/app.log") :dest "/ssh:u@192.168.1.50:/data/")))
      (should-not (dtq--should-compress-p j-lan)))
    ;; 2. Non-LAN + high-ratio (.sql/.log) -> ON
    (let ((j-high (dtq--make-job :op 'copy :sources '("/tmp/dump.sql") :dest "/ssh:u@prod.example.com:/data/")))
      (should (dtq--should-compress-p j-high)))
    ;; 3. Incompressible (.mp4/.zst) -> OFF even on measured slow link
    (puthash "ssh:slow.example.com" 2.0 dtq--host-speed-mbps)
    (let ((j-mp4 (dtq--make-job :op 'copy :sources '("/tmp/video.mp4") :dest "/ssh:u@slow.example.com:/data/")))
      (should-not (dtq--should-compress-p j-mp4)))
    ;; 4. Measured slow link (< 25 MB/s) + mixed/unknown (.bin) -> ON
    (let ((j-slow (dtq--make-job :op 'copy :sources '("/tmp/data.bin") :dest "/ssh:u@slow.example.com:/data/")))
      (should (dtq--should-compress-p j-slow)))
    ;; 5. Measured fast link (>= 25 MB/s) -> OFF even for .log
    (puthash "ssh:fast.example.com" 80.0 dtq--host-speed-mbps)
    (let ((j-fast (dtq--make-job :op 'copy :sources '("/tmp/app.log") :dest "/ssh:u@fast.example.com:/data/")))
      (should-not (dtq--should-compress-p j-fast)))
    ;; 6. Unmeasured WAN + unknown (.bin) -> OFF by default
    (let ((j-wan (dtq--make-job :op 'copy :sources '("/tmp/data.bin") :dest "/ssh:u@wan.example.com:/data/")))
      (should-not (dtq--should-compress-p j-wan)))
    ;; 7. Progress line updates EWMA speed cache
    (let ((j-ewma (dtq--make-job :op 'copy :sources '("/tmp/a.bin") :dest "/ssh:u@ewma.example.com:/data/")))
      (dtq--parse-progress-line j-ewma "10.0M  50%  5.00MB/s  0:00:02")
      (should (< (gethash "ssh:ewma.example.com" dtq--host-speed-mbps) 10.0))
      (should (dtq--should-compress-p j-ewma)))))

(ert-deftest dtq-rsync-speed-optimization-options ()
  "SSH transport disables TTY/X11/Compression; rsync honors -W, checksum-mode, inplace, zstd, cipher."
  (dtq-test--with-clean-state
    ;; LAN copy -> -W enabled, SSH has -T -x -o Compression=no, no -z
    (let* ((dtq-ssh-cipher "aes128-gcm@openssh.com")
           (job (dtq--make-job :op 'copy :sources '("/tmp/big.bin") :dest "/ssh:u@nas.local:/data/"))
           (cmd (dtq--build-rsync-command job))
           (ssh-cmd (nth (1+ (cl-position "-e" cmd :test #'equal)) cmd)))
      (should (member "-W" cmd))
      (should-not (member "-z" cmd))
      (should (string-match-p "-T" ssh-cmd))
      (should (string-match-p "-x" ssh-cmd))
      (should (string-match-p "Compression=no" ssh-cmd))
      (should (string-match-p "-c aes128-gcm@openssh.com" ssh-cmd))
      ;; Resuming disables -W so delta/partial resume works
      (setf (dtq-job-retries job) 1)
      (should-not (member "-W" (dtq--build-rsync-command job))))
    ;; Fast checksum mode + inplace + zstd compress choice + extra args
    (let* ((dtq-rsync-checksum-mode 'fast)
           (dtq-rsync-inplace t)
           (dtq-rsync-compress-choice 'zstd)
           (dtq-rsync-extra-args '("--preallocate"))
           (job (dtq--make-job :op 'copy :sources '("/tmp/dump.sql") :dest "/ssh:u@wan.example.com:/data/"))
           (cmd (dtq--build-rsync-command job)))
      (should-not (member "-c" cmd))
      (should (member "--inplace" cmd))
      (should-not (member "--partial-dir=.rsync-partial" cmd))
      (should (member "-z" cmd))
      (should (member "--compress-choice=zstd" cmd))
      (should (member "--preallocate" cmd)))))

(ert-deftest dtq-promotion-save-error-does-not-strand-siblings ()
  "N-R1: State save error during promotion never prevents scheduling sibling jobs."
  (dtq-test--with-clean-state
    (let* ((j1 (dtq--make-job :op 'copy :sources '("/ssh:a@hostA:/1") :dest "/ssh:b@hostB:/d1/"))
           (j2 (dtq--make-job :op 'copy :sources '("/tmp/local.txt") :dest "/tmp/out/"))
           (started nil))
      (setf (dtq-job-backend j1) 'tramp-worker
            (dtq-job-preferred-backend j1) 'rsync-remote
            (dtq-job-pending-promotion j1) t)
      (setq dtq--jobs (list j1 j2))
      (cl-letf (((symbol-function 'dtq-save-state) (lambda () (error "disk full")))
                ((symbol-function 'dtq--start-job) (lambda (j) (push (dtq-job-id j) started))))
        (dtq--schedule)
        (should (member (dtq-job-id j1) started))
        (should (member (dtq-job-id j2) started))))))

(ert-deftest dtq-rsync-parallel-threads-shards-and-schedules ()
  "dtq-rsync-parallel-threads > 1 shards multi-file copies and runs shards concurrently."
  (dtq-test--with-clean-state
    (let ((dtq-machine-concurrency-alist '(("local" . 1) ("*" . 2)))
          (dtq-rsync-parallel-threads 3)
          (started nil))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j) (push (dtq-job-id j) started))))
        (dtq-enqueue 'copy '("/tmp/f1" "/tmp/f2" "/tmp/f3" "/tmp/f4" "/tmp/f5")
                     "/ssh:u@nas.local:/backup/")
        (should (= 3 (length dtq--jobs)))
        (should (= 3 (length started)))))))

(ert-deftest dtq-progress-eta-remaining-and-ui-columns ()
  "Progress %, ETA, and remaining files parse from rsync/worker/rclone and render in UI."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy :sources '("/tmp/a" "/tmp/b") :dest "/ssh:u@nas.local:/d/")))
      (setq dtq--jobs (list job))
      (setf (dtq-job-state job) 'running)
      ;; Rsync progress2 line with to-chk=12/50
      (dtq--parse-progress-line job "  120.5M  42%  35.2MB/s  0:01:12 (xfr#38, to-chk=12/50)")
      (should (= 42 (dtq-job-progress-pct job)))
      (should (equal "0:01:12" (dtq-job-eta job)))
      (should (= 12 (dtq-job-files-remaining job)))
      (should (= 50 (dtq-job-files-total job)))
      ;; Mode-line includes %, ETA, and remaining count
      (dtq--update-mode-line)
      (should (string-match-p "42%" dtq-mode-line-string))
      (should (string-match-p "0:01:12" dtq-mode-line-string))
      (should (string-match-p "12 left" dtq-mode-line-string))
      ;; Queue buffer entry includes Remain column "12/50"
      (let* ((entry (car (dtq--tabulated-entries)))
             (cols (cadr entry)))
        (should (equal " 42%" (aref cols 5)))
        (should (equal "12/50" (aref cols 6))))
      ;; Worker [DTQ-PROGRESS 50% 2/4]
      (dtq--parse-progress-line job "[DTQ-PROGRESS 50% 2/4]")
      (should (= 50 (dtq-job-progress-pct job)))
      (should (= 2 (dtq-job-files-remaining job)))
      (should (= 4 (dtq-job-files-total job))))))

(ert-deftest dtq-local-blitcp-routing-command-and-rsync-fallback ()
  "Local overwrite copy prefers blitcp when installed and falls back to rsync on failure."
  (dtq-test--with-clean-state
    (let ((dtq-prefer-blitcp-local t))
      (cl-letf (((symbol-function 'executable-find)
                 (lambda (cmd) (when (equal cmd "blitcp") "/usr/local/bin/blitcp")))
                ((symbol-function 'dtq--schedule) #'ignore))
        ;; Local overwrite copy -> blitcp
        (let* ((job (dtq--make-job :op 'copy :sources '("/tmp/a.dat") :dest "/tmp/out/"))
               (cmd (dtq--build-command job)))
          (should (eq 'blitcp (dtq-job-backend job)))
          (should (equal (car cmd) "blitcp"))
          (should (member "--include-node-modules" cmd))
          (should (member "--no-verify" cmd))
          (should (member "--no-cache" cmd))
          ;; With verify-checksum -> omits --no-verify
          (setf (dtq-job-verify-checksum job) t)
          (should-not (member "--no-verify" (dtq--build-command job)))
          ;; On failure -> falls back automatically to rsync
          (push job dtq--jobs)
          (setf (dtq-job-state job) 'running)
          (dtq--handle-job-exit job 1 "blitcp runtime error")
          (should (eq 'rsync (dtq-job-backend job)))
          (should (eq 'queued (dtq-job-state job))))
        ;; Non-overwrite policy (backup/skip/update) or move -> stays on rsync
        (should (eq 'rsync (dtq-job-backend
                            (dtq--make-job :op 'copy :sources '("/tmp/a.dat") :dest "/tmp/out/"
                                           :conflict-policy 'backup))))
        (should (eq 'rsync (dtq-job-backend
                            (dtq--make-job :op 'move :sources '("/tmp/a.dat") :dest "/tmp/out/"))))))))

(ert-deftest dtq-blitcp-large-threshold-keeps-small-files-on-rsync ()
  "Under dtq-prefer-blitcp-local 'large, small single files stay on rsync while large/dirs use blitcp."
  (dtq-test--with-clean-state
    (let* ((dtq-prefer-blitcp-local 'large)
           (dtq-blitcp-min-size-bytes 100)
           (small (expand-file-name "small.txt" tmp-dir))
           (big (expand-file-name "big.bin" tmp-dir))
           (dst (expand-file-name "out/" tmp-dir)))
      (write-region "tiny" nil small nil 'silent)
      (write-region (make-string 200 ?x) nil big nil 'silent)
      (cl-letf (((symbol-function 'executable-find)
                 (lambda (cmd) (when (equal cmd "blitcp") "/usr/local/bin/blitcp"))))
        (should (eq 'rsync (dtq-job-backend (dtq--make-job :op 'copy :sources (list small) :dest dst))))
        (should (eq 'blitcp (dtq-job-backend (dtq--make-job :op 'copy :sources (list big) :dest dst))))))))

(ert-deftest dtq-audit-h02-h03-m03-m04-m06-regressions ()
  "Regression suite for H-02 (fast move -c), H-03 (trailing-slash writes), M-03 (manual resume -W), M-04 (caps), M-06 (rclone pct)."
  (dtq-test--with-clean-state
    ;; H-02: fast checksum mode STILL forces -c for move and backup
    (let ((dtq-rsync-checksum-mode 'fast))
      (let ((j-move (dtq--make-job :op 'move :sources '("/tmp/a") :dest "/ssh:u@nas.local:/d/"))
            (j-bak  (dtq--make-job :op 'copy :sources '("/tmp/a") :dest "/ssh:u@nas.local:/d/"
                                   :conflict-policy 'backup)))
        (should (member "-c" (dtq--build-rsync-command j-move)))
        (should (member "-c" (dtq--build-rsync-command j-bak)))))
    ;; H-03: trailing-slash sources lock full dest and are not parallel-sharded
    (let ((dtq-rsync-parallel-threads 4)
          (j-slash (dtq--make-job :op 'copy :sources '("/src/a/") :dest "/out/")))
      (should (equal '("/out/") (dtq--writes j-slash)))
      (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
        (dtq-enqueue 'copy '("/src/a/" "/src/b/") "/out/" :no-schedule t)
        (should (= 1 (length dtq--jobs)))))
    ;; M-03/R-02: manual resume disables -W via dtq--schedule while first run keeps -W
    (let ((j-res (dtq--make-job :op 'copy :sources '("/tmp/a") :dest "/ssh:u@nas.local:/d/")))
      (setf (dtq-job-resuming j-res) t
            (dtq-job-retries j-res) 0
            (dtq-job-state j-res) 'queued)
      (should-not (member "-W" (dtq--build-rsync-command j-res))))
    ;; M-04: explicit global cap is never exceeded by dtq-rsync-parallel-threads
    (setq dtq--jobs nil)
    (let ((dtq-machine-concurrency-alist '(("local" . 1) ("*" . 2)))
          (dtq-max-concurrent-global 2)
          (dtq-rsync-parallel-threads 6)
          (started nil))
      (cl-letf (((symbol-function 'dtq--start-job) (lambda (j) (push (dtq-job-id j) started))))
        (dtq-enqueue 'copy '("/tmp/f1" "/tmp/f2" "/tmp/f3" "/tmp/f4") "/ssh:u@nas.local:/d/")
        (should (= 2 (length started)))))
    ;; M-06: rclone file-count line does not clobber byte progress percentage
    (let ((j-rc (dtq--make-job :op 'copy :sources '("/tmp/a") :dest "/rclone:gd:/d/")))
      (dtq--parse-progress-line j-rc "Transferred: 900 MiB / 1000 MiB, 90%, 1 MiB/s, ETA 1m")
      (dtq--parse-progress-line j-rc "Transferred: 0 / 1, 0%")
      (should (= 90 (dtq-job-progress-pct j-rc)))
      (should (= 1 (dtq-job-files-remaining j-rc)))
      (should (= 1 (dtq-job-files-total j-rc))))))

(ert-deftest dtq-scheduler-first-run-keeps-whole-file-and-resume-disables ()
  "R-02: First scheduled LAN run keeps -W; subsequent manual resume disables -W."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy :sources '("/tmp/a.bin") :dest "/ssh:u@nas.local:/d/"))
          (cmds nil))
      (setq dtq--jobs (list job))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j) (push (dtq--build-rsync-command j) cmds))))
        ;; First run via scheduler -> -W must be present
        (dtq--schedule)
        (should (member "-W" (car cmds)))
        ;; Simulate manual resume -> second run via scheduler -> -W must be absent
        (setf (dtq-job-state job) 'queued
              (dtq-job-retries job) 0)
        (dtq--schedule)
        (should-not (member "-W" (car cmds)))))))

(ert-deftest dtq-scheduler-probe-shares-generation-and-rejects-stale ()
  "R-01: Async probe spawned by dtq--schedule shares attempt generation; older probes are ignored."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/a.bin")
                              :dest "/ssh:bob@hostB:/backup/"))
          (sentinels nil))
      (setf (dtq-job-backend job) 'tramp-worker
            (dtq-job-preferred-backend job) 'rsync-remote
            (dtq-job-fallback-count job) 1
            (dtq-job-last-probe-at job) 0.0)
      (setq dtq--jobs (list job))
      (cl-letf (((symbol-function 'make-process)
                 (lambda (&rest plist)
                   (push (plist-get plist :sentinel) sentinels)
                   'fake-proc))
                ((symbol-function 'process-status) (lambda (_p) 'exit))
                ((symbol-function 'process-exit-status) (lambda (_p) 0))
                ((symbol-function 'dtq--start-job) #'ignore))
        ;; Attempt 1: scheduler bumps generation before probe -> current probe succeeds
        (dtq--schedule)
        (let ((s1 (car sentinels)))
          (funcall s1 'fake-proc "finished\n")
          (should (dtq-job-pending-promotion job))
          ;; Attempt 2: scheduler bumps generation again -> s1 from attempt 1 is now stale
          (setf (dtq-job-pending-promotion job) nil
                (dtq-job-state job) 'queued
                (dtq-job-last-probe-at job) 0.0)
          (dtq--schedule)
          (funcall s1 'fake-proc "finished\n")
          (should-not (dtq-job-pending-promotion job)))))))

(ert-deftest dtq-prefix-endpoint-concurrency-cap-honored-with-parallel-threads ()
  "M-04: Prefix rules like \"vol:\" or \"ssh:nas\" in dtq-machine-concurrency-alist are not overridden."
  (dtq-test--with-clean-state
    (let ((dtq-machine-concurrency-alist '(("ssh:nas" . 1) ("*" . 2)))
          (dtq-max-concurrent-global 4)
          (dtq-rsync-parallel-threads 4)
          (started nil))
      (cl-letf (((symbol-function 'dtq--start-job) (lambda (j) (push (dtq-job-id j) started))))
        (dtq-enqueue 'copy '("/tmp/f1" "/tmp/f2" "/tmp/f3") "/ssh:u@nas-01.local:/backup/")
        (should (= 3 (length dtq--jobs)))
        (should (= 1 (length started)))))))

(ert-deftest dtq-substring-cap-honored ()
  "H-01: Hostname substring cap like (\"nas\" . 1) is never overridden by parallel threads."
  (dtq-test--with-clean-state
    (let ((dtq-machine-concurrency-alist '(("nas" . 1) ("*" . 2)))
          (dtq-max-concurrent-global 4)
          (dtq-rsync-parallel-threads 4)
          (started nil))
      (cl-letf (((symbol-function 'dtq--start-job) (lambda (j) (push (dtq-job-id j) started))))
        (dtq-enqueue 'copy '("/tmp/f1" "/tmp/f2" "/tmp/f3") "/ssh:u@nas-01.local:/backup/")
        (should (= 3 (length dtq--jobs)))
        (should (= 1 (length started)))))))

(ert-deftest dtq-launch-save-error-does-not-strand-siblings ()
  "M-01: State save failure inside launch error handler never strands sibling jobs."
  (dtq-test--with-clean-state
    (let* ((j1 (dtq--make-job :op 'copy :sources '("/tmp/a") :dest "/tmp/out1/"))
           (j2 (dtq--make-job :op 'copy :sources '("/tmp/b") :dest "/tmp/out2/"))
           (started nil))
      (setq dtq--jobs (list j1 j2))
      (cl-letf (((symbol-function 'dtq-save-state) (lambda () (error "disk full")))
                ((symbol-function 'dtq--start-job)
                 (lambda (j)
                   (if (eq j j1)
                       (error "spawn failed")
                     (push (dtq-job-id j) started)))))
        (dtq--schedule)
        (should (eq 'failed (dtq-job-state j1)))
        (should (member (dtq-job-id j2) started))))))

(ert-deftest dtq-probe-survives-real-launch ()
  "M-02/R-01: Real dtq--start-job + dtq--launch-job path preserves probe generation."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy
                              :sources '("/ssh:alice@hostA:/srv/a.bin")
                              :dest "/ssh:bob@hostB:/backup/"))
          (probe-sentinels nil))
      (setf (dtq-job-backend job) 'tramp-worker
            (dtq-job-preferred-backend job) 'rsync-remote
            (dtq-job-fallback-count job) 1
            (dtq-job-last-probe-at job) 0.0)
      (setq dtq--jobs (list job))
      (cl-letf (((symbol-function 'dtq-save-state) #'ignore)
                ((symbol-function 'process-id) (lambda (_p) 9999))
                ((symbol-function 'process-status) (lambda (_p) 'exit))
                ((symbol-function 'process-exit-status) (lambda (_p) 0))
                ((symbol-function 'make-process)
                 (lambda (&rest plist)
                   (when (string-prefix-p "dtq-probe-" (plist-get plist :name))
                     (push (plist-get plist :sentinel) probe-sentinels))
                   'fake-proc)))
        (dtq--schedule)
        (should (= 1 (length probe-sentinels)))
        (funcall (car probe-sentinels) 'fake-proc "finished\n")
        (should (dtq-job-pending-promotion job))))))

(ert-deftest dtq-manual-resume-disables-whole-file ()
  "M-03/R-02: Public dtq-resume-job disables -W on resumed LAN run while first run keeps -W."
  (dtq-test--with-clean-state
    (let ((job (dtq--make-job :op 'copy :sources '("/tmp/a.bin") :dest "/ssh:u@nas.local:/d/"))
          (cmds nil))
      (setq dtq--jobs (list job))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j) (push (dtq--build-rsync-command j) cmds))))
        (dtq--schedule)
        (should (member "-W" (car cmds)))
        (setf (dtq-job-state job) 'resumable)
        (dtq-resume-job job)
        (should-not (member "-W" (car cmds)))))))

(ert-deftest dtq-test-transient-options-prefix-and-keybindings ()
  "Transient options menu is registered and bound to `O' in queue/Evil/command-bar."
  (should (commandp 'dired-transfer-queue-options))
  (should (get 'dired-transfer-queue-options 'transient--prefix))
  (should (eq (lookup-key dtq-queue-mode-map (kbd "O"))
              'dired-transfer-queue-options))
  (should (string-match-p "\\[O\\]Options" (dtq-ui--command-bar)))
  (let ((evil-bindings nil))
    (cl-letf (((symbol-function 'evil-set-initial-state) #'ignore)
              ((symbol-function 'evil-define-key*)
               (lambda (_state _map &rest bindings)
                 (setq evil-bindings bindings))))
      (dtq--setup-evil-keys))
    (should (eq (plist-get evil-bindings (kbd "O") #'equal)
                'dired-transfer-queue-options))))

(ert-deftest dtq-test-transient-rsync-option-toggles ()
  "Transient rsync & compression commands cycle/toggle/set options cleanly."
  (let ((dtq-rsync-whole-file 'auto)
        (dtq-rsync-checksum-mode 'strict)
        (dtq-rsync-inplace nil)
        (dtq-rsync-use-append-verify nil)
        (dtq-rsync-compress-choice nil)
        (dtq-rsync-extra-args nil)
        (dtq-ssh-cipher nil)
        (dtq-compress-bandwidth-threshold-mbps 25.0)
        (dtq-compress-unknown-wan nil))
    (dtq-opt-cycle-rsync-whole-file)
    (should (eq dtq-rsync-whole-file t))
    (dtq-opt-cycle-rsync-whole-file)
    (should (eq dtq-rsync-whole-file nil))
    (dtq-opt-cycle-rsync-whole-file)
    (should (eq dtq-rsync-whole-file 'auto))

    (dtq-opt-toggle-rsync-checksum-mode)
    (should (eq dtq-rsync-checksum-mode 'fast))
    (dtq-opt-toggle-rsync-checksum-mode)
    (should (eq dtq-rsync-checksum-mode 'strict))

    (dtq-opt-toggle-rsync-inplace)
    (should (eq dtq-rsync-inplace t))
    (dtq-opt-toggle-rsync-append-verify)
    (should (eq dtq-rsync-use-append-verify t))

    (dtq-opt-cycle-rsync-compress-choice)
    (should (eq dtq-rsync-compress-choice 'auto))
    (dtq-opt-cycle-rsync-compress-choice)
    (should (eq dtq-rsync-compress-choice 'zstd))
    (dtq-opt-cycle-rsync-compress-choice)
    (should (eq dtq-rsync-compress-choice 'lz4))
    (dtq-opt-cycle-rsync-compress-choice)
    (should (eq dtq-rsync-compress-choice 'zlib))
    (dtq-opt-cycle-rsync-compress-choice)
    (should (eq dtq-rsync-compress-choice nil))

    (dtq-opt-set-rsync-extra-args "--bwlimit=50000 --exclude='*.tmp'")
    (should (equal dtq-rsync-extra-args '("--bwlimit=50000" "--exclude=*.tmp")))
    (dtq-opt-set-rsync-extra-args "")
    (should (null dtq-rsync-extra-args))

    (dtq-opt-set-ssh-cipher "aes128-gcm@openssh.com")
    (should (equal dtq-ssh-cipher "aes128-gcm@openssh.com"))
    (dtq-opt-set-ssh-cipher "")
    (should (null dtq-ssh-cipher))

    (dtq-opt-set-compress-threshold 40.5)
    (should (= dtq-compress-bandwidth-threshold-mbps 40.5))
    (dtq-opt-toggle-compress-unknown-wan)
    (should (eq dtq-compress-unknown-wan t))))

(ert-deftest dtq-test-transient-blitcp-queue-and-reset ()
  "Transient blitcp/queue commands update variables and reset restores defaults."
  (let ((dtq-prefer-blitcp-local nil)
        (dtq-blitcp-min-size-bytes (* 32 1024 1024))
        (dtq-blitcp-verify nil)
        (dtq-max-concurrent-local 4)
        (dtq-max-concurrent-remote 6)
        (dtq-max-concurrent-global nil)
        (dtq-default-conflict-policy 'overwrite)
        (dtq-echo-area-progress t)
        (dtq-rsync-whole-file t)
        (dtq-rsync-checksum-mode 'fast)
        (dtq-rsync-parallel-threads 4))
    (dtq-opt-cycle-prefer-blitcp)
    (should (eq dtq-prefer-blitcp-local 'large))
    (dtq-opt-cycle-prefer-blitcp)
    (should (eq dtq-prefer-blitcp-local t))
    (dtq-opt-cycle-prefer-blitcp)
    (should (eq dtq-prefer-blitcp-local nil))

    (dtq-opt-set-blitcp-min-size-mib 64)
    (should (= dtq-blitcp-min-size-bytes (* 64 1024 1024)))
    (dtq-opt-toggle-blitcp-verify)
    (should (eq dtq-blitcp-verify t))

    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      (dtq-opt-set-max-concurrent-local 3)
      (dtq-opt-set-max-concurrent-remote 8)
      (dtq-opt-set-max-concurrent-global 6))
    (should (= dtq-max-concurrent-local 3))
    (should (= dtq-max-concurrent-remote 8))
    (should (= dtq-max-concurrent-global 6))
    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      (dtq-opt-set-max-concurrent-global 0))
    (should (null dtq-max-concurrent-global))

    (dtq-opt-cycle-default-conflict-policy)
    (should (eq dtq-default-conflict-policy 'update))
    (dtq-opt-cycle-default-conflict-policy)
    (should (eq dtq-default-conflict-policy 'skip))
    (dtq-opt-cycle-default-conflict-policy)
    (should (eq dtq-default-conflict-policy 'backup))
    (dtq-opt-cycle-default-conflict-policy)
    (should (eq dtq-default-conflict-policy 'overwrite))

    (dtq-opt-toggle-echo-area-progress)
    (should (eq dtq-echo-area-progress nil))

    (cl-letf (((symbol-function 'dtq--schedule) #'ignore))
      (dtq-opt-reset-defaults))
    (should (eq dtq-rsync-whole-file 'auto))
    (should (eq dtq-rsync-checksum-mode 'strict))
    (should (= dtq-rsync-parallel-threads 1))
    (should (eq dtq-prefer-blitcp-local nil))
    (should (= dtq-blitcp-min-size-bytes (* 32 1024 1024)))
    (should (eq dtq-blitcp-verify nil))
    (should (= dtq-max-concurrent-local 4))
    (should (= dtq-max-concurrent-remote 6))
    (should (null dtq-max-concurrent-global))
    (should (eq dtq-echo-area-progress t))))

(ert-deftest dtq-test-transient-option-validation-errors ()
  "Invalid numeric inputs raise user-error without mutating options."
  (let ((dtq-max-concurrent-local 4)
        (dtq-max-concurrent-remote 6)
        (dtq-max-concurrent-global nil)
        (dtq-compress-bandwidth-threshold-mbps 25.0)
        (dtq-blitcp-min-size-bytes (* 32 1024 1024)))
    (should-error (dtq-opt-set-max-concurrent-local 0) :type 'user-error)
    (should (= dtq-max-concurrent-local 4))
    (should-error (dtq-opt-set-max-concurrent-remote 0) :type 'user-error)
    (should (= dtq-max-concurrent-remote 6))
    (should-error (dtq-opt-set-max-concurrent-global -1) :type 'user-error)
    (should (null dtq-max-concurrent-global))
    (should-error (dtq-opt-set-compress-threshold -5) :type 'user-error)
    (should (= dtq-compress-bandwidth-threshold-mbps 25.0))
    (should-error (dtq-opt-set-blitcp-min-size-mib -1) :type 'user-error)
    (should (= dtq-blitcp-min-size-bytes (* 32 1024 1024)))))

(ert-deftest dtq-test-local-remote-pools-no-starvation ()
  "Full remote pool (6) never starves local pool (4), and vice versa."
  (dtq-test--with-clean-state
    (let ((dtq-max-concurrent-local 4)
          (dtq-max-concurrent-remote 6)
          (dtq-max-concurrent-global nil)
          (dtq-machine-concurrency-alist '(("local" . 1) ("vol:" . 1) ("*" . 2)))
          (started nil))
      (cl-letf (((symbol-function 'dtq--start-job)
                 (lambda (j) (push (dtq-job-id j) started)))
                ((symbol-function 'dtq--volume-key)
                 (lambda (path)
                   (if (string-match "/Volumes/\\([^/]+\\)" path)
                       (concat "vol:" (match-string 1 path))
                     "local"))))
        ;; 7 remote jobs across 4 hosts -> exactly 6 start (remote cap = 6), 1 stays queued
        (dotimes (i 7)
          (let ((host (format "h%d" (1+ (/ i 2)))))
            (push (dtq--make-job :op 'copy
                                 :sources (list (format "/tmp/r%d.bin" i))
                                 :dest (format "/ssh:u@%s:/dst/r%d.bin" host i))
                  dtq--jobs)))
        ;; Plus 1 local job -> must start immediately despite remote pool being full!
        (let ((local-job (dtq--make-job :op 'copy
                                        :sources '("/tmp/local-src.bin")
                                        :dest "/Volumes/SSD1/local-dst.bin")))
          (push local-job dtq--jobs)
          (setq dtq--jobs (nreverse dtq--jobs))
          (dtq--schedule)
          (should (eq (dtq-job-state local-job) 'running))
          (should (= (dtq--running-count-in-domain 'remote) 6))
          (should (= (dtq--running-count-in-domain 'local) 1)))))))

(ert-deftest dtq-test-rclone-pass-uri-pointer-and-field ()
  "Option 3: pass://entry and pass://entry#field resolve and obscure secrets."
  (dtq-test--with-clean-state
    (let ((store '(("rclone/nas" . "type: sftp\nhost: nas.local\nuser: gglee\npass: pass://infra/nas\nclient_secret: pass://infra/oauth#secret\n")
                   ("infra/nas"  . "super-secret-pw\nuser: gglee\n")
                   ("infra/oauth" . "ignored-first-line\nsecret: oauth-val-123\n"))))
      (cl-letf (((symbol-function 'dtq--read-pass-full)
                 (lambda (entry) (cdr (assoc entry store))))
                ((symbol-function 'dtq--read-pass-secret)
                 (lambda (entry)
                   (when-let* ((txt (cdr (assoc entry store))))
                     (car (split-string txt "\r?\n" t)))))
                ((symbol-function 'dtq--rclone-obscure)
                 (lambda (plain) (concat "OBS:" plain))))
        (let ((env (dtq--rclone-env-for-remote "nas")))
          (should (member "RCLONE_CONFIG_NAS_TYPE=sftp" env))
          (should (member "RCLONE_CONFIG_NAS_HOST=nas.local" env))
          (should (member "RCLONE_CONFIG_NAS_PASS=OBS:super-secret-pw" env))
          (should (member "RCLONE_CONFIG_NAS_CLIENT_SECRET=oauth-val-123" env)))))))

(ert-deftest dtq-test-rclone-pass-uri-cycle-and-missing-fail-closed ()
  "Option 3: cyclic or missing pass:// pointers signal error instead of leaking literal URI."
  (dtq-test--with-clean-state
    (let ((store '(("rclone/loop" . "type: sftp\npass: pass://a\n")
                   ("a" . "pass://b\n")
                   ("b" . "pass://a\n")
                   ("rclone/missing" . "type: sftp\npass: pass://does/not-exist\n"))))
      (cl-letf (((symbol-function 'dtq--read-pass-full)
                 (lambda (entry) (cdr (assoc entry store))))
                ((symbol-function 'dtq--read-pass-secret)
                 (lambda (entry)
                   (when-let* ((txt (cdr (assoc entry store))))
                     (car (split-string txt "\r?\n" t)))))
                ((symbol-function 'dtq--rclone-obscure)
                 (lambda (plain) (concat "OBS:" plain))))
        (should-error (dtq--rclone-env-for-remote "loop"))
        (should-error (dtq--rclone-env-for-remote "missing"))))))

(ert-deftest dtq-test-rclone-pass-entry-alist-mapping ()
  "Option 1: dtq-rclone-pass-entry-alist maps remote to existing gopass entry (bare pw or kv)."
  (dtq-test--with-clean-state
    (let ((dtq-rclone-pass-entry-alist '(("nas" . "infra/nas")
                                         ("s3b" . (:entry "infra/aws" :key "secret_access_key" :field "secret"))))
          (store '(("infra/nas" . "bare-first-line-pw\nuser: gglee\n")
                   ("infra/aws" . "first\nsecret: aws-sec-999\n"))))
      (cl-letf (((symbol-function 'dtq--read-pass-full)
                 (lambda (entry) (cdr (assoc entry store))))
                ((symbol-function 'dtq--read-pass-secret)
                 (lambda (entry)
                   (when-let* ((txt (cdr (assoc entry store))))
                     (car (split-string txt "\r?\n" t)))))
                ((symbol-function 'dtq--rclone-obscure)
                 (lambda (plain) (concat "OBS:" plain))))
        (let ((nas-env (dtq--rclone-env-for-remote "nas"))
              (s3-env (dtq--rclone-env-for-remote "s3b")))
          (should (member "RCLONE_CONFIG_NAS_USER=gglee" nas-env))
          (should (member "RCLONE_CONFIG_NAS_PASS=OBS:bare-first-line-pw" nas-env))
          (should (member "RCLONE_CONFIG_S3B_SECRET_ACCESS_KEY=aws-sec-999" s3-env)))))))

(ert-deftest dtq-test-rclone-auth-source-fallback-without-rclone-conf ()
  "Option 2: auth-source-pass fallback uses host/user from gopass kv (no rclone.conf needed)."
  (dtq-test--with-clean-state
    (let ((dtq-rclone-auth-source-fallback t)
          (store '(("rclone/nas" . "type: sftp\nhost: nas.local\nuser: gglee\n")))
          (searched nil))
      (cl-letf (((symbol-function 'dtq--read-pass-full)
                 (lambda (entry) (cdr (assoc entry store))))
                ((symbol-function 'dtq--rclone-obscure)
                 (lambda (plain) (concat "OBS:" plain)))
                ((symbol-function 'auth-source-search)
                 (lambda (&rest args)
                   (setq searched args)
                   (list (list :secret (lambda () "from-auth-source"))))))
        (let ((env (dtq--rclone-env-for-remote "nas")))
          (should (equal (plist-get searched :host) "nas.local"))
          (should (equal (plist-get searched :user) "gglee"))
          (should (member "RCLONE_CONFIG_NAS_PASS=OBS:from-auth-source" env)))))))

(ert-deftest dtq-test-rclone-auth-source-fallback-from-rclone-conf ()
  "Option 2: auth-source-pass fallback also works when host/user live in rclone.conf."
  (dtq-test--with-clean-state
    (let* ((tmp (make-temp-file "dtq-rclone-conf-"))
           (process-environment (cons (concat "RCLONE_CONFIG=" tmp) process-environment))
           (dtq-rclone-auth-source-fallback t))
      (unwind-protect
          (progn
            (with-temp-file tmp
              (insert "[nas]\ntype = sftp\nhost = nas.lan\nuser = admin\n"))
            (cl-letf (((symbol-function 'dtq--read-pass-full) (lambda (_entry) nil))
                      ((symbol-function 'dtq--rclone-obscure)
                       (lambda (plain) (concat "OBS:" plain)))
                      ((symbol-function 'auth-source-search)
                       (lambda (&rest args)
                         (when (and (equal (plist-get args :host) "nas.lan")
                                    (equal (plist-get args :user) "admin"))
                           (list (list :secret "conf-auth-pw"))))))
              (let ((env (dtq--rclone-env-for-remote "nas")))
                (should (member "RCLONE_CONFIG_NAS_PASS=OBS:conf-auth-pw" env)))))
        (ignore-errors (delete-file tmp))))))

(provide 'test-dired-transfer-queue)
;;; test-dired-transfer-queue.el ends here
