EMACS ?= emacs

.PHONY: test compile clean

compile:
	$(EMACS) -Q --batch -L . --eval '(setq byte-compile-error-on-warn t)' -f batch-byte-compile dired-transfer-queue.el

test:
	$(EMACS) -Q --batch -L . -l ert -l test/test-dired-transfer-queue.el -f ert-run-tests-batch-and-exit

clean:
	rm -f *.elc
