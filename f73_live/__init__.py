"""F7.3 live write tests — the runner of ``docs/f7.3-live-tests.md`` (D44, list at
``18411fd``, sha256 ``0de41932…``; run approved by D45, ``GATE:bulk``).

The list's §5 is the contract, §3 the test product, §2 the tests, §6 the clean-up
and the residue proof. The brief ``IT/_scansia-programme/briefs/sync-scansia-F7.3-runner.md``
adds six points, each closing a gap in §5's letter: the guard sits on the
transport's ``sess.post`` (both send paths), the document text is allow-listed,
the version header is read on every raw response, R6's read before S2.13, the two
entry points, the run log's summary.

F7's documents are IMPORTED from ``backend.shopify.ops`` / ``backend.services.resolvers``
(the fix branch's bytes, ``contract.CODE_PINS``, ``bbc1cfb``; list 1 ran at ``619e6ae``) — never copied; the test-only documents live
in :mod:`f73_live.documents`, each defined once. No file of the app is changed:
the guard wraps the live transport instance at run time.

Two lists share this machinery (log, send guard, transport wiring, budgets, deadline, clean-up,
residue proof): list 1 (``--list f73``: ``runner.Run``, the guard's ``LIST1`` policy) and list 2
(``--list fixes``: ``check_fixes.FixesRun``, ``docs/f7.3-fixes-live-check.md``, the ``FIXES`` policy).

Entry points (``python -m f73_live``): ``run --list <f73|fixes>`` and
``cleanup --list <f73|fixes> --run-id <RUN_ID>``, all refusing to start without ``--list`` (there is
no default list), ``--live`` and an explicit ``--token-file``. Offline, against the fake store:
``python -m tests.f73_fake --list <f73|fixes> --log-root <dir>``.
"""
