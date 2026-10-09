"""``python -m f73_live run --list {f73,fixes} --live --token-file <path>``
``python -m f73_live cleanup --list {f73,fixes} --run-id <RUN_ID> --live --token-file <path>``

``--list`` names the list: ``f73`` is list 1 (``docs/f7.3-live-tests.md``, run 202610091404),
``fixes`` is list 2 (``docs/f7.3-fixes-live-check.md``). It has NO default — a command without it
is refused, nothing sent — so no run can start on the wrong list; it may stand before the
subcommand (``python -m f73_live --list fixes run …``) or after it, but not differ between them.

Every command refuses to start without ``--live`` and an explicit ``--token-file`` (no
default path, brief addition 5). The token is read from that file's
``SHOPIFY_ADMIN_TOKEN`` line only and goes only into the transport's session
header; no message here ever prints it, a line of the file, or its length.

Exit codes: 0 the run completed and S4 proved no product left; 1 refused, nothing
sent; 2 the run aborted and the clean-up proved no product left; 3 the residue is
NOT proven — re-run ``cleanup --run-id``.
"""
from __future__ import annotations

import argparse
import signal
import sys
from pathlib import Path
from typing import List, Optional

TOKEN_VAR = "SHOPIFY_ADMIN_TOKEN"
LISTS = ("f73", "fixes")


class TokenFileError(RuntimeError):
    """The token file cannot give one token; the message never quotes the file."""


def read_token(path: Path, var: str = TOKEN_VAR) -> str:
    """The value of ``var`` in a dotenv file (``KEY=value``, optional ``export``,
    optional quotes, ``#`` comments). Exactly one line must set it."""
    if not path.is_file():
        raise TokenFileError(f"{path} is not a file")
    found: List[str] = []
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[len("export "):].lstrip()
            key, sep, value = line.partition("=")
            if not sep or key.strip() != var:
                continue
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
                value = value[1:-1]
            else:
                value = value.split(" #", 1)[0].strip()
            found.append(value)
    if len(found) != 1:
        raise TokenFileError(f"{var} is set on {len(found)} lines of {path}, not one")
    token = found[0]
    if not token or not token.isprintable() or any(c.isspace() for c in token):
        raise TokenFileError(f"{var} in {path} is empty or malformed")
    return token


def stop_on_signals() -> None:
    """SIGTERM and SIGHUP (a tool's timeout, a closed terminal) raise KeyboardInterrupt
    in the main thread, so the run still goes to its clean-up. SIGKILL cannot be
    caught: then ``cleanup --run-id`` (the run log names RUN_ID)."""
    def interrupt(signum: int, frame: object) -> None:
        raise KeyboardInterrupt(f"signal {signum}")

    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupt)


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:  # type: ignore[override]
        self.print_usage(sys.stderr)
        self.exit(1, f"refused: {message}\n")


def main(argv: Optional[List[str]] = None) -> int:
    from f73_live.runlog import DEFAULT_ROOT

    parser = _Parser(prog="python -m f73_live",
                     description="F7.3 live write tests: list 1 (docs/f7.3-live-tests.md @18411fd, D45, "
                                 "--list f73) and list 2 (docs/f7.3-fixes-live-check.md, D49, --list fixes).")
    list_help = "required, no default: f73 = list 1, fixes = list 2"
    parser.add_argument("--list", dest="list_top", choices=LISTS, default=None, help=list_help)
    sub = parser.add_subparsers(dest="cmd", required=True, parser_class=_Parser)
    for name in ("run", "cleanup"):
        cmd = sub.add_parser(name, help="the run (list §5)" if name == "run" else "the clean-up (list §6)")
        cmd.add_argument("--list", dest="list_sub", choices=LISTS, default=None, help=list_help)
        cmd.add_argument("--live", action="store_true", help="required: this calls the live store")
        cmd.add_argument("--token-file", type=Path, default=None,
                         help=f"required, no default: the dotenv file whose {TOKEN_VAR} line is the token")
        cmd.add_argument("--log-root", type=Path, default=DEFAULT_ROOT, help=f"default {DEFAULT_ROOT}")
        if name == "cleanup":
            cmd.add_argument("--run-id", required=True, help="the run's RUN_ID (UTC yyyymmddHHMM)")
    args = parser.parse_args(argv)
    named = {x for x in (args.list_top, args.list_sub) if x is not None}
    if not named:
        print("refused: --list is required (f73 = list 1, fixes = list 2; there is no default); nothing sent")
        return 1
    if len(named) > 1:
        print(f"refused: --list names {sorted(named)}: one list per command; nothing sent")
        return 1
    list_name = named.pop()
    if not args.live:
        print("refused: --live is required (this command calls the live store); nothing sent")
        return 1
    if args.token_file is None:
        print("refused: --token-file is required (there is no default path); nothing sent")
        return 1
    try:
        token = read_token(args.token_file)
    except (TokenFileError, OSError, UnicodeDecodeError) as exc:
        print(f"refused: the token file: {type(exc).__name__}: "
              f"{exc if isinstance(exc, TokenFileError) else 'unreadable'}; nothing sent")
        return 1

    from f73_live.runner import Refused, Run, run_cleanup

    stop_on_signals()
    try:
        if list_name == "fixes":
            from f73_live.check_fixes import FixesRun, run_fixes_cleanup

            if args.cmd == "run":
                return FixesRun(token=token, log_root=args.log_root).execute()
            result = run_fixes_cleanup(run_id=args.run_id, token=token, log_root=args.log_root)
        else:
            if args.cmd == "run":
                return Run(token=token, log_root=args.log_root).execute()
            result = run_cleanup(run_id=args.run_id, token=token, log_root=args.log_root)
        return 0 if result["residue_empty"] else 3
    except Refused as exc:
        print(f"refused: {exc}; nothing sent")
        return 1


if __name__ == "__main__":
    sys.exit(main())
