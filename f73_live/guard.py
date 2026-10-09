"""The send guard: every byte the run sends passes here first (list §5 "The guard",
brief additions 1–3).

**Where.** :meth:`SendGuard.wrap` replaces ``sess.post`` on each live transport
instance — the one call both ``_query`` (``transport.py:149``) and ``send_body``
(``:198``) make — and wraps every adapter mounted on that session, so a request
that did not pass the post wrapper is refused at the adapter (a backstop:
nothing leaves unapproved). T3d's second session is wrapped by the same guard.
No source file of the app changes.

**Before a POST** (nothing leaves on a refusal): the URL is the pinned endpoint;
the body is ``{"query", "variables"}`` whose ``query`` is byte-identical to one of
the run's documents (:mod:`f73_live.documents`), its operation type and root
field read off that text; a mutation's root must be the current step's, every
``gid://`` string anywhere in its ``variables`` must be on the allow-list — which
grows only from answers — and the root's own rule must hold (list §5 guard 1–3).
Queries may carry real ids (S0.5 reads a live outlet). The transport's own
re-sends (429 / ``THROTTLED``) pass the same check; the 15-minute deadline and
the budgets are checked at every POST.

**After an answer:** the raw answer and its ``extensions.cost`` are logged; its
``X-Shopify-API-Version`` must read the pin (the transport only logs a warning,
once, ``transport.py:115-122``), and a status other than DRAFT / ARCHIVED, a
collection membership or a non-Promo level read on the test products aborts the
run (list §5 guard 3). In the clean-up these are recorded, never blocking: the
clean-up is where an abort goes.

**Two lists, one machinery.** What differs per list is a :class:`Policy`: the documents
it sends, the mutation rules, the statuses, the locations a level of ``A`` / ``B`` may
sit at, the budgets. :data:`LIST1` is list 1's (``docs/f7.3-live-tests.md`` §5), unchanged
but for the two bodies the fix branch changed; :data:`FIXES` is list 2's
(``docs/f7.3-fixes-live-check.md`` §5): Magazzino beside Promo, no unit ever written at
Magazzino, the levels read off ``D12`` / ``D13`` answers by what was asked (so a level id
is "read at M on J1" because the guard saw the answer to that question, not because the
runner says so).
"""
from __future__ import annotations

import json
import re
import threading
import time
from collections import Counter
from dataclasses import asdict, dataclass
from typing import Any, Callable, Dict, FrozenSet, Iterator, List, Mapping, Optional, Set, Tuple

from requests.adapters import BaseAdapter

from f73_live import contract
from f73_live.documents import BY_NAME, DOCUMENTS, Doc, describe
from f73_live.runlog import RunLog


class RunStop(BaseException):
    """Ends the run and sends it to the clean-up. A ``BaseException`` on purpose:
    the transport catches ``requests`` exceptions only (so ``_query`` never
    retries it) and F7's ops catch none, so no ``except Exception`` on its way
    out can swallow it."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class GuardRefusal(RunStop):
    """A POST refused before any byte left."""


class GuardAbort(RunStop):
    """An abort condition read off an answer, a step's check or the clock."""


ALLOW_ROLES = ("P", "OS", "A", "A1", "A2", "I1", "I2", "L1", "L2", "B", "B1", "B2", "J1", "J2")
# list 2 §5 guard 1: P, M (S0.1); A, A1, A2, I1, I2 (S1.1); B (S2.1: D1 selects no variant); B1, B2, J1, J2
# (S2.4's D13); each level id read on them is learned from the answers, not named here.
FIXES_ALLOW_ROLES = ("P", "M", "A", "A1", "A2", "I1", "I2", "B", "B1", "B2", "J1", "J2")
PRODUCT_ROLES = ("A", "B")
ITEM_ROLES = ("I1", "I2", "J1", "J2")
LIVE_STATUSES = frozenset({"DRAFT", "ARCHIVED"})
_GID = re.compile(r"gid://[^\s\"'<>\\]*", re.IGNORECASE)
_HEADERS_KEPT = ("X-Shopify-API-Version", "X-Request-Id", "Retry-After", "Content-Type", "Date")


def gids(node: Any, path: str = "variables") -> Iterator[Tuple[str, str]]:
    """Every ``gid://…`` string anywhere in ``node`` (keys included), with its path."""
    if isinstance(node, dict):
        for k, v in node.items():
            yield from gids(k, f"{path}.<key>")
            yield from gids(v, f"{path}.{k}")
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from gids(v, f"{path}[{i}]")
    elif isinstance(node, str):
        for m in _GID.finditer(node):
            yield m.group(0), path


def strings(node: Any) -> Iterator[str]:
    """Every string value anywhere in ``node`` (keys excluded)."""
    if isinstance(node, dict):
        for v in node.values():
            yield from strings(v)
    elif isinstance(node, list):
        for v in node:
            yield from strings(v)
    elif isinstance(node, str):
        yield node


def _has_key(node: Any, key: str) -> bool:
    if isinstance(node, dict):
        return key in node or any(_has_key(v, key) for v in node.values())
    if isinstance(node, list):
        return any(_has_key(v, key) for v in node)
    return False


def _no_duplicate_keys(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise ValueError(f"duplicate key {k!r}")
        out[k] = v
    return out


Rule = Callable[["SendGuard", Dict[str, Any], bool, Doc], Optional[str]]


@dataclass(frozen=True)
class Policy:
    """What one list lets through; the guard's machinery around it is shared."""

    name: str                          # the CLI's --list value
    allow_roles: Tuple[str, ...]       # the roles whose ids the allow-list takes
    docs: Optional[FrozenSet[str]]     # the document names this list sends (None: every registered one)
    rules: Mapping[str, Rule]          # mutation root -> the rule its variables must satisfy
    live_statuses: Tuple[str, ...]     # a status outside these, read on A / B, aborts
    level_locations: Tuple[str, ...]   # a level of A / B anywhere else aborts
    level_label: str                   # how that abort names such a level
    zero_at: Tuple[str, ...]           # a quantity other than 0 read here on A / B aborts
    learn: bool                        # learn level ids and image URLs from the answers (list 2)
    budget: Tuple[int, int, int]       # the run's calls, mutations, POSTs


@dataclass
class Call:
    seq: int
    tag: str
    mode: str
    step: str
    doc: str
    op: str
    root: str
    resend: bool
    req_file: str
    ans_file: Optional[str] = None
    status: Optional[int] = None
    outcome: str = "pending"
    version: Optional[str] = None
    request_id: Optional[str] = None
    cost: Optional[Dict[str, Any]] = None
    elapsed_ms: Optional[int] = None


class _ApprovalAdapter(BaseAdapter):
    """Wraps an adapter of a guarded session: a request it is handed must be the
    one the post wrapper approved on this thread, or it never reaches ``inner``."""

    def __init__(self, guard: "SendGuard", inner: Optional[BaseAdapter]) -> None:
        super().__init__()
        self.guard = guard
        self.inner = inner

    def send(self, request, **kwargs):  # type: ignore[override]
        self.guard._consume_approval(request)
        return self.inner.send(request, **kwargs)

    def close(self) -> None:
        if self.inner is not None:
            self.inner.close()


class SendGuard:
    def __init__(self, marker: contract.Marker, log: RunLog, *, clock: Callable[[], float] = time.time,
                 url: str = contract.GRAPHQL_URL, policy: Optional[Policy] = None) -> None:
        self.policy = policy if policy is not None else LIST1
        self.marker = marker
        self.log = log
        self.clock = clock
        self.url = url
        self.mode = "run"
        self.lock = threading.RLock()
        self._local = threading.local()
        self.ids: Dict[str, str] = {}
        self.seen: Set[str] = set()
        self.keys: Set[str] = set()
        self.verified: Set[str] = set()
        self.step = "-"
        self.step_roots: frozenset = frozenset()
        self.aborted: Optional[str] = None
        self.t_create: Optional[float] = None
        self.calls: List[Call] = []
        self.refusals: List[Dict[str, Any]] = []
        self.findings: List[str] = []
        self.closed = False
        self.urls: List[str] = []                       # list 2: the image URLs bound at S0.4 (productSet's `files` only)
        self.seen_urls: Set[str] = set()
        self.level_at: Dict[Tuple[str, str], Set[str]] = {}   # (inventory item, location) -> level ids read there
        self._barrier: Optional[threading.Barrier] = None
        self._barrier_left = 0
        self._seq = 0
        self._budget()

    # -- state ------------------------------------------------------------------------------------
    def _budget(self) -> None:
        self.n_calls = self.n_posts = self.n_mutations = 0
        self.root_counts: Counter = Counter()
        if self.mode == "run":
            self.max_calls, self.max_mutations, self.max_posts = self.policy.budget
        else:
            self.max_calls, self.max_mutations, self.max_posts = (
                contract.MAX_CLEANUP_CALLS, contract.MAX_CLEANUP_MUTATIONS, contract.MAX_CLEANUP_POSTS)

    @property
    def allow_list(self) -> Set[str]:
        """The run's ids read off answers; in the clean-up also every product that
        passed the marker check on an answer read in this process (§6 step 2) —
        a product created by a send whose answer was lost was never bound."""
        bound = {self.ids[r] for r in self.policy.allow_roles if r in self.ids}
        bound |= {level for ids in self.level_at.values() for level in ids}   # list 2: read on A / B's items
        return bound | self.verified if self.mode == "cleanup" else bound

    def enter_cleanup(self, log: RunLog) -> None:
        """From here only reads and ``productDelete`` of a marker-verified product."""
        with self.lock:
            self.mode = "cleanup"
            self.log = log
            self.step, self.step_roots = "-", frozenset()
            self.closed = False
            self._budget()
            log.event("mode", mode="cleanup", run_aborted=self.aborted)

    def close(self) -> None:
        with self.lock:
            self.closed = True

    def set_step(self, name: str, roots: Tuple[str, ...] = ()) -> None:
        with self.lock:
            self.step, self.step_roots = name, frozenset(roots)

    def arm_barrier(self, parties: int, timeout: float = 30.0) -> None:
        """T3d: the next ``parties`` approved POSTs wait for each other, then leave."""
        with self.lock:
            self._barrier = threading.Barrier(parties, timeout=timeout)
            self._barrier_left = parties

    def last_json(self) -> Any:
        """The parsed answer of this thread's last POST (None if unparseable)."""
        return getattr(self._local, "last_json", None)

    def bind(self, role: str, gid: Any) -> str:
        """Put an id read off an answer on the allow-list (list §5 guard 1)."""
        with self.lock:
            if not isinstance(gid, str) or not gid.startswith("gid://shopify/"):
                self.stop(f"bind {role}: not a GID: {gid!r}")
            if gid not in self.seen:
                self.stop(f"bind {role}: {gid} was read in no answer")
            if role == "P" and gid != contract.PROMO:
                self.stop(f"bind P: {gid} is not the list's Promo {contract.PROMO}")
            if role == "OS" and gid != contract.ONLINE_STORE:
                self.stop(f"bind OS: {gid} is not the list's Online Store {contract.ONLINE_STORE}")
            if role == "M" and gid != contract.MAGAZZINO:
                self.stop(f"bind M: {gid} is not the list's Magazzino {contract.MAGAZZINO}")
            old = self.ids.get(role)
            if old is not None and old != gid:
                self.stop(f"bind {role}: already {old}, an answer says {gid}")
            if role not in ("A", "B", "P", "OS"):
                taken = [r for r, v in self.ids.items() if v == gid and r != role]
                if taken:
                    self.stop(f"bind {role}: {gid} is already {taken[0]}")
            if old is None:
                self.ids[role] = gid
                self.log.event("bind", role=role, gid=gid, step=self.step)
            return gid

    def bind_urls(self, urls: List[str]) -> None:
        """List 2 §5 guard 1: X's first two image URLs (S0.4) — each read in an answer — are the only
        ones ``productSet``'s ``files`` may carry; no image URL an answer carried (X's, or another outlet
        member's read on the way to X) appears in any other mutation."""
        with self.lock:
            for url in urls:
                if not isinstance(url, str) or not url.startswith("https://"):
                    self.stop(f"bind urls: not an https URL: {url!r}")
                if url not in self.seen_urls:
                    self.stop(f"bind urls: {url} was read in no answer")
            self.urls = list(urls)
            self.log.event("bind-urls", urls=self.urls, step=self.step)

    def verify_for_delete(self, gid: str) -> None:
        """Clean-up: ``gid`` passed the marker check on an answer read just now."""
        with self.lock:
            if gid not in self.seen:
                raise GuardRefusal(f"verify {gid}: read in no answer")
            self.verified.add(gid)
            self.log.event("verified", gid=gid, step=self.step)

    def abort(self, reason: str) -> None:
        with self.lock:
            if self.mode == "run" and self.aborted is None:
                self.aborted = reason
                self.log.event("abort", reason=reason, step=self.step)

    def stop(self, reason: str) -> None:
        """Abort the run here (no more sends) and unwind to the clean-up."""
        self.abort(reason)
        raise GuardAbort(reason)

    def raise_if_aborted(self) -> None:
        if self.mode == "run" and self.aborted:
            raise GuardAbort(self.aborted)

    # -- wiring ----------------------------------------------------------------------------------
    def wrap(self, transport: Any) -> Any:
        if transport.graphql_url != self.url:
            raise GuardRefusal(f"transport URL {transport.graphql_url} is not {self.url}")
        sess = transport.sess
        if getattr(sess, "_f73_guarded", None) is self:
            return transport
        for prefix in list(sess.adapters):
            sess.adapters[prefix] = _ApprovalAdapter(self, sess.adapters[prefix])
        original = sess.post

        def guarded_post(url: str, data: Any = None, json: Any = None, **kwargs: Any) -> Any:
            return self._post(original, url, data, json, kwargs)

        sess.post = guarded_post
        sess._f73_guarded = self
        # A POST is the transport's own re-send only inside one transport call: each
        # call starts with no "last post", so a deliberate re-send (T3b, T3e, T6) is a
        # new call whatever the answer before it was.
        for name in ("send_body", "_query"):
            method = getattr(transport, name)

            def scoped(body: str, _method: Callable[[str], Any] = method) -> Any:
                self._local.last = None
                return _method(body)

            setattr(transport, name, scoped)
        return transport

    def _consume_approval(self, request: Any) -> None:
        approved = getattr(self._local, "approved", None)
        self._local.approved = None
        body = request.body if isinstance(request.body, bytes) else (request.body or "").encode("utf-8")
        if approved is None or request.method != "POST" or request.url != approved[0] or body != approved[1]:
            with self.lock:
                self._refusal("a request reached the session's adapter without the guard's approval", body, "-")

    # -- the POST ----------------------------------------------------------------------------------
    def _post(self, original: Callable[..., Any], url: str, data: Any, json_arg: Any,
              kwargs: Dict[str, Any]) -> Any:
        with self.lock:
            call, body = self._approve(url, data, json_arg, kwargs)
            barrier = None
            if self._barrier is not None and self._barrier_left > 0:
                self._barrier_left -= 1
                barrier = self._barrier
                if self._barrier_left == 0:
                    self._barrier = None
        if barrier is not None:
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                with self.lock:
                    call.outcome = "refused:barrier"
                    self.log.call(asdict(call))
                    self._refusal("T3d: the pair could not leave together (barrier broken)", None, call.doc)
        self._local.approved = (url, body)
        started = time.monotonic()
        try:
            resp = original(url, data=data, allow_redirects=False, **kwargs)
        except BaseException as exc:
            with self.lock:
                self._local.approved = None
                call.outcome = f"exception:{type(exc).__name__}"
                call.elapsed_ms = int((time.monotonic() - started) * 1000)
                self._local.last = (body, "exception")
                self._local.last_json = None
                self.log.call(asdict(call))
            raise
        self._local.approved = None
        with self.lock:
            self._answer(call, body, resp, started)
        return resp

    def _refusal(self, reason: str, body: Optional[bytes], doc: str) -> None:
        if self._barrier is not None:  # T3d: a pair with one side refused leaves on neither side
            self._barrier.abort()
            self._barrier, self._barrier_left = None, 0
        rec: Dict[str, Any] = {"mode": self.mode, "step": self.step, "doc": doc, "reason": reason}
        if body is not None:
            self._seq += 1
            rec["file"] = self.log.write_bytes(self.log.name(self._seq, self.step, doc, "refused"), body)
        self.refusals.append(rec)
        self.log.event("refusal", **rec)
        if self.mode == "run" and self.aborted is None:
            self.aborted = f"guard refusal at {self.step}: {reason}"
            self.log.event("abort", reason=self.aborted, step=self.step)
        raise GuardRefusal(reason)

    def _approve(self, url: str, data: Any, json_arg: Any, kwargs: Dict[str, Any]) -> Tuple[Call, bytes]:
        body = bytes(data) if isinstance(data, (bytes, bytearray)) else None
        if self.closed:
            self._refusal("the guard is closed", body, "-")
        if url != self.url:
            self._refusal(f"URL {url!r} is not the pinned endpoint", body, "-")
        if json_arg is not None or set(kwargs) - {"timeout"}:
            self._refusal(f"unexpected post arguments {sorted(set(kwargs) | ({'json'} if json_arg is not None else set()))}",
                          body, "-")
        if body is None:
            self._refusal(f"the body is {type(data).__name__}, not bytes", None, "-")
        try:
            doc = json.loads(body.decode("utf-8"), object_pairs_hook=_no_duplicate_keys)
        except (UnicodeDecodeError, ValueError) as exc:
            self._refusal(f"the body is not one JSON object ({exc})", body, "-")
        if not isinstance(doc, dict) or list(doc) != ["query", "variables"]:
            self._refusal("the body must be exactly {query, variables}", body, "-")
        query, variables = doc["query"], doc["variables"]
        spec: Optional[Doc] = DOCUMENTS.get(query) if isinstance(query, str) else None
        if spec is None:
            self._refusal(f"document not among the run's ({describe(query)})", body, "UNLISTED")
        if self.policy.docs is not None and spec.name not in self.policy.docs:
            self._refusal(f"document not among the run's ({describe(query)}; {spec.name} is not sent by the "
                          f"{self.policy.name} list)", body, spec.name)
        if not isinstance(variables, dict):
            self._refusal("variables must be an object", body, spec.name)
        is_mut = spec.op == "mutation"
        root = spec.roots[0]
        resend = self._is_resend(body, is_mut)
        if self.mode == "run":
            if self.aborted:
                self._refusal(f"the run is aborted ({self.aborted})", body, spec.name)
            if self.t_create is not None and self.clock() - self.t_create > contract.RUN_DEADLINE_S:
                self._refusal(f"{contract.RUN_DEADLINE_S // 60} minutes elapsed since S1.1", body, spec.name)
        if self.n_posts >= self.max_posts:
            self._refusal(f"POST budget {self.max_posts} spent", body, spec.name)
        if not resend and self.n_calls >= self.max_calls:
            self._refusal(f"call budget {self.max_calls} spent", body, spec.name)
        if is_mut:
            if not resend and self.n_mutations >= self.max_mutations:
                self._refusal(f"mutation budget {self.max_mutations} spent", body, spec.name)
            if root not in self.step_roots:
                self._refusal(f"{root} is not step {self.step}'s (allowed: {sorted(self.step_roots) or 'none'})",
                              body, spec.name)
            allowed = self.allow_list
            for gid, path in gids(variables):
                if gid not in allowed:
                    self._refusal(f"{gid} at {path} is not on the allow-list", body, spec.name)
            if self.seen_urls and root != "productSet" and any(x in self.seen_urls for x in strings(variables)):
                # S0.4 may read up to three outlet members: any image URL an answer carried is for `files` only
                self._refusal("an image URL read in an answer outside productSet's files", body, spec.name)
            rule = self.policy.rules.get(root)
            if rule is None:
                self._refusal(f"no rule for mutation root {root}", body, spec.name)
            why = rule(self, variables, resend, spec)
            if why:
                self._refusal(f"{root}: {why}", body, spec.name)
            if root == "productSet" and self.t_create is None:
                self.t_create = self.clock()
        self.n_posts += 1
        if not resend:
            self.n_calls += 1
            if is_mut:
                self.n_mutations += 1
                self.root_counts[root] += 1
        self._seq += 1
        req = self.log.write_bytes(self.log.name(self._seq, self.step, spec.name, "req"), body)
        call = Call(self._seq, self.log.tag, self.mode, self.step, spec.name, spec.op, root, resend, req)
        self.calls.append(call)
        self._local.request = (spec.name, variables)    # what was asked: the answer's scan reads it
        return call, body

    def _is_resend(self, body: bytes, is_mut: bool) -> bool:
        """The transport's own re-send of the body it just posted on this thread: a
        mutation only after 429 / THROTTLED (it did not run), a read also after a
        5xx or a network error (``transport.py:144-187``)."""
        last = getattr(self._local, "last", None)
        if not last or last[0] != body:
            return False
        return last[1] in ({"429", "THROTTLED"} if is_mut else {"429", "THROTTLED", "5xx", "exception"})

    # -- the answer -------------------------------------------------------------------------------
    def _answer(self, call: Call, body: bytes, resp: Any, started: float) -> None:
        raw = resp.content or b""
        headers = getattr(resp, "headers", None) or {}
        call.status = resp.status_code
        call.elapsed_ms = int((time.monotonic() - started) * 1000)
        call.version = headers.get("X-Shopify-API-Version")
        call.request_id = headers.get("X-Request-Id")
        call.ans_file = self.log.write_bytes(self.log.name(call.seq, call.step, call.doc, "ans"), raw)
        data: Any = None
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            data = None
        codes: List[str] = []
        if isinstance(data, dict):
            call.cost = (data.get("extensions") or {}).get("cost")
            for e in data.get("errors") or []:
                code = ((e or {}).get("extensions") or {}).get("code") if isinstance(e, dict) else None
                if code:
                    codes.append(str(code))
            for gid, _ in gids(data):
                self.seen.add(gid)
            if self.policy.learn:
                self.seen_urls.update(x for x in strings(data) if x.startswith("https://"))
        status = call.status
        if status == 429:
            call.outcome = "429"
        elif 500 <= status < 600:
            call.outcome = "5xx"
        elif "THROTTLED" in codes:
            call.outcome = "THROTTLED"
        elif status >= 400:
            call.outcome = f"http{status}"
        elif isinstance(data, dict) and "errors" in data:
            call.outcome = "errors:" + ",".join(codes or ["?"])
        else:
            call.outcome = "ok" if isinstance(data, dict) else "unparsed"
        self._local.last = (body, call.outcome)
        self._local.last_json = data
        self.log.call({**asdict(call), "headers": {k: headers.get(k) for k in _HEADERS_KEPT if headers.get(k)}})
        if call.version != contract.API_VERSION:
            self._answer_abort(f"X-Shopify-API-Version is {call.version!r} on {call.doc} at {call.step} "
                               f"(pinned {contract.API_VERSION})")
        if isinstance(data, dict) and isinstance(data.get("data"), dict):
            asked_doc, asked_vars = getattr(self._local, "request", (call.doc, {}))
            self._scan(data["data"], asked_doc, asked_vars)

    def _answer_abort(self, reason: str) -> None:
        if self.mode == "run":
            self.stop(reason)
        self.findings.append(reason)
        self.log.event("finding", reason=reason, step=self.step)

    def _scan(self, root: Any, doc: str = "", variables: Optional[Dict[str, Any]] = None) -> None:
        """list §5 guard 3 on every answer: the test products' status, collections
        and levels, wherever an answer carries them."""
        prods = {self.ids[r] for r in PRODUCT_ROLES if r in self.ids}
        items = {self.ids[r] for r in ITEM_ROLES if r in self.ids}
        if not prods and not items:
            return
        stack = [root]
        while stack:
            n = stack.pop()
            if isinstance(n, list):
                stack.extend(n)
                continue
            if not isinstance(n, dict):
                continue
            gid = n.get("id")
            if gid in prods:
                if "status" in n and n["status"] not in self.policy.live_statuses:
                    self._answer_abort(f"status {n['status']!r} read on {gid} at {self.step}")
                cols = n.get("collections")
                if isinstance(cols, dict) and (cols.get("nodes") or []):
                    names = ", ".join(f"{c.get('id')} ({c.get('handle')})" for c in cols["nodes"] if isinstance(c, dict))
                    self._answer_abort(f"{gid} is in collection(s) {names} at {self.step}")
                if n.get("inCollection") is True:
                    self._answer_abort(f"{gid} reads inCollection true (the outlet) at {self.step}")
            if gid in items and isinstance(n.get("inventoryLevels"), dict):
                for lvl in n["inventoryLevels"].get("nodes") or []:
                    loc = ((lvl or {}).get("location") or {}).get("id") if isinstance(lvl, dict) else None
                    if loc not in self.policy.level_locations:
                        self._answer_abort(f"{self.policy.level_label} ({loc}) read on item {gid} at {self.step}")
            stack.extend(n.values())
        if self.policy.learn and variables is not None and isinstance(root, dict):
            self._scan_levels(root, doc, variables, prods, items)

    def _scan_levels(self, data: Dict[str, Any], doc: str, variables: Dict[str, Any], prods: Set[str],
                     items: Set[str]) -> None:
        """List 2 §5 guard 3 and guard 1 on ``D13`` / ``D12`` answers, by what was asked: the product
        (or item) and location in the request, not the roles the runner has bound so far — B's items
        are unbound when D13 first reads them. Each level read is learned (its id joins the allow-list,
        and is "read at <location> on <item>" for the deactivation rule); a location outside the
        policy's, or a quantity other than 0 at a ``zero_at`` location, aborts."""
        rows: List[Tuple[Any, Any, Any, Any]] = []        # (item, location, level id, quantities)
        if doc == "D13" and variables.get("id") in prods:
            for var in ((data.get("node") or {}).get("variants") or {}).get("nodes") or []:
                item = (var or {}).get("inventoryItem") or {}
                for lvl in (item.get("inventoryLevels") or {}).get("nodes") or []:
                    lvl = lvl or {}
                    rows.append((item.get("id"), (lvl.get("location") or {}).get("id"), lvl.get("id"),
                                 lvl.get("quantities")))
        elif doc == "D12" and variables.get("id") in items:
            lvl = (data.get("inventoryItem") or {}).get("inventoryLevel")
            if isinstance(lvl, dict):
                rows.append((variables["id"], variables.get("loc"), lvl.get("id"), lvl.get("quantities")))
        for item, loc, level_id, quantities in rows:
            if loc not in self.policy.level_locations:
                self._answer_abort(f"{self.policy.level_label} ({loc}) read on item {item} at {self.step}")
            if isinstance(item, str) and isinstance(loc, str) and isinstance(level_id, str):
                self.level_at.setdefault((item, loc), set()).add(level_id)
            if loc in self.policy.zero_at:
                bad = [q for q in quantities or [] if isinstance(q, dict) and isinstance(q.get("quantity"), int)
                       and q["quantity"] != 0]
                if bad:
                    self._answer_abort(f"a quantity {bad[0]['quantity']} ({bad[0].get('name')}) read at {loc} on "
                                       f"item {item} at {self.step}")


# -- the mutation rules (list §5 guard 2) ---------------------------------------------------------
# Each returns None when the variables are the step's, else why not. The generic
# gid sweep has already run: every id here is on the allow-list.

def _id(g: SendGuard, role: str) -> Optional[str]:
    return g.ids.get(role)


def _rule_product_set(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    if not resend and g.root_counts["productSet"] >= 1:
        return "sent once already"
    inp = v.get("input") if list(v) == ["input"] else None
    if not isinstance(inp, dict):
        return "variables must be {input}"
    if _has_key(inp, "id"):
        return "the input carries an id"
    m = g.marker
    if (inp.get("title"), inp.get("handle"), inp.get("vendor"), inp.get("productType")) != (
            m.title, m.handle, m.vendor, m.product_type):
        return "the input lacks the marker (title / handle / vendor / productType)"
    if inp.get("status") != "DRAFT":
        return f"status {inp.get('status')!r}, not DRAFT"
    if any((x or {}).get("sku") != m.sku for x in inp.get("variants") or [{}]):
        return "a variant without the marker SKU"
    if inp != contract.product_set_input(m, contract.PROMO):
        return "the input is not list §3's"
    return None


def _rule_product_duplicate(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    if not resend and g.root_counts["productDuplicate"] >= 1:
        return "sent once already"
    # Re-pinned to the fix branch (bbc1cfb): D1 sends `includeImages: true` (F3), so the
    # variables are the 619e6ae ones plus it — `is True`, not `== True` (1 == True).
    a = _id(g, "A")
    if a is None or v.get("includeImages") is not True or {k: x for k, x in v.items() if k != "includeImages"} != {
            "productId": a, "newTitle": g.marker.dup_title, "newStatus": "DRAFT"}:
        return "only A, to the DUP title, as DRAFT, with includeImages true"
    return None


_BULK_KEYS = {"id", "inventoryPolicy", "inventoryItem", "price", "compareAtPrice"}


def _rule_variants_bulk_update(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    b = _id(g, "B")
    if b is None or set(v) != {"productId", "variants"} or v.get("productId") != b:
        return "only on B"
    rows = v.get("variants")
    ok_ids = {_id(g, "B1"), _id(g, "B2")} - {None}
    if not isinstance(rows, list) or not rows:
        return "variants must be a non-empty list"
    seen: Set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("id") not in ok_ids or row["id"] in seen:
            return "each row one of B1 / B2, once"
        seen.add(row["id"])
        if set(row) - _BULK_KEYS:
            return f"fields {sorted(set(row) - _BULK_KEYS)} are not sent"
        if "inventoryPolicy" in row and row["inventoryPolicy"] != "DENY":
            return "inventoryPolicy must be DENY"
        if "inventoryItem" in row and row["inventoryItem"] != {"tracked": True}:
            return "inventoryItem must be {tracked: true}"
        if "price" in row and row["price"] != "30.00":
            return "price must be 30.00"
        if "compareAtPrice" in row and row["compareAtPrice"] not in ("1.00", None):
            return "compareAtPrice must be 1.00 or null"
    return None


def _rule_product_update(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    b = _id(g, "B")
    p = v.get("product") if list(v) == ["product"] else None
    if b is None or not isinstance(p, dict) or set(p) != {"id", "status"} or p.get("id") != b:
        return "only {id: B, status}"
    if p.get("status") not in ("ARCHIVED", "DRAFT"):
        return f"status {p.get('status')!r}: only ARCHIVED or DRAFT (ACTIVE is never sent)"
    return None


def _rule_publish(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    b, os_ = _id(g, "B"), _id(g, "OS")
    if b is None or v.get("id") != b:
        return "only on B"
    if os_ is None or v != {"id": b, "publicationId": os_, "input": [{"publicationId": os_}]}:
        return "only to the Online Store publication OS"
    return None


def _rule_unpublish(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    b, os_ = _id(g, "B"), _id(g, "OS")
    if b is None or os_ is None or v != {"id": b, "input": [{"publicationId": os_}]}:
        return "only B from OS"
    return None


def _rule_product_delete(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    inp = v.get("input") if list(v) == ["input"] else None
    gid = inp.get("id") if isinstance(inp, dict) and list(inp) == ["id"] else None
    if g.mode == "run":
        if gid is None or gid not in {_id(g, "A"), _id(g, "B")} - {None}:
            return "only A or B"
        return None
    if gid is None or gid not in g.verified:
        return f"{gid} did not pass the marker check"
    return None


def _rule_adjust(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    if set(v) != {"input", "idempotencyKey"} or v.get("idempotencyKey") not in g.keys:
        return "the key must be one of the run's (written to the log before any send)"
    inp = v.get("input")
    if not isinstance(inp, dict) or set(inp) - {"name", "reason", "changes"}:
        return "input is {name, reason, changes}"
    if inp.get("name") != "available" or inp.get("reason") != "correction":
        return "name available, reason correction"
    changes = inp.get("changes")
    if not isinstance(changes, list) or len(changes) != 1:
        return "one change"
    ch = changes[0]
    if not isinstance(ch, dict) or set(ch) != {"inventoryItemId", "locationId", "delta", "changeFromQuantity"}:
        return "a change is {inventoryItemId, locationId, delta, changeFromQuantity}"
    if ch.get("locationId") != _id(g, "P"):
        return "locationId must be P"
    if ch.get("inventoryItemId") not in {_id(g, "I1"), _id(g, "I2")} - {None}:
        return "the item must be I1 or I2"
    delta, cfq = ch.get("delta"), ch.get("changeFromQuantity")
    if not isinstance(delta, int) or isinstance(delta, bool) or abs(delta) > 10:
        return "delta must be a small integer"
    if cfq is not None and (not isinstance(cfq, int) or isinstance(cfq, bool)):
        return "changeFromQuantity must be an integer or null"
    return None


def _rule_activate(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    # Re-pinned to the fix branch (bbc1cfb): `ops.activate_request` sends `available` 0
    # only — the store refuses `available` and `onHand` together (run 202610091404,
    # R053) — so list 1's rule takes that body, not the 619e6ae one with `onHand` 0.
    if set(v) != {"inventoryItemId", "locationId", "available", "idempotencyKey"}:
        return "variables are {inventoryItemId, locationId, available, idempotencyKey}"
    if v.get("locationId") != _id(g, "P"):
        return "locationId must be P"
    if v.get("inventoryItemId") not in {_id(g, "I1"), _id(g, "I2")} - {None}:
        return "the item must be I1 or I2"
    if v.get("available") != 0 or v.get("idempotencyKey") not in g.keys:
        return "available 0 and one of the run's keys"
    return None


def _rule_deactivate(g: SendGuard, v: Dict[str, Any], resend: bool) -> Optional[str]:
    l2 = _id(g, "L2")
    if l2 is None or v != {"inventoryLevelId": l2}:
        return "only I2's Promo level"
    return None


_RULES: Dict[str, Callable[[SendGuard, Dict[str, Any], bool], Optional[str]]] = {
    "productSet": _rule_product_set,
    "productDuplicate": _rule_product_duplicate,
    "productVariantsBulkUpdate": _rule_variants_bulk_update,
    "productUpdate": _rule_product_update,
    "publishablePublish": _rule_publish,
    "publishableUnpublish": _rule_unpublish,
    "productDelete": _rule_product_delete,
    "inventoryAdjustQuantities": _rule_adjust,
    "inventoryActivate": _rule_activate,
    "inventoryDeactivate": _rule_deactivate,
}


# -- list 2's mutation rules (docs/f7.3-fixes-live-check.md §5 "The guard", rule 2) ------------------
# Same contract as above, plus the document the body was built from. Magazzino (`M`) is on the
# allow-list, so the id sweep lets it through: what keeps a unit or an activation from ever landing
# there is these rules.

FIXES_ITEM_ROLES = ("I1", "I2", "J1", "J2")
_NEW_ACTIVATION = ("inventoryItemId", "locationId", "available", "idempotencyKey")
_OLD_ACTIVATION = ("inventoryItemId", "locationId", "available", "onHand", "idempotencyKey")


def _is_int(x: Any, value: Optional[int] = None) -> bool:
    return isinstance(x, int) and not isinstance(x, bool) and (value is None or x == value)


def _fixes_items(g: SendGuard) -> Set[str]:
    return {g.ids[r] for r in FIXES_ITEM_ROLES if r in g.ids}


def _rule2_product_set(g: SendGuard, v: Dict[str, Any], resend: bool, doc: Doc) -> Optional[str]:
    """``productSet`` once, no ``id``, the marker, every ``inventoryQuantities`` entry at M with quantity
    0 and no other location, ``files`` = the S0.4 URLs — and the whole input equal to list 2 §3's."""
    if not resend and g.root_counts["productSet"] >= 1:
        return "sent once already"
    inp = v.get("input") if list(v) == ["input"] else None
    if not isinstance(inp, dict):
        return "variables must be {input}"
    if _has_key(inp, "id"):
        return "the input carries an id"
    m = g.marker
    if (inp.get("title"), inp.get("handle"), inp.get("vendor"), inp.get("productType")) != (
            m.title, m.handle, m.vendor, m.product_type):
        return "the input lacks the marker (title / handle / vendor / productType)"
    if inp.get("status") != "DRAFT":
        return f"status {inp.get('status')!r}, not DRAFT"
    variants = inp.get("variants")
    if not isinstance(variants, list) or not variants:
        return "the input has no variants"
    mag = _id(g, "M")
    for var in variants:
        if not isinstance(var, dict) or var.get("sku") != m.sku:
            return "a variant without the marker SKU"
        quantities = var.get("inventoryQuantities")
        if mag is None or not isinstance(quantities, list) or not quantities or not all(
                isinstance(q, dict) and set(q) == {"locationId", "name", "quantity"} and q["locationId"] == mag
                and q["name"] == "available" and _is_int(q["quantity"], 0) for q in quantities):
            return ("every inventoryQuantities entry must be {locationId: M, name: available, quantity: 0}: "
                    "no quantity at Promo or any other location, no unit at Magazzino")
    if not g.urls or inp.get("files") != [{"originalSource": u, "contentType": "IMAGE", "alt": ""} for u in g.urls]:
        return "files must be X's first two image URLs, bound at S0.4 from an answer, and nothing else"
    if inp != contract.product_set_input_fixes(m, g.urls, mag):
        return "the input is not list 2 §3's"
    return None


def _rule2_activate(g: SendGuard, v: Dict[str, Any], resend: bool, doc: Doc) -> Optional[str]:
    """``inventoryActivate`` at P on one of the four items — never M. The new body (``available``
    only: D10) anywhere the step allows; the old one (``available`` and ``onHand``: T.activateOld,
    C4) at S5.1 only."""
    old = doc.name == "T.activateOld"
    shape = _OLD_ACTIVATION if old else _NEW_ACTIVATION
    if set(v) != set(shape):
        return f"variables are {{{', '.join(shape)}}}"
    loc = v.get("locationId")
    if loc is not None and loc == _id(g, "M"):
        return "never at Magazzino: locationId must be P"
    if loc != _id(g, "P"):
        return "locationId must be P"
    if v.get("inventoryItemId") not in _fixes_items(g):
        return "the item must be one of I1, I2, J1, J2"
    if not _is_int(v.get("available"), 0) or (old and not _is_int(v.get("onHand"), 0)) \
            or v.get("idempotencyKey") not in g.keys:
        return f"available 0{', onHand 0' if old else ' (no onHand)'} and one of the run's keys"
    if old and g.step != "S5.1":
        return "the old body (available and onHand) is S5.1's only"
    return None


def _rule2_adjust(g: SendGuard, v: Dict[str, Any], resend: bool, doc: Doc) -> Optional[str]:
    """``inventoryAdjustQuantities`` at P — never M — on one of the four items; the run's keys."""
    if set(v) != {"input", "idempotencyKey"} or v.get("idempotencyKey") not in g.keys:
        return "the key must be one of the run's (written to the log before any send)"
    inp = v.get("input")
    if not isinstance(inp, dict) or set(inp) - {"name", "reason", "changes"}:
        return "input is {name, reason, changes}"
    if inp.get("name") != "available" or inp.get("reason") != "correction":
        return "name available, reason correction"
    changes = inp.get("changes")
    if not isinstance(changes, list) or len(changes) != 1:
        return "one change"
    ch = changes[0]
    if not isinstance(ch, dict) or set(ch) != {"inventoryItemId", "locationId", "delta", "changeFromQuantity"}:
        return "a change is {inventoryItemId, locationId, delta, changeFromQuantity}"
    loc = ch.get("locationId")
    if loc is not None and loc == _id(g, "M"):
        return "never at Magazzino: locationId must be P"
    if loc != _id(g, "P"):
        return "locationId must be P"
    if ch.get("inventoryItemId") not in _fixes_items(g):
        return "the item must be one of I1, I2, J1, J2"
    delta, cfq = ch.get("delta"), ch.get("changeFromQuantity")
    if not _is_int(delta) or abs(delta) > 10:
        return "delta must be a small integer"
    if cfq is not None and not _is_int(cfq):
        return "changeFromQuantity must be an integer or null"
    return None


def _rule2_deactivate(g: SendGuard, v: Dict[str, Any], resend: bool, doc: Doc) -> Optional[str]:
    """``inventoryDeactivate`` on a level id the guard saw answered at M on J1 / J2 (S3.3), or at P on
    I1 (S4.3 only). Never an A item's Magazzino level (A stays stocked), never B's Promo level."""
    if list(v) != ["inventoryLevelId"]:
        return "variables are {inventoryLevelId}"
    level, mag, promo = v["inventoryLevelId"], _id(g, "M"), _id(g, "P")
    j_at_m = {x for role in ("J1", "J2") for x in g.level_at.get((_id(g, role) or "", mag or ""), ())}
    i1_at_p = set(g.level_at.get((_id(g, "I1") or "", promo or ""), ()))
    if level in j_at_m and g.step == "S3.3":
        return None
    if level in i1_at_p and g.step == "S4.3":
        return None
    return "only a level read at M on J1 / J2 (S3.3), or at P on I1 (S4.3 only)"


def _no_doc(rule: Callable[[SendGuard, Dict[str, Any], bool], Optional[str]]) -> Rule:
    """A list 1 rule, which does not look at the document."""
    return lambda g, v, resend, doc: rule(g, v, resend)


# -- the two policies -------------------------------------------------------------------------------

_LIST2_ONLY_DOCS = frozenset({"T.job", "T.mediaStatus", "T.activateOld"})
_FIXES_DOCS = frozenset({
    "D1", "D6", "D8", "D9", "D10", "D11", "D12", "D13", "D14", "D18", "D19", "D20",   # list 2 §2: not D2-D4, D15-D17
    "T.productSet", "T.levelNoInactive", "T.variantsBySku", "T.productsByTitle", "T.markerRead", "T.ordersBySku",
    "T.job", "T.mediaStatus", "T.activateOld",
})
assert _FIXES_DOCS <= set(BY_NAME) and _LIST2_ONLY_DOCS <= _FIXES_DOCS

LIST1 = Policy(
    name="f73",
    allow_roles=ALLOW_ROLES,
    docs=frozenset(BY_NAME) - _LIST2_ONLY_DOCS,
    rules={root: _no_doc(rule) for root, rule in _RULES.items()},
    live_statuses=("DRAFT", "ARCHIVED"),
    level_locations=(contract.PROMO,),
    level_label="a non-Promo level",
    zero_at=(),
    learn=False,
    budget=(contract.MAX_RUN_CALLS, contract.MAX_RUN_MUTATIONS, contract.MAX_RUN_POSTS),
)

FIXES = Policy(
    name="fixes",
    allow_roles=FIXES_ALLOW_ROLES,
    docs=_FIXES_DOCS,
    rules={
        "productSet": _rule2_product_set,
        "productDuplicate": _no_doc(_rule_product_duplicate),      # productId A, includeImages true: the same rule
        "inventoryActivate": _rule2_activate,
        "inventoryAdjustQuantities": _rule2_adjust,
        "inventoryDeactivate": _rule2_deactivate,
        "productDelete": _no_doc(_rule_product_delete),            # A or B (run); marker-verified (clean-up)
    },
    live_statuses=("DRAFT",),
    level_locations=(contract.PROMO, contract.MAGAZZINO),
    level_label="a level beyond P and M",
    zero_at=(contract.MAGAZZINO,),
    learn=True,
    budget=(contract.FIXES_MAX_RUN_CALLS, contract.FIXES_MAX_RUN_MUTATIONS, contract.FIXES_MAX_RUN_POSTS),
)
