"""The run (list §5, in the table's order) and the clean-up (list §6).

Every call goes through F7's own op functions and documents where the list names
a D-number, so the bodies posted are the pinned revision's byte for byte; the test-only calls
use :mod:`f73_live.documents`. Every send passes :class:`f73_live.guard.SendGuard`.
Any abort — a guard refusal, an abort condition, an unexpected error, Ctrl-C —
goes to the clean-up, which needs nothing but RUN_ID.
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple

from backend.config import PINNED_API_VERSION, ShopifyConfig
from backend.services import resolvers
from backend.shopify import ops
from backend.shopify.transport import ShopifyTransport, ShopifyTransportError, request_body

from f73_live import contract
from f73_live import documents as docs
from f73_live.guard import LIST1, LIVE_STATUSES, Policy, RunStop, SendGuard
from f73_live.runlog import DEFAULT_ROOT, RunLog, run_dir

P = contract.PROMO
OS = contract.ONLINE_STORE
ADJ, ACT, DEACT = "inventoryAdjustQuantities", "inventoryActivate", "inventoryDeactivate"
C_CONCURRENT = "IDEMPOTENCY_CONCURRENT_REQUEST"
_RUN_ID = re.compile(r"[0-9]{12}\Z")


class Refused(RuntimeError):
    """The command did not start: nothing was sent."""


def repo_root() -> Path:
    return Path(ops.__file__).resolve().parents[2]


def preflight(now_utc: Optional[datetime]) -> None:
    """Before any call: the documents and the transport are the pinned revision's
    bytes (the fix branch, ``contract.CODE_PINS_REV``), the pins agree, and (for a
    run, ``now_utc`` given) the night window is out."""
    root = repo_root()
    for rel, pin in contract.CODE_PINS.items():
        got = hashlib.sha256((root / rel).read_bytes()).hexdigest()
        if got != pin:
            raise Refused(f"{rel} is not {contract.CODE_PINS_REV}'s (sha256 {got[:12]}…, pinned {pin[:12]}…): "
                          "the documents posted would not be the fix branch's")
    if PINNED_API_VERSION != contract.API_VERSION:
        raise Refused(f"backend.config pins {PINNED_API_VERSION}, the list {contract.API_VERSION}")
    if ops.OUTLET_COLLECTION_GID != contract.OUTLET or resolvers.OUTLET_COLLECTION_GID != contract.OUTLET:
        raise Refused("the outlet collection id differs from the list's")
    if now_utc is not None:
        from zoneinfo import ZoneInfo

        rome = now_utc.astimezone(ZoneInfo("Europe/Rome"))
        minute = rome.hour * 60 + rome.minute
        start = contract.NIGHT_START[0] * 60 + contract.NIGHT_START[1] - contract.NIGHT_LEAD_MIN
        if start <= minute < contract.NIGHT_END[0] * 60 + contract.NIGHT_END[1]:
            raise Refused(f"{rome:%H:%M} Europe/Rome: a run started now could reach 02:45-05:30 "
                          f"(list §5 window; refused from {contract.NIGHT_LEAD_MIN} min before)")


def _code_revision() -> str:
    try:
        out = subprocess.run(["git", "-C", str(repo_root()), "rev-parse", "HEAD"], capture_output=True,
                             text=True, timeout=10)
        return out.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _short(value: Any, limit: int = 220) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _why(exc: BaseException) -> str:
    if isinstance(exc, RunStop):
        return f"{type(exc).__name__}: {exc.reason}"
    return f"{type(exc).__name__}: {exc}"


def _answer(result: Any) -> Dict[str, Any]:
    """An inventory send's outcome as a record: the parsed answer or the exception."""
    if isinstance(result, ops.InventoryAnswer):
        return {"ok": result.ok, "codes": list(result.codes),
                "errors": [{k: e.get(k) for k in ("field", "message", "code")} for e in result.errors],
                "changes": list(result.changes), "level": result.level}
    return {"ok": False, "exception": type(result).__name__, "message": str(result)}


def _concurrent(answer: Dict[str, Any]) -> bool:
    """CONCURRENT as a userError code, or as a top-level error the transport refused
    with (its message names the codes, ``transport.py:217-228``)."""
    return C_CONCURRENT in (answer.get("codes") or []) or C_CONCURRENT in (answer.get("message") or "")


def _reordered(body: str) -> str:
    """T3c: the same body, ``changes[0]``'s keys in reverse order."""
    doc = json.loads(body)
    change = doc["variables"]["input"]["changes"][0]
    doc["variables"]["input"]["changes"][0] = dict(reversed(list(change.items())))
    out = request_body(doc["query"], doc["variables"])
    if json.loads(out) != json.loads(body) or out == body:
        raise RuntimeError("T3c: the reordered body is not the same values in another order")
    return out


@dataclass
class StepRecord:
    name: str
    title: str
    verdict: str = "PENDING"
    note: str = ""
    checks: List[Dict[str, Any]] = field(default_factory=list)
    calls: List[int] = field(default_factory=list)


class _Session:
    """What the run and the clean-up share: steps, checks, the residue proof."""

    RESIDUE_PREFIX = "S4"          # list 1's S4.1-S4.4; list 2's residue proof is S8.1-S8.4

    guard: SendGuard
    t: ShopifyTransport
    log: RunLog
    m: contract.Marker

    def __init__(self, *, out: Callable[[str], None], sleep: Callable[[float], None],
                 hooks: Optional[Dict[str, Callable[[Any], None]]]) -> None:
        self.out = out
        self.sleep = sleep
        self.hooks = dict(hooks or {})
        self.steps: List[StepRecord] = []
        self.current: Optional[StepRecord] = None

    @property
    def ids(self) -> Dict[str, str]:
        return self.guard.ids

    @contextmanager
    def step(self, name: str, title: str, roots: Sequence[str] = ()) -> Iterator[StepRecord]:
        rec = StepRecord(name, title)
        self.steps.append(rec)
        self.current = rec
        self.guard.set_step(name, tuple(roots))
        self.log.event("step", step=name, title=title, roots=list(roots))
        first = len(self.guard.calls)
        try:
            hook = self.hooks.get(name)
            if hook is not None:
                hook(self)
            yield rec
        except BaseException as exc:
            rec.verdict = "ABORTED"
            rec.note = _why(exc)
            raise
        else:
            if rec.verdict == "PENDING":
                rec.verdict = "FAIL" if any(not c["ok"] for c in rec.checks) else "PASS"
        finally:
            rec.calls = [c.seq for c in self.guard.calls[first:]]
            self.guard.set_step("-", ())
            self.log.event("step-end", step=name, verdict=rec.verdict, note=rec.note)
            self.out(f"{name:<6} {rec.verdict:<8} {title}")

    def skip(self, why: str) -> None:
        assert self.current is not None
        self.current.verdict = "SKIPPED"
        self.current.note = why

    def check(self, label: str, expected: Any, read: Any, ok: Any) -> bool:
        assert self.current is not None
        rec = {"label": label, "expected": _short(expected), "read": _short(read), "ok": bool(ok)}
        self.current.checks.append(rec)
        self.log.event("check", step=self.current.name, **rec)
        return bool(ok)

    def require(self, label: str, expected: Any, read: Any, ok: Any) -> None:
        """A check whose failure aborts the run (list §5 guard 3, list §3)."""
        if not self.check(label, expected, read, ok):
            self.guard.stop(f"{self.current.name}: {label}: expected {_short(expected, 80)}, read {_short(read, 80)}")

    def residue_proof(self) -> Tuple[bool, Optional[bool]]:
        """S4.1–S4.4 (list §6; S8.1–S8.4 in list 2): ``(no product of this run left, no order)``."""
        sku = self.m.sku
        pre = self.RESIDUE_PREFIX
        with self.step(f"{pre}.1", "D20 sku:<SKU>: 0 edges (polled 5 s, <= 6 tries)"):
            edges: Any = None
            for i in range(contract.SEARCH_TRIES):
                if i:
                    self.sleep(contract.SEARCH_POLL_S)
                try:
                    _, meta = resolvers._resolve_candidates(self.t, sku)
                    edges = meta["server_count"]
                except ShopifyTransportError as exc:
                    edges = f"error: {exc}"
                if edges == 0:
                    break
            products_gone = self.check("edges", 0, edges, edges == 0)
        searches = (
            (f"{pre}.2", "productVariants sku:<SKU>: 0", docs.VARIANTS_BY_SKU, f"sku:{sku}", "productVariants"),
            (f"{pre}.3", "products title:ZZ-F73-LIVETEST*: 0", docs.PRODUCTS_BY_TITLE, contract.TITLE_SEARCH,
             "products"),
            (f"{pre}.4", "orders sku:<SKU>: 0", docs.ORDERS_BY_SKU, f"sku:{sku}", "orders"),
        )
        no_order: Optional[bool] = None
        for name, title, doc, query, root in searches:
            with self.step(name, title):
                try:
                    nodes: Any = (self.t.graphql(doc, {"first": 5, "query": query}).get(root) or {}).get("nodes")
                except ShopifyTransportError as exc:
                    nodes = f"error: {exc}"
                ok = self.check(root, [], nodes, nodes == [])
            if name == f"{pre}.4":
                no_order = ok if isinstance(nodes, list) else None
            else:
                products_gone = products_gone and ok
        return products_gone, no_order

    # -- the summary ------------------------------------------------------------------------------
    def _call_totals(self, calls: Sequence[Any]) -> Dict[str, Any]:
        logical = [c for c in calls if not c.resend]
        requested = actual = 0.0
        floor: Optional[float] = None
        for c in calls:
            cost = c.cost or {}
            requested += float(cost.get("requestedQueryCost") or 0)
            actual += float(cost.get("actualQueryCost") or 0)
            avail = (cost.get("throttleStatus") or {}).get("currentlyAvailable")
            if avail is not None:
                floor = float(avail) if floor is None else min(floor, float(avail))
        return {"calls": len(logical), "mutations": sum(1 for c in logical if c.op == "mutation"),
                "queries": sum(1 for c in logical if c.op == "query"), "posts": len(calls),
                "resends": len(calls) - len(logical), "cost_requested": requested, "cost_actual": actual,
                "throttle_available_min": floor}

    def _steps_md(self, by_seq: Dict[int, Any]) -> List[str]:
        lines = ["| Step | Verdict | Expected → read | Answers |", "|---|---|---|---|"]
        for rec in self.steps:
            checks = "<br>".join(
                f"{'✓' if c['ok'] else '✗'} {c['label']}: {c['expected']} → {c['read']}" for c in rec.checks)
            if rec.note:
                checks = (checks + "<br>" if checks else "") + f"note: {rec.note}"
            files = "<br>".join(by_seq[s].ans_file or f"{by_seq[s].req_file} (no answer)" for s in rec.calls
                                if s in by_seq)
            cell = lambda s: s.replace("|", "\\|").replace("\n", " ")  # noqa: E731
            lines.append(f"| {rec.name} {cell(rec.title)} | {rec.verdict} | {cell(checks)} | {files} |")
        return lines


class Run(_Session):
    """``python -m f73_live run --list f73``: list §5's table, in order; on any abort, §6.

    The attributes below are the plan: :class:`f73_live.check_fixes.FixesRun` (list 2) overrides
    them and :meth:`_steps`, and nothing else of the machinery (log, guard, transport, clean-up)."""

    LIST = "f73"
    KEY_NAMES: Sequence[str] = contract.KEY_NAMES
    POLICY: Policy = LIST1
    CONTRACT = "docs/f7.3-live-tests.md @18411fd (sha256 0de41932…)"

    def __init__(self, *, token: str, log_root: Path = DEFAULT_ROOT,
                 transport_factory: Callable[[ShopifyConfig], ShopifyTransport] = ShopifyTransport,
                 clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep,
                 now_utc: Optional[Callable[[], datetime]] = None,
                 new_key: Optional[Callable[[str], str]] = None,
                 hooks: Optional[Dict[str, Callable[[Any], None]]] = None,
                 out: Callable[[str], None] = print) -> None:
        super().__init__(out=out, sleep=sleep, hooks=hooks)
        self._token = token
        self.log_root = Path(log_root)
        self.factory = transport_factory
        self.clock = clock
        self.now_utc = now_utc or (lambda: datetime.now(timezone.utc))
        self.new_key = new_key or (lambda name: str(uuid.uuid4()))
        self.verdict = "NOT STARTED"
        self.residue_empty: Optional[bool] = None
        self.no_order: Optional[bool] = None
        self.cleanup: Optional["Cleanup"] = None
        self.t5_ok = False
        self.t5_after: Dict[str, Any] = {}
        self.body_k1 = ""
        self.gone: Dict[str, bool] = {}

    def _config(self) -> ShopifyConfig:
        return ShopifyConfig(store=contract.STORE, token=self._token, api_version=contract.API_VERSION,
                             promo_location_id=P)

    def _transport(self) -> ShopifyTransport:
        return self.guard.wrap(self.factory(self._config()))

    def execute(self) -> int:
        now = self.now_utc()
        preflight(now)
        self.run_id = now.astimezone(timezone.utc).strftime("%Y%m%d%H%M")
        self.m = contract.Marker(self.run_id)
        if run_dir(self.log_root, self.run_id).exists():
            raise Refused(f"RUN_ID {self.run_id} has a log already: wait for the next minute")
        self.keys = {name: self.new_key(name) for name in self.KEY_NAMES}
        if len(set(self.keys.values())) != len(self.keys):
            raise Refused("two idempotency keys are equal")
        self.log = RunLog(self.log_root, self.run_id, fresh=True)
        self.log.write_json("header.json", {
            "run_id": self.run_id, "started_utc": now.isoformat(), "store": contract.STORE,
            "api_version": contract.API_VERSION, "promo": P,
            **({"online_store": OS} if "OS" in self.POLICY.allow_roles else {}),
            "marker": {"title": self.m.title, "dup_title": self.m.dup_title, "sku": self.m.sku,
                       "handle": self.m.handle, "vendor": self.m.vendor, "product_type": self.m.product_type},
            "keys": self.keys, "code": _code_revision(), "code_pins": contract.CODE_PINS,
            "contract": self.CONTRACT, "list": self.LIST, **self._header_extra(),
        })
        self.guard = SendGuard(self.m, self.log, clock=self.clock, policy=self.POLICY)
        self.guard.keys = set(self.keys.values())
        self.out(f"RUN_ID {self.run_id} — log {self.log.dir}")
        try:
            self.t = self._transport()
            self._steps()
            products_gone, self.no_order = self.residue_proof()
            self.residue_empty = products_gone and self.gone == {"A": True, "B": True}
            self.verdict = "COMPLETED"
        except BaseException as exc:  # a refusal, an abort, an error, Ctrl-C: all go to the clean-up
            where = self.current.name if self.current else "-"
            self.verdict = f"ABORTED at {where}: {_why(exc)}"
            self.guard.abort(self.verdict)
            self.log.event("run-stop", verdict=self.verdict)
        residue = self.residue_empty is True
        if self.verdict != "COMPLETED" or not residue:
            self.cleanup = Cleanup(guard=self.guard, transport=getattr(self, "t", None), log_root=self.log_root,
                                   marker=self.m, sleep=self.sleep, out=self.out, hooks=self.hooks,
                                   known=[self.ids[r] for r in ("A", "B") if r in self.ids],
                                   factory=lambda: self.factory(self._config()),
                                   residue_prefix=self.RESIDUE_PREFIX)
            result = self.cleanup.execute()
            residue = result["residue_empty"]
            self.no_order = result.get("no_order", self.no_order)
        self.guard.close()
        self._write_summary(residue)
        self.out(f"verdict: {self.verdict}; residue {'EMPTY' if residue else 'NOT PROVEN'} — "
                 f"summary {self.log.dir / 'summary.md'}")
        if not residue:
            self.out(f"re-run: python -m f73_live cleanup --run-id {self.run_id} --live --token-file <path>")
        if self.verdict == "COMPLETED" and residue:
            return 0
        return 2 if residue else 3

    def _header_extra(self) -> Dict[str, Any]:
        """What a plan adds to header.json (list 1: nothing)."""
        return {}

    def _steps(self) -> None:
        """The plan's steps, in order (list 1: list §5's table)."""
        self._s0()
        self._s1()
        self._s2()
        self._s3()

    # -- S0 -------------------------------------------------------------------------------------------
    def _s0(self) -> None:
        with self.step("S0.1", "D8 locations: 'Promo' = P, active"):
            promo = [n for n in ops.get_locations(self.t) if n.get("name") == contract.PROMO_NAME]
            self.require("locations named Promo", 1, len(promo), len(promo) == 1)
            self.require("its id", P, promo[0].get("id"), promo[0].get("id") == P)
            self.require("isActive", True, promo[0].get("isActive"), promo[0].get("isActive") is True)
            self.guard.bind("P", P)
        with self.step("S0.2", "D15 publications: 'Online Store' = OS (name still served)"):
            try:
                os_id = ops.get_online_store_publication_id(self.t)
            except RuntimeError as exc:
                os_id = f"not found: {exc}"
            self.require("Online Store's id", OS, os_id, os_id == OS)
            self.guard.bind("OS", OS)
        with self.step("S0.3", "D20 sku:<SKU>: 0 edges"):
            _, meta = resolvers._resolve_candidates(self.t, self.m.sku)
            self.require("edges", 0, meta["server_count"], meta["server_count"] == 0)
        with self.step("S0.4", "D18 outlet: non-null, no member carries the marker"):
            members = ops.enumerate_outlet_products(self.t)
            marked = [x.get("id") for x in members if "ZZ-F73" in (x.get("title") or "")]
            self.check("members", "at least one", len(members), len(members) > 0)
            self.require("members carrying the marker", [], marked, not marked)
        with self.step("S0.5", "D19 on the first ACTIVE outlet member (read-only): the outlet listed, smart"):
            first = next((x for x in members if x.get("status") == "ACTIVE"), None)
            if first is None:
                self.check("an ACTIVE member", "present", "none", False)
            else:
                core = ops.get_product_core(self.t, first["id"])
                outlet = [c for c in core["collections"] if c["id"] == contract.OUTLET]
                self.check(f"outlet listed on {first['id']}", True, bool(outlet), bool(outlet))
                smart = outlet[0]["smart"] if outlet else None
                self.check("smart (ops.py:990-999 on live sources)", True, smart, smart is True)
        with self.step("S0.6", "run log: RUN_ID, marker, K1…K9 on disk before any write"):
            header = json.loads((self.log.dir / "header.json").read_text(encoding="utf-8"))
            ok = (header.get("run_id") == self.run_id and header.get("keys") == self.keys
                  and (header.get("marker") or {}).get("sku") == self.m.sku)
            self.require("header.json", "RUN_ID, marker, keys", "present" if ok else header, ok)
            writes = [c.seq for c in self.guard.calls if c.op == "mutation"]
            self.require("writes before it", [], writes, not writes)

    # -- S1 -------------------------------------------------------------------------------------------
    def _s1(self) -> None:
        with self.step("S1.1", "test-only productSet: A, DRAFT, Promo only", roots=("productSet",)):
            self._create_a(contract.product_set_input(self.m, P))
        with self.step("S1.2", "D13 A: 2 variants, SKU, DENY, tracked, levels exactly [P] active at 0"):
            self._expect_inventory(ops.read_variant_inventory(self.t, self.ids["A"]), ("A1", "A2"), ("I1", "I2"),
                                   ("L1", "L2"))
        with self.step("S1.3", "D19 A: DRAFT, collections []"):
            self._expect_core(ops.get_product_core(self.t, self.ids["A"]), "DRAFT")
        with self.step("S1.4", "test-only publication read on A: not on OS, 0 publications"):
            pub = self._publication("A")
            self.check("publishedOnPublication(OS)", False, pub.get("publishedOnPublication"),
                       pub.get("publishedOnPublication") is False)
            count = (pub.get("resourcePublicationsCount") or {}).get("count")
            self.check("resourcePublicationsCount", 0, count, count == 0)
        with self.step("S1.5", "D2 A: price 30.00, no compare-at, options"):
            for v in ops.get_product_variants(self.t, self.ids["A"]):
                title = v.get("title")
                self.check(f"{title} price", "30.00", v.get("price"), v.get("price") == "30.00")
                self.check(f"{title} compareAtPrice", None, v.get("compareAtPrice"), v.get("compareAtPrice") is None)
                want = [{"name": "Taglia", "value": title}]
                self.check(f"{title} options", want, v.get("selectedOptions"), v.get("selectedOptions") == want)
        with self.step("S1.6", "D4 A: metafields recorded"):
            metafields = ops.get_product_metafields(self.t, self.ids["A"])
            self.check("metafields", "recorded", metafields, True)
        with self.step("S1.7", "D6 A: media []"):
            media = ops.get_product_media(self.t, self.ids["A"])
            self.check("media", [], media, media == [])

    def _create_a(self, inp: Dict[str, Any]) -> None:
        """S1.1's send and checks, for both plans: ``A`` created with the marker, DRAFT, two
        variants, its ids bound at once."""
        data = self.t.graphql(docs.PRODUCT_SET, {"input": inp})
        payload = data.get("productSet") or {}
        product = payload.get("product") or {}
        if product.get("id"):
            self.guard.bind("A", product["id"])  # on the log at once
        self.require("userErrors", [], payload.get("userErrors"), not payload.get("userErrors"))
        self.require("product", "created", product.get("id"), bool(product.get("id")))
        self.require("status", "DRAFT", product.get("status"), product.get("status") == "DRAFT")
        nodes = (product.get("variants") or {}).get("nodes") or []
        by = {n.get("title"): n for n in nodes}
        self.require("variants", ["F73-1", "F73-2"], sorted(str(k) for k in by),
                     len(nodes) == 2 and set(by) == {"F73-1", "F73-2"})
        for size, v_role, i_role in (("F73-1", "A1", "I1"), ("F73-2", "A2", "I2")):
            n = by[size]
            item = n.get("inventoryItem") or {}
            self.guard.bind(v_role, n.get("id"))
            self.guard.bind(i_role, item.get("id"))
            self.require(f"{size} sku (the marker)", self.m.sku, n.get("sku"), n.get("sku") == self.m.sku)
            self.check(f"{size} tracked", True, item.get("tracked"), item.get("tracked") is True)
        # The marker is required: S2.13 / S3.14 delete A and B on it, as the clean-up does.
        for key, want in (("title", self.m.title), ("vendor", self.m.vendor),
                          ("productType", self.m.product_type)):
            self.require(f"{key} (the marker)", want, product.get(key), product.get(key) == want)
        self.check("handle", self.m.handle, product.get("handle"), product.get("handle") == self.m.handle)

    # -- S2 -------------------------------------------------------------------------------------------
    def _s2(self) -> None:
        with self.step("S2.1", "D1 A → B: DRAFT duplicate", roots=("productDuplicate",)):
            # The fix branch's D1 returns a `Duplicated` (gid + the image job), not the bare gid.
            self.guard.bind("B", ops.product_duplicate(self.t, self.ids["A"], self.m.dup_title).product_gid)
            new = ((((self.guard.last_json() or {}).get("data") or {}).get("productDuplicate") or {})
                   .get("newProduct") or {})
            self.require("status", "DRAFT", new.get("status"), new.get("status") == "DRAFT")
            self.require("title (the marker)", self.m.dup_title, new.get("title"), new.get("title") == self.m.dup_title)
        with self.step("S2.2", "D13 B: levels [P] at 0"):
            inv_b = ops.read_variant_inventory(self.t, self.ids["B"])
            self._expect_inventory(inv_b, ("B1", "B2"), ("J1", "J2"), None)
        with self.step("S2.3", "D19 B: DRAFT, collections []"):
            self._expect_core(ops.get_product_core(self.t, self.ids["B"]), "DRAFT")
        with self.step("S2.4", "D3 B: deny_tracked_inputs, price 30.00, compare-at 1.00",
                       roots=("productVariantsBulkUpdate",)):
            res = ops.product_variants_bulk_update(self.t, self.ids["B"],
                                                   ops.deny_tracked_inputs(inv_b, price="30.00", compareAtPrice="1.00"))
            echoed = ((res or {}).get("product") or {}).get("id")
            self.check("the answer's product", self.ids["B"], echoed, echoed == self.ids["B"])
        with self.step("S2.5", "D2, D13 B: 30.00 / 1.00 on both; DENY, tracked"):
            variants_b = ops.get_product_variants(self.t, self.ids["B"])
            for v in variants_b:
                prices = (v.get("price"), v.get("compareAtPrice"))
                self.check(f"{v.get('title')} price / compare-at", ("30.00", "1.00"), prices, prices == ("30.00", "1.00"))
            self._expect_inventory(ops.read_variant_inventory(self.t, self.ids["B"]), ("B1", "B2"), ("J1", "J2"),
                                   None)
        with self.step("S2.6", "D3 B, the pricing shape {id, price, compareAtPrice: null}",
                       roots=("productVariantsBulkUpdate",)):
            res = ops.product_variants_bulk_update(self.t, self.ids["B"], [
                {"id": v["id"], "price": "30.00", "compareAtPrice": None} for v in variants_b])
            echoed = ((res or {}).get("product") or {}).get("id")
            self.check("the answer's product", self.ids["B"], echoed, echoed == self.ids["B"])
        with self.step("S2.7", "D2 B: compare-at null"):
            for v in ops.get_product_variants(self.t, self.ids["B"]):
                prices = (v.get("price"), v.get("compareAtPrice"))
                self.check(f"{v.get('title')} price / compare-at", ("30.00", None), prices, prices == ("30.00", None))
        for name, status in (("S2.8", "ARCHIVED"), ("S2.9", "DRAFT")):
            with self.step(name, f"D17 B {status}; D19: the status read back", roots=("productUpdate",)):
                payload = ops.product_update_status(self.t, self.ids["B"], status)
                echoed = (payload.get("product") or {}).get("status")
                self.check("productUpdate's status", status, echoed, echoed == status)
                self._expect_core(ops.get_product_core(self.t, self.ids["B"]), status)
        with self.step("S2.10", "D16 B → [OS]; S1.4's read on B: published, DRAFT", roots=("publishablePublish",)):
            ops.product_publish(self.t, self.ids["B"], OS)
            pub = self._publication("B")
            self.check("status", "DRAFT", pub.get("status"), pub.get("status") == "DRAFT")
            self.check("publishedOnPublication(OS)", True, pub.get("publishedOnPublication"),
                       pub.get("publishedOnPublication") is True)
        with self.step("S2.11", "test-only publishableUnpublish B from OS; S1.4's read: not published",
                       roots=("publishableUnpublish",)):
            data = self.t.graphql(docs.UNPUBLISH, {"id": self.ids["B"], "input": [{"publicationId": OS}]})
            errors = (data.get("publishableUnpublish") or {}).get("userErrors") or []
            self.check("userErrors", [], errors, not errors)
            pub = self._publication("B")
            self.check("publishedOnPublication(OS)", False, pub.get("publishedOnPublication"),
                       pub.get("publishedOnPublication") is False)
        with self.step("S2.12", "D20 sku:<SKU>: A and B, inCollection false (polled 5 s, <= 6 tries)"):
            want = {self.ids["A"], self.ids["B"]}
            got: Dict[str, Dict[str, Any]] = {}
            tries = 0
            for tries in range(1, contract.SEARCH_TRIES + 1):
                if tries > 1:
                    self.sleep(contract.SEARCH_POLL_S)
                cands, _ = resolvers._resolve_candidates(self.t, self.m.sku)
                got = {c["product_gid"]: c for c in cands}
                if want <= set(got):
                    break
            self.check("A and B in the search", sorted(want), sorted(got), want <= set(got))
            self.check("tries", f"<= {contract.SEARCH_TRIES}", tries, True)
            for role in ("A", "B"):
                c = got.get(self.ids[role])
                if c is not None:
                    self.require(f"{role} inCollection", False, c["is_outlet_member"], c["is_outlet_member"] is False)
            others = sorted(set(got) - want)
            self.check("other products with the marker SKU", [], others, not others)
        with self.step("R6", "D19 B right before S2.13: collections [] (brief, addition 4)"):
            self._expect_core(ops.get_product_core(self.t, self.ids["B"]), "DRAFT")
        with self.step("S2.13", "D14 B", roots=("productDelete",)):
            deleted = ops.product_delete(self.t, self.ids["B"])
            self.check("deletedProductId", self.ids["B"], deleted, deleted == self.ids["B"])
        with self.step("S2.14", "D19 B, D13 B, D12 J1: null each"):
            self.gone["B"] = self._expect_gone("B", "J1")

    # -- S3 -------------------------------------------------------------------------------------------
    def _s3(self) -> None:
        i1, i2, keys = self.ids["I1"], self.ids["I2"], self.keys
        with self.step("S3.1", "T3a: D9 +1, changeFromQuantity 0, K1 → available 1", roots=(ADJ,)):
            before = self._level("I1")
            self.check("before", {"active": True, "available": 0}, before,
                       before["active"] is True and before["available"] == 0)
            self.body_k1 = ops.adjust_request(i1, P, 1, 0, keys["K1"])
            ans = self._send(self.body_k1)
            after = self._level("I1")
            self.check("answer", "ok", ans, ans["ok"])
            self.check("available", 1, after["available"], after["available"] == 1)
        with self.step("S3.2", "T3b: K1's body again, byte for byte → applied once", roots=(ADJ,)):
            ans = self._send(self.body_k1)
            after = self._level("I1")
            self.check("answer (recorded: the cached result or an error)", "recorded", ans, True)
            self.check("available", 1, after["available"], after["available"] == 1)
        with self.step("S3.3", "T3c: K1, same values, changes[0]'s keys reordered", roots=(ADJ,)):
            ans = self._send(_reordered(self.body_k1))
            after = self._level("I1")
            self.check("answer (recorded: MISMATCH or the cached result)", "recorded", ans, True)
            self.check("available", 1, after["available"], after["available"] == 1)
        with self.step("S3.4", "T3d: K2 +1 twice at once from two HTTP sessions behind one barrier", roots=(ADJ,)):
            second = self._transport()  # the second HTTP session — the same guard
            observed = None
            for attempt, key_name in enumerate(("K2", "K2.2", "K2.3"), 1):
                live = self._cfq(self._level("I1", via=second))  # also opens the second session's connection
                body = ops.adjust_request(i1, P, 1, live, keys[key_name])
                pair = self._pair((body, body), (self.t, second))
                mid = self._level("I1")["available"]
                self.check(f"attempt {attempt} ({key_name}): the pair's answers",
                           "one ok + one CONCURRENT, or ok + the cached result", pair, True)
                self.check(f"attempt {attempt}: applied once", live + 1, mid, mid == live + 1)
                if any(_concurrent(a) for a in pair):
                    observed = attempt
                    self.sleep(contract.CONCURRENT_RESEND_S)
                    again = self._send(body)
                    after = self._level("I1")["available"]
                    self.check(f"attempt {attempt}: re-send after 2 s", "the cached result", again, again["ok"])
                    self.check(f"attempt {attempt}: still once", live + 1, after, after == live + 1)
                    break
            self.current.note = (f"CONCURRENT observed at attempt {observed}" if observed
                                 else "CONCURRENT not observed in 3 attempts")
        with self.step("S3.5", "T3e: K3 +1, changeFromQuantity live + 5 → STALE; re-sent byte for byte",
                       roots=(ADJ,)):
            live = self._cfq(self._level("I1"))
            body = ops.adjust_request(i1, P, 1, live + 5, keys["K3"])
            first, again = self._send(body), self._send(body)
            after = self._level("I1")["available"]
            self.check("answer", "CHANGE_FROM_QUANTITY_STALE", first,
                       "CHANGE_FROM_QUANTITY_STALE" in (first.get("codes") or []))
            self.check("re-send", "IDEMPOTENCY_PREVIOUS_ATTEMPT_FAILED", again,
                       "IDEMPOTENCY_PREVIOUS_ATTEMPT_FAILED" in (again.get("codes") or []))
            self.check("available unchanged", live, after, after == live)
        with self.step("S3.6", "T4: D10 on I1, active and holding N >= 2 (available 0, onHand 0, K4)",
                       roots=(ACT,)):
            before = self._level("I1")
            n = before["available"]
            self.check("before", "active, N >= 2", before, before["active"] is True and (n or 0) >= 2)
            ans = self._send(ops.activate_request(i1, P, keys["K4"]))
            after = self._level("I1")
            self.check("answer (recorded: a no-op, an absolute set, or an error)", "recorded", ans, True)
            self.check("available", f"{n} kept or 0", after["available"], after["available"] in (n, 0))
            self.current.note = ("N kept" if after["available"] == n else "set to 0" if after["available"] == 0
                                 else "neither")
        with self.step("S3.7", "D12; D9 −available, changeFromQuantity live, K5: I1 at 0", roots=(ADJ,)):
            self._to_zero("I1", keys["K5"])
        with self.step("S3.8", "D12; D9 +1 on I2 (K6); D12; T5 = D11 on I2's Promo level; D12",
                       roots=(ADJ, DEACT)):
            before = self._level("I2")
            self.check("before", "active, the level L2", before,
                       before["active"] is True and before["id"] == self.ids.get("L2"))
            live = self._cfq(before)
            ans = self._send(ops.adjust_request(i2, P, 1, live, keys["K6"]))
            mid = self._level("I2")
            self.check("+1", live + 1, mid["available"], ans["ok"] and mid["available"] == live + 1)
            t5 = self._send(ops.deactivate_request(self.ids["L2"]))
            after = self._level("I2")
            self.t5_after = after
            self.t5_ok = bool(t5["ok"]) and after["present"] and after["active"] is False
            self.check("T5 answer (recorded: ok or a refusal)", "recorded", t5, True)
            self.check("T5: the item's only active level deactivated", True, self.t5_ok, self.t5_ok)
            self.current.note = (f"after T5: isActive {after['active']}, available {after['available']}, "
                                 f"on_hand {after['on_hand']} (F4: kept or cleared)")
        skip = None if self.t5_ok else "T5 refused: T1, T2 not constructible Promo-only (list §5)"
        with self.step("S3.9", "T2: D13 A with includeInactive; the control read without it"):
            if skip:
                self.skip(skip)
            else:
                inv = ops.read_variant_inventory(self.t, self.ids["A"])
                v2 = next((v for v in inv if v.get("inventoryItemId") == i2), {})
                lvl = next((x for x in v2.get("levels") or [] if x.get("location_id") == P), None)
                self.check("D13: I2's Promo level", f"isActive false, available {self.t5_after['available']}", lvl,
                           lvl is not None and lvl.get("is_active") is False
                           and lvl.get("available") == self.t5_after["available"])
                ctl = self.t.graphql(docs.LEVEL_WITHOUT_INACTIVE, {"id": i2, "loc": P}).get("inventoryItem") or {}
                self.check("control (@fdfaf2f, no includeInactive)", {"inventoryLevel": None}, ctl,
                           "inventoryLevel" in ctl and ctl["inventoryLevel"] is None)
        with self.step("S3.10", "T1: D9 +1 on I2's inactive Promo level (K7); D12", roots=(ADJ,)):
            if skip:
                self.skip(skip)
            else:
                live = self._cfq(self.t5_after)
                ans = self._send(ops.adjust_request(i2, P, 1, live, keys["K7"]))
                after = self._level("I2")
                self.check("answer", "accepted (no ITEM_NOT_STOCKED_AT_LOCATION)", ans, ans["ok"])
                self.check("available", live + 1, after["available"], after["available"] == live + 1)
                self.current.note = f"isActive after T1: {after['active']}"
        with self.step("S3.11", "D10 on I2's inactive level holding units (K8); D12", roots=(ACT,)):
            if skip:
                self.skip(skip)
            else:
                ans = self._send(ops.activate_request(i2, P, keys["K8"]))
                after = self._level("I2")
                self.check("answer (recorded)", "recorded", ans, True)
                self.check("isActive", True, after["active"], after["active"] is True)
                self.current.note = (f"after the activation: available {after['available']}, on_hand "
                                     f"{after['on_hand']} (E15: units dropped or kept)")
        with self.step("S3.12", "D12; D9 to 0 if any unit (K9): I2 at 0", roots=(ADJ,)):
            self._to_zero("I2", keys["K9"])
        with self.step("S3.13", "D19 A: collections []"):
            self._expect_core(ops.get_product_core(self.t, self.ids["A"]), "DRAFT")
        with self.step("S3.14", "D14 A", roots=("productDelete",)):
            deleted = ops.product_delete(self.t, self.ids["A"])
            self.check("deletedProductId", self.ids["A"], deleted, deleted == self.ids["A"])
        with self.step("S3.15", "D19 A, D13 A, D12 I1: null each"):
            self.gone["A"] = self._expect_gone("A", "I1")
        with self.step("S3.16", "T6: K1's stored body re-sent after A's deletion", roots=(ADJ,)):
            ans = self._send(self.body_k1)
            self.check("answer", "the cached result or INVALID_INVENTORY_ITEM", ans,
                       ans["ok"] or "INVALID_INVENTORY_ITEM" in (ans.get("codes") or []))

    # -- helpers --------------------------------------------------------------------------------------
    def _publication(self, role: str) -> Dict[str, Any]:
        data = self.t.graphql(docs.PUBLICATION_READ, {"id": self.ids[role], "publicationId": OS})
        pub = data.get("product") or {}
        self.require("status", "DRAFT or ARCHIVED", pub.get("status"), pub.get("status") in LIVE_STATUSES)
        return pub

    def _expect_core(self, core: Dict[str, Any], status: str) -> None:
        allowed = self.guard.policy.live_statuses
        self.require("status", " or ".join(allowed), core.get("status"), core.get("status") in allowed)
        self.check("status", status, core.get("status"), core.get("status") == status)
        cols = [f"{c.get('id')} ({c.get('handle')})" for c in core.get("collections") or []]
        self.require("collections", [], cols, not cols)

    def _expect_inventory(self, inv: List[Dict[str, Any]], v_roles: Tuple[str, str], i_roles: Tuple[str, str],
                          l_roles: Optional[Tuple[str, str]]) -> None:
        by = {v.get("title"): v for v in inv}
        self.require("variants", ["F73-1", "F73-2"], sorted(str(k) for k in by),
                     len(inv) == 2 and set(by) == {"F73-1", "F73-2"})
        for k, size in enumerate(("F73-1", "F73-2")):
            v = by[size]
            for role, gid in ((v_roles[k], v.get("id")), (i_roles[k], v.get("inventoryItemId"))):
                if role in self.ids:
                    self.require(f"{size} {role}", self.ids[role], gid, gid == self.ids[role])
                else:
                    self.guard.bind(role, gid)
            self.require(f"{size} sku (the marker)", self.m.sku, v.get("sku"), v.get("sku") == self.m.sku)
            self.check(f"{size} inventoryPolicy", "DENY", v.get("inventoryPolicy"), v.get("inventoryPolicy") == "DENY")
            self.check(f"{size} tracked", True, v.get("tracked"), v.get("tracked") is True)
            levels = v.get("levels") or []
            others = [x.get("location_id") for x in levels if x.get("location_id") != P]
            self.require(f"{size} non-Promo levels", [], others, not others)  # list §5 guard 3: A and B
            # Exactly [P]: an abort for A (list §3 "else abort"), whose levels the run
            # writes; for B a check — B's items are never written, an absent level is a finding.
            exact = len(levels) == 1 and not v.get("levels_truncated")
            (self.require if l_roles is not None else self.check)(
                f"{size} levels", "exactly [P]", [x.get("location_id") for x in levels], exact)
            if not exact:
                continue
            lvl = levels[0]
            self.check(f"{size} Promo level", {"active": True, "available": 0, "on_hand": 0},
                       {"active": lvl.get("is_active"), "available": lvl.get("available"), "on_hand": lvl.get("on_hand")},
                       lvl.get("is_active") is True and lvl.get("available") == 0 and lvl.get("on_hand") == 0)
            if l_roles is not None:
                self.guard.bind(l_roles[k], lvl.get("level_id"))

    def _expect_gone(self, product_role: str, item_role: str) -> bool:
        gone = True
        for label, read in (("D19", ops.get_product_core), ("D13", ops.read_variant_inventory)):
            try:
                read(self.t, self.ids[product_role])
                gone = self.check(f"{label} {product_role}", "null (ProductNotFound)", "found", False) and gone
            except ops.ProductNotFound:
                self.check(f"{label} {product_role}", "null (ProductNotFound)", "null", True)
        level = ops.read_level(self.t, self.ids[item_role], P)
        return self.check(f"D12 {item_role}", "item_found false", level, level["item_found"] is False) and gone

    def _level(self, item_role: str, via: Optional[ShopifyTransport] = None,
               loc: Optional[str] = None) -> Dict[str, Any]:
        read = ops.read_level(via or self.t, self.ids[item_role], loc or P)
        lvl = read["level"] or {}
        return {"found": read["item_found"], "present": read["level"] is not None, "id": lvl.get("id"),
                "active": lvl.get("is_active"), "available": lvl.get("available"),
                "committed": lvl.get("committed"), "on_hand": lvl.get("on_hand")}

    @staticmethod
    def _cfq(level: Dict[str, Any]) -> int:
        """``changeFromQuantity`` as F7 computes it from rule 8's read (``ledger.py:345``)."""
        return int(level.get("available") or 0)

    def _send(self, body: str) -> Dict[str, Any]:
        try:
            return _answer(ops.send_inventory(self.t, body))
        except ShopifyTransportError as exc:
            return _answer(exc)

    def _pair(self, bodies: Tuple[str, str], transports: Tuple[ShopifyTransport, ShopifyTransport]) -> List[Dict[str, Any]]:
        """T3d: one body per session (the same one, list §2); the guard's barrier
        releases both POSTs together, after both were approved — or neither."""
        results: List[Any] = [None, None]

        def work(i: int, transport: ShopifyTransport) -> None:
            try:
                results[i] = ops.send_inventory(transport, bodies[i])
            except BaseException as exc:  # handed to the main thread below
                results[i] = exc

        self.guard.arm_barrier(len(transports))
        threads = [threading.Thread(target=work, args=(i, tr), daemon=True) for i, tr in enumerate(transports)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=120)
        if any(th.is_alive() for th in threads):
            self.guard.stop("T3d: a request of the pair did not return within 120 s")
        for r in results:
            if isinstance(r, BaseException) and not isinstance(r, Exception):
                raise r
        return [_answer(r) for r in results]

    def _to_zero(self, item_role: str, key: str) -> None:
        live = self._level(item_role)["available"]
        if live:
            ans = self._send(ops.adjust_request(self.ids[item_role], P, -live, live, key))
            after = self._level(item_role)["available"]
            self.check("answer", "ok", ans, ans["ok"])
            self.check("available", 0, after, after == 0)
        else:
            self.check("available (no write)", 0, live, live == 0)

    # -- the summary ----------------------------------------------------------------------------------
    def _write_summary(self, residue: bool) -> None:
        run_calls = [c for c in self.guard.calls if c.mode == "run"]
        by_seq = {c.seq: c for c in self.guard.calls}
        totals = self._call_totals(run_calls)
        t_steps = {"S3.1": "T3a", "S3.2": "T3b", "S3.3": "T3c", "S3.4": "T3d", "S3.5": "T3e", "S3.6": "T4",
                   "S3.8": "T5", "S3.9": "T2", "S3.10": "T1", "S3.16": "T6"}
        t_files = {t: [by_seq[s].ans_file for s in rec.calls if s in by_seq and by_seq[s].ans_file]
                   for rec in self.steps for name, t in t_steps.items() if rec.name == name}
        s4 = {rec.name: rec.checks for rec in self.steps if rec.name.startswith("S4.")}
        summary = {
            "run_id": self.run_id, "verdict": self.verdict, "residue_empty": residue, "no_order": self.no_order,
            "steps": [{"name": r.name, "title": r.title, "verdict": r.verdict, "note": r.note, "checks": r.checks,
                       "answers": [by_seq[s].ans_file for s in r.calls if s in by_seq]} for r in self.steps],
            "t_tests": t_files, "totals_run": totals,
            "totals_cleanup": self._call_totals([c for c in self.guard.calls if c.mode == "cleanup"]),
            "s4": s4, "ids": dict(self.ids), "refusals": self.guard.refusals, "findings": self.guard.findings,
            "cleanup": self.cleanup.result if self.cleanup else None,
        }
        self.log.write_json("summary.json", summary)
        counts = {v: sum(1 for r in self.steps if r.verdict == v) for v in ("PASS", "FAIL", "SKIPPED", "ABORTED")}
        md = [f"# F7.3 live run {self.run_id} — summary", "",
              f"- Verdict: **{self.verdict}**",
              f"- Residue (S4.1–S4.3): **{'EMPTY' if residue else 'NOT PROVEN — run cleanup --run-id'}**; "
              f"orders (S4.4): {self.no_order}",
              f"- Steps: {counts}",
              f"- Run calls: {totals['calls']} (mutations {totals['mutations']}, queries {totals['queries']}); "
              f"POSTs {totals['posts']} (transport re-sends {totals['resends']}); cost requested "
              f"{totals['cost_requested']:.0f}, actual {totals['cost_actual']:.0f}; throttle floor "
              f"{totals['throttle_available_min']}",
              f"- Ids: {json.dumps(dict(self.ids))}", "", "## Steps", ""]
        md += self._steps_md(by_seq)
        md += ["", "## T-tests — raw answers", ""]
        md += [f"- {t}: {', '.join(files) or '—'}" for t, files in t_files.items()]
        md += ["", "## S4 reads", ""]
        md += [f"- {name}: " + "; ".join(f"{c['label']} {c['read']} ({'ok' if c['ok'] else 'NOT empty'})"
                                         for c in checks) for name, checks in s4.items()]
        md += ["", "## Guard", ""]
        md += [f"- refusal at {r['step']} ({r['doc']}): {r['reason']}" for r in self.guard.refusals] or ["- no refusal"]
        md += [f"- finding (clean-up): {f}" for f in self.guard.findings]
        if self.cleanup:
            res = self.cleanup.result
            md += ["", "## Clean-up", "",
                   f"- candidates {res['candidates']}; deleted {res['deleted']}; absent {res['absent']}; "
                   f"reported {res['reported']}; errors {res['errors']}; residue {res['residue_empty']}",
                   f"- its summary: {res.get('summary')}"]
        self.log.write_text("summary.md", "\n".join(md) + "\n")


class Cleanup(_Session):
    """list §6: candidates from the run log and two searches, each read and deleted
    only if it carries this RUN_ID's marker; then S4. Needs nothing but RUN_ID."""

    def __init__(self, *, guard: SendGuard, transport: Optional[ShopifyTransport], log_root: Path,
                 marker: contract.Marker, sleep: Callable[[float], None], out: Callable[[str], None],
                 known: Sequence[str] = (), hooks: Optional[Dict[str, Callable[[Any], None]]] = None,
                 factory: Optional[Callable[[], ShopifyTransport]] = None, residue_prefix: str = "S4") -> None:
        super().__init__(out=out, sleep=sleep, hooks=hooks)
        self.RESIDUE_PREFIX = residue_prefix
        self.guard = guard
        self.m = marker
        self.log = RunLog(log_root, marker.run_id, fresh=False)
        self.known = list(known)
        self._transport_or_factory = (transport, factory)
        self.mine: Set[str] = set()
        self.result: Dict[str, Any] = {"tag": self.log.tag, "candidates": [], "deleted": [], "absent": [],
                                       "reported": [], "errors": [], "left": [], "residue_empty": False,
                                       "no_order": None}

    def execute(self) -> Dict[str, Any]:
        self.guard.enter_cleanup(self.log)
        self.out(f"clean-up {self.log.tag} of RUN_ID {self.m.run_id} — log {self.log.dir}")
        try:
            transport, factory = self._transport_or_factory
            self.t = transport if transport is not None else self.guard.wrap(factory())
            from_log, unanswered = self._from_log()
            self.mine = set(self.known) | from_log
            candidates: Set[str] = set(self.mine)
            title = "candidates: the run log, the SKU and title searches" + (
                " — polled 60 s (a create sent without its answer)" if unanswered else "")
            with self.step("C.1", title):
                tries = 1 + contract.CLEANUP_POLL_FOR_S // contract.CLEANUP_POLL_S if unanswered else 1
                for i in range(tries):
                    if i:
                        self.sleep(contract.CLEANUP_POLL_S)
                    candidates |= self._search()
                self.result["candidates"] = sorted(candidates)
                self.check("candidates", "every product of this run", sorted(candidates), True)
            with self.step("C.2", "marker check (title, vendor, every SKU), then productDelete",
                           roots=("productDelete",)):
                for gid in sorted(candidates):
                    self._check_and_delete(gid)
            with self.step("C.3", "this run's products read by id: null each (list §6, the null reads)"):
                left = self._left()
            products_gone, self.result["no_order"] = self.residue_proof()
            self.result["residue_empty"] = products_gone and not left
        except BaseException as exc:  # recorded; the summary says what is left
            self.result["errors"].append(_why(exc))
        self.guard.close()
        self._write_summary()
        return self.result

    def _from_log(self) -> Tuple[Set[str], bool]:
        """Product ids the run log holds (bindings, create / duplicate answers) and
        whether a create or a duplicate was sent without a readable answer."""
        ids: Set[str] = set()
        unanswered = False
        events = self.log.dir / "events.jsonl"
        if events.exists():
            for line in events.read_text(encoding="utf-8").splitlines():
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if ev.get("kind") == "bind" and ev.get("role") in ("A", "B") and isinstance(ev.get("gid"), str):
                    ids.add(ev["gid"])
        answered: Dict[str, Optional[str]] = {}
        calls = self.log.dir / "calls.jsonl"
        if calls.exists():
            for line in calls.read_text(encoding="utf-8").splitlines():
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if rec.get("doc") in ("T.productSet", "D1") and rec.get("req_file"):
                    answered[rec["req_file"]] = rec.get("ans_file")
        for req in sorted(self.log.dir.glob("*-T.productSet.req.json")) + sorted(self.log.dir.glob("*-D1.req.json")):
            ans = answered.get(req.name)
            gid = self._created_id(self.log.dir / ans) if ans else None
            if gid:
                ids.add(gid)
            else:
                unanswered = True
        return ids, unanswered

    @staticmethod
    def _created_id(path: Path) -> Optional[str]:
        try:
            data = (json.loads(path.read_text(encoding="utf-8")) or {}).get("data") or {}
        except (OSError, ValueError, AttributeError):
            return None
        product = ((data.get("productSet") or {}).get("product") or
                   (data.get("productDuplicate") or {}).get("newProduct") or {})
        gid = product.get("id") if isinstance(product, dict) else None
        return gid if isinstance(gid, str) else None

    def _search(self) -> Set[str]:
        found: Set[str] = set()
        for doc, query, root in ((docs.VARIANTS_BY_SKU, f"sku:{self.m.sku}", "productVariants"),
                                 (docs.PRODUCTS_BY_TITLE, contract.TITLE_SEARCH, "products")):
            try:
                nodes = (self.t.graphql(doc, {"first": 10, "query": query}).get(root) or {}).get("nodes") or []
            except ShopifyTransportError as exc:
                self.result["errors"].append(f"{root} search: {exc}")
                continue
            for n in nodes:
                gid = ((n or {}).get("product") or {}).get("id") if root == "productVariants" else (n or {}).get("id")
                if isinstance(gid, str):
                    found.add(gid)
        return found

    def _check_and_delete(self, gid: str) -> None:
        try:
            product = self.t.graphql(docs.MARKER_READ, {"id": gid}).get("product")
        except ShopifyTransportError as exc:
            self.result["errors"].append(f"{gid} read: {exc}")
            self.check(gid, "read", f"error: {exc}", False)
            return
        if product is None:
            self.result["absent"].append(gid)
            self.check(gid, "deleted or absent", "absent", True)
            return
        variants = product.get("variants") or {}
        nodes = variants.get("nodes") or []
        failed = [name for name, ok in (
            ("title", self.m.title_matches(product.get("title"))),
            ("vendor", product.get("vendor") == self.m.vendor),
            ("sku", bool(nodes) and all((n or {}).get("sku") == self.m.sku for n in nodes)
             and not (variants.get("pageInfo") or {}).get("hasNextPage")),
        ) if not ok]
        if failed:
            if gid in self.mine:  # the log said it was this run's: it stays one to prove gone
                self.result["errors"].append(f"{gid}: in the run log but fails the marker ({', '.join(failed)})")
            self.result["reported"].append({"id": gid, "title": product.get("title"), "failed": failed})
            self.check(gid, "this run's marker", f"REPORTED, never deleted: {', '.join(failed)} failed", True)
            return
        self.mine.add(gid)
        try:
            self.guard.verify_for_delete(gid)
            deleted = ops.product_delete(self.t, gid)
        except (Exception, RunStop) as exc:
            self.result["errors"].append(f"{gid} delete: {_why(exc)}")
            self.check(gid, "deleted", f"error: {_why(exc)}", False)
            return
        (self.result["deleted"] if deleted == gid else self.result["errors"]).append(gid)
        self.check(gid, "deleted", deleted, deleted == gid)

    def _left(self) -> List[str]:
        """This run's products (the log's, the run's, the marker-verified) that a read
        by id still finds — a search that lags cannot prove them gone."""
        left: List[str] = []
        for gid in sorted(self.mine):
            try:
                product: Any = self.t.graphql(docs.MARKER_READ, {"id": gid}).get("product")
            except ShopifyTransportError as exc:
                product = f"error: {exc}"
            if not self.check(gid, "null", "null" if product is None else product, product is None):
                left.append(gid)
        self.result["left"] = left
        return left

    def _write_summary(self) -> None:
        mine = [c for c in self.guard.calls if c.tag == self.log.tag]
        by_seq = {c.seq: c for c in self.guard.calls}
        totals = self._call_totals(mine)
        name = f"{self.log.tag}-summary"
        self.result["summary"] = str(self.log.dir / f"{name}.md")
        self.result["totals"] = totals
        self.log.write_json(f"{name}.json", {**self.result, "steps": [
            {"name": r.name, "verdict": r.verdict, "note": r.note, "checks": r.checks} for r in self.steps],
            "refusals": [r for r in self.guard.refusals if r.get("mode") == "cleanup"],
            "findings": self.guard.findings})
        res = self.result
        md = [f"# F7.3 clean-up {self.log.tag} of RUN_ID {self.m.run_id}", "",
              f"- Residue ({self.RESIDUE_PREFIX}.1–{self.RESIDUE_PREFIX}.3): "
              f"**{'EMPTY' if res['residue_empty'] else 'NOT PROVEN'}**; "
              f"orders ({self.RESIDUE_PREFIX}.4): {res['no_order']}",
              f"- Candidates {res['candidates']}", f"- Deleted {res['deleted']}", f"- Absent {res['absent']}",
              f"- Reported, never deleted: {res['reported']}", f"- Still read by id: {res['left']}",
              f"- Errors: {res['errors']}",
              f"- Calls {totals['calls']} (mutations {totals['mutations']}); POSTs {totals['posts']}", "",
              "## Steps", ""]
        md += self._steps_md(by_seq)
        self.log.write_text(f"{name}.md", "\n".join(md) + "\n")
        self.out(f"clean-up {self.log.tag}: residue {'EMPTY' if res['residue_empty'] else 'NOT PROVEN'} — "
                 f"{self.result['summary']}")


def run_cleanup(*, run_id: str, token: str, log_root: Path = DEFAULT_ROOT,
                transport_factory: Callable[[ShopifyConfig], ShopifyTransport] = ShopifyTransport,
                clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep,
                hooks: Optional[Dict[str, Callable[[Any], None]]] = None,
                out: Callable[[str], None] = print, policy: Policy = LIST1,
                residue_prefix: str = "S4") -> Dict[str, Any]:
    """``python -m f73_live cleanup --list <list> --run-id <RUN_ID>`` (list §6: re-runnable, idempotent
    by state). ``policy`` and ``residue_prefix`` are the plan's (list 2: ``FIXES``, ``S8``). A run log
    that names another list refuses: the clean-up of one list is not the other's."""
    if not _RUN_ID.match(run_id or ""):
        raise Refused("--run-id must be the run's 12-digit UTC yyyymmddHHMM")
    preflight(None)  # the code pins; no time window for a clean-up
    header = run_dir(Path(log_root), run_id) / "header.json"
    if header.is_file():
        try:
            logged = (json.loads(header.read_text(encoding="utf-8")) or {}).get("list", "f73")  # list 1 predates the key
        except (OSError, ValueError, AttributeError):
            logged = None
        if logged is not None and logged != policy.name:
            raise Refused(f"the run log of {run_id} is list {logged!r}, not {policy.name!r}")
    marker = contract.Marker(run_id)
    config = ShopifyConfig(store=contract.STORE, token=token, api_version=contract.API_VERSION,
                           promo_location_id=P)
    cleanup = Cleanup(guard=None, transport=None, log_root=log_root, marker=marker, sleep=sleep,  # type: ignore[arg-type]
                      out=out, hooks=hooks, factory=lambda: transport_factory(config), residue_prefix=residue_prefix)
    cleanup.guard = SendGuard(marker, cleanup.log, clock=clock, policy=policy)
    return cleanup.execute()
