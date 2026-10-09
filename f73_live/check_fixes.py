"""List 2 — the F7.3 fixes' live check (``docs/f7.3-fixes-live-check.md``, D49 item 3).

``python -m f73_live run --list fixes --live --token-file <path>``: §5's step table in its
order — S0 reads, S1 ``A`` (a ``productSet`` at Magazzino only, with two images), S2 ``B`` (D1 with
``includeImages``), S3 CREATE's inventory phase in the fix's order (C2), S4 the E15 tests on ``A``'s
``I1`` (C3), S5 the old activation body on an absent level (C4), S6 the idempotency re-send (C5), S7
the deletes, S8 the residue proof — with the same log, guard, transport wiring, budgets, deadline and
clean-up as list 1 (:class:`f73_live.runner.Run`); only the plan differs.

Nothing here judges an answer the list leaves open: a step's oracle that fails is a FAIL row; only the
guard's conditions abort (list 2 §5 "The guard", rule 3). The answers to C1–C5 are collected in
``self.answers`` as the steps read them and written to ``summary.md`` / ``summary.json``.
"""
from __future__ import annotations

import hashlib
import json
from datetime import timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlparse

from backend.services import resolvers
from backend.shopify import ops
from backend.shopify.transport import ShopifyTransportError

from f73_live import contract
from f73_live import documents as docs
from f73_live.guard import FIXES
from f73_live.runner import ACT, ADJ, DEACT, P, Run, run_cleanup

M = contract.MAGAZZINO
LOC_NAMES = {P: "P", M: "M"}
R053_TEXT = "available and on_hand quantities at the same time"      # run 202610091404's message (R053)
RESIDUE_PREFIX = "S8"
SPEC = Path(__file__).resolve().parents[1] / "docs" / "f7.3-fixes-live-check.md"


def _brief(answer: Dict[str, Any]) -> str:
    """An inventory send's outcome in a few words, the store's own message when it refused."""
    if answer.get("exception"):
        return f"{answer['exception']}: {answer.get('message')}"
    if answer.get("ok"):
        return "ok"
    messages = list(dict.fromkeys(e.get("message") for e in answer.get("errors") or [] if e.get("message")))
    codes = answer.get("codes") or []
    return "refused: " + ("; ".join(messages) or "userErrors") + (f" [{', '.join(codes)}]" if codes else "")


def _is_zero(level: Dict[str, Any]) -> bool:
    return (level.get("available"), level.get("committed"), level.get("on_hand")) == (0, 0, 0)


def _units_result(before: Optional[int], after: Optional[int]) -> str:
    """What an activation (``available`` 0) did to the units an inactive level held."""
    if before in (0, None):
        return "no units to drop"
    return "dropped" if after == 0 else "kept" if after == before else "other"


class FixesRun(Run):
    """``python -m f73_live run --list fixes``: list 2 §5's table, in order; on any abort, §6."""

    LIST = "fixes"
    KEY_NAMES: Sequence[str] = contract.FIXES_KEY_NAMES
    POLICY = FIXES
    CONTRACT = "docs/f7.3-fixes-live-check.md (list 2, D49 item 3)"
    RESIDUE_PREFIX = RESIDUE_PREFIX

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.answers: Dict[str, Dict[str, Any]] = {f"C{n}": {} for n in range(1, 6)}
        self.actives: List[Dict[str, Any]] = []      # the ACTIVE outlet members, in D18's order (S0.3)
        self.x: Optional[str] = None                 # X: the first of them with >= 2 image URLs (S0.4)
        self.urls: List[str] = []                    # X's first two image URLs (S0.4)
        self.d6_reads: List[Dict[str, Any]] = []     # the members S0.4 read, in order, with their URL counts
        self.dup: Optional[ops.Duplicated] = None    # D1's answer (S2.1)
        self.t_dup = 0.0                             # the clock at that answer
        self.d10_refused: List[str] = []             # S3.1: the variants whose D10 was refused
        self.i1_p: Dict[str, Any] = {}               # the last read of I1 at P
        self.f4_ok = False                           # S4.3 deactivated I1's P level (S4.4-S4.6 constructible)
        self.f4_after: Dict[str, Any] = {}
        self.body_ka = ""                            # S6.1's body, whose key is KA = K9
        self.s63_units: Optional[int] = None

    # -- the plan ------------------------------------------------------------------------------------
    def _header_extra(self) -> Dict[str, Any]:
        try:
            sha = hashlib.sha256(SPEC.read_bytes()).hexdigest()
        except OSError:
            sha = None
        return {"key_aliases": contract.FIXES_KEY_ALIASES, "contract_sha256": sha, "magazzino": M,
                "caps": {"calls": contract.FIXES_MAX_RUN_CALLS, "mutations": contract.FIXES_MAX_RUN_MUTATIONS,
                         "posts": contract.FIXES_MAX_RUN_POSTS}}

    def _steps(self) -> None:
        for part in (self._l2_s0, self._l2_s1, self._l2_s2, self._l2_s3, self._l2_s4, self._l2_s5, self._l2_s6,
                     self._l2_s7):
            part()

    # -- records -------------------------------------------------------------------------------------
    @staticmethod
    def _state(level: Dict[str, Any]) -> Any:
        """A D12 read as a record: the item missing, the level absent, or its state."""
        if not level["found"]:
            return "item not found"
        if not level["present"]:
            return "absent"
        return {"active": level["active"], "available": level["available"], "committed": level["committed"],
                "on_hand": level["on_hand"]}

    def _expect_levels(self, inv: List[Dict[str, Any]], v_roles: Tuple[str, str], i_roles: Tuple[str, str],
                       want: Dict[str, Tuple[bool, int]]) -> bool:
        """D13 on ``A`` / ``B``: both variants, and per variant exactly the levels in ``want`` (location →
        (active, units)). The structure is required (the ids are bound off it); the levels are oracles."""
        by = {v.get("title"): v for v in inv}
        self.require("variants", ["F73-1", "F73-2"], sorted(str(k) for k in by),
                     len(inv) == 2 and set(by) == {"F73-1", "F73-2"})
        every = True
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
            by_loc = {x.get("location_id"): x for x in levels}
            exact = len(by_loc) == len(levels) and set(by_loc) == set(want) and not v.get("levels_truncated")
            every &= self.check(f"{size} levels", f"exactly {[LOC_NAMES[loc] for loc in want]}",
                                [LOC_NAMES.get(x.get("location_id"), x.get("location_id")) for x in levels], exact)
            for loc, (active, units) in want.items():
                lvl = by_loc.get(loc)
                got = None if lvl is None else {"active": lvl.get("is_active"), "available": lvl.get("available"),
                                                "committed": lvl.get("committed"), "on_hand": lvl.get("on_hand")}
                ok = lvl is not None and lvl.get("is_active") is active and (
                    lvl.get("available"), lvl.get("committed"), lvl.get("on_hand")) == (units, 0, units)
                every &= self.check(f"{size} {LOC_NAMES[loc]} level",
                                    {"active": active, "available": units, "committed": 0, "on_hand": units}, got, ok)
        return every

    def _media_nodes(self, role: str) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        """``T.mediaStatus`` on ``A`` / ``B``: its media nodes, or why they cannot be read. A read that
        errors is a recorded answer (C1's), not a stop: the surface is the new one under test."""
        try:
            data = self.t.graphql(docs.MEDIA_STATUS, {"id": self.ids[role]})
        except ShopifyTransportError as exc:
            return None, f"{type(exc).__name__}: {exc}"
        product = data.get("product")
        if product is None:
            return None, "product is null"
        return list((product.get("media") or {}).get("nodes") or []), None

    def _media_urls(self, role: str) -> Tuple[Optional[List[str]], Optional[str]]:
        try:
            return ops.get_product_media(self.t, self.ids[role]), None
        except (ShopifyTransportError, ops.ProductNotFound) as exc:
            return None, f"{type(exc).__name__}: {exc}"

    @staticmethod
    def _ready(nodes: Optional[List[Dict[str, Any]]], want: Optional[int] = None) -> bool:
        images = [n for n in nodes or [] if n.get("mediaContentType") == "IMAGE"]
        return bool(nodes) and len(images) == len(nodes) and all(n.get("status") == "READY" for n in nodes) and (
            want is None or len(nodes) == want)

    # -- S0 ------------------------------------------------------------------------------------------
    def _l2_s0(self) -> None:
        with self.step("S0.1", "D8 locations: 'Promo' = P and 'Magazzino' = M, both active"):
            nodes = ops.get_locations(self.t)
            for name, want, role in ((contract.PROMO_NAME, P, "P"), (contract.MAGAZZINO_NAME, M, "M")):
                hit = [n for n in nodes if n.get("name") == name]
                self.require(f"locations named {name}", 1, len(hit), len(hit) == 1)
                self.require(f"{name}'s id", want, hit[0].get("id"), hit[0].get("id") == want)
                self.require(f"{name} isActive", True, hit[0].get("isActive"), hit[0].get("isActive") is True)
                self.guard.bind(role, want)
        with self.step("S0.2", "D20 sku:<SKU>: 0 edges"):
            _, meta = resolvers._resolve_candidates(self.t, self.m.sku)
            self.require("edges", 0, meta["server_count"], meta["server_count"] == 0)
        with self.step("S0.3", "D18 outlet (one page): non-null, no member carries the marker; its ACTIVE members "
                               "in order"):
            first = len(self.guard.calls)
            members = ops.enumerate_outlet_products(self.t)
            pages = sum(1 for c in self.guard.calls[first:] if c.doc == "D18" and not c.resend)
            marked = [x.get("id") for x in members if "ZZ-F73" in (x.get("title") or "")]
            self.check("members", "at least one", len(members), len(members) > 0)
            self.check("D18 pages read", 1, pages, pages == 1)
            self.require("members carrying the marker", [], marked, not marked)
            self.actives = [x for x in members if x.get("status") == "ACTIVE"]
            self.require("ACTIVE members", ">= 1", len(self.actives), len(self.actives) >= 1)
        with self.step("S0.4", "D6 on the ACTIVE members in order until one X has >= 2 image URLs (at most 3 reads)"):
            for member in self.actives[:contract.OUTLET_D6_READS]:
                try:
                    got, note = ops.get_product_media(self.t, member["id"]), None
                except ops.ProductNotFound:
                    got, note = [], "null"
                self.d6_reads.append({"member": member["id"], "urls": len(got), **({"note": note} if note else {})})
                if len(got) >= 2:
                    self.x, self.urls = member["id"], got[:2]
                    break
            self.check("D6 reads, in D18's order", f"until one has >= 2 image URLs, at most {contract.OUTLET_D6_READS}",
                       self.d6_reads, True)
            self.require("an ACTIVE member with >= 2 image URLs", f"one of the first {contract.OUTLET_D6_READS}",
                         self.x or f"none in {len(self.d6_reads)} read(s)", self.x is not None)
            self.check("X's first two URLs", "two distinct https URLs", self.urls,
                       len(set(self.urls)) == 2 and all(u.startswith("https://") for u in self.urls))
            hosts = sorted({urlparse(u).hostname or "" for u in self.urls})
            self.check("host (the store's CDN)", ["cdn.shopify.com"], hosts, hosts == ["cdn.shopify.com"])
            self.guard.bind_urls(self.urls)
        with self.step("S0.5", "run log: RUN_ID, marker, K1…K9 (+KB, KC) and X's URLs on disk before any write"):
            self.log.write_json("urls.json", {"outlet_member": self.x, "urls": self.urls, "d6_reads": self.d6_reads})
            header = json.loads((self.log.dir / "header.json").read_text(encoding="utf-8"))
            ok = (header.get("run_id") == self.run_id and header.get("keys") == self.keys
                  and (header.get("marker") or {}).get("sku") == self.m.sku and header.get("list") == self.LIST)
            self.require("header.json", "RUN_ID, marker, keys", "present" if ok else header, ok)
            logged = json.loads((self.log.dir / "urls.json").read_text(encoding="utf-8"))
            self.require("urls.json", self.urls, logged.get("urls"), logged.get("urls") == self.urls)
            writes = [c.seq for c in self.guard.calls if c.op == "mutation"]
            self.require("writes before it", [], writes, not writes)

    # -- S1 ------------------------------------------------------------------------------------------
    def _l2_s1(self) -> None:
        with self.step("S1.1", "test-only productSet: A, DRAFT, Magazzino only at 0, two images",
                       roots=("productSet",)):
            self._create_a(contract.product_set_input_fixes(self.m, self.urls, M))
        with self.step("S1.2", "D13 A: 2 variants; levels exactly [M] active at 0; no Promo level"):
            self._expect_levels(ops.read_variant_inventory(self.t, self.ids["A"]), ("A1", "A2"), ("I1", "I2"),
                                {M: (True, 0)})
        with self.step("S1.3", "T.mediaStatus A every 5 s <= 60 s: 2 images, READY"):
            nodes, err, tries = None, None, 0
            for i in range(contract.MEDIA_TRIES):
                if i:
                    self.sleep(contract.MEDIA_POLL_S)
                tries = i + 1
                nodes, err = self._media_nodes("A")
                if err is None and self._ready(nodes, 2):
                    break
            statuses = err if nodes is None else [(n.get("mediaContentType"), n.get("status")) for n in nodes]
            self.check("A's media", [("IMAGE", "READY")] * 2, statuses, err is None and self._ready(nodes, 2))
            self.check("polls", f"<= {contract.MEDIA_TRIES} (every {contract.MEDIA_POLL_S} s, "
                                f"<= {contract.MEDIA_POLL_FOR_S} s)", tries, True)
            self.answers["C1"].update(a_images=len(nodes or []), a_ready=err is None and self._ready(nodes, 2),
                                      a_polls=tries)
        with self.step("S1.4", "D19 A: DRAFT, collections []"):
            self._expect_core(ops.get_product_core(self.t, self.ids["A"]), "DRAFT")

    # -- S2 ------------------------------------------------------------------------------------------
    def _l2_s2(self) -> None:
        c1 = self.answers["C1"]
        with self.step("S2.1", "D1 A → B (DRAFT, includeImages true): B and D1's imageJob", roots=("productDuplicate",)):
            dup = ops.product_duplicate(self.t, self.ids["A"], self.m.dup_title)
            self.t_dup = self.clock()
            self.dup = dup
            self.guard.bind("B", dup.product_gid)              # B on the log at once (B1, B2, J1, J2: S2.4's read)
            new = ((((self.guard.last_json() or {}).get("data") or {}).get("productDuplicate") or {})
                   .get("newProduct") or {})
            self.require("status", "DRAFT", new.get("status"), new.get("status") == "DRAFT")
            self.require("title (the marker)", self.m.dup_title, new.get("title"), new.get("title") == self.m.dup_title)
            self.check("imageJob {id, done}", "an id (done recorded)",
                       {"id": dup.image_job_id, "done": dup.image_job_done}, bool(dup.image_job_id))
            self.check("D1's answer at (UTC)", "recorded", self.now_utc().astimezone(timezone.utc).isoformat(), True)
            c1.update(job_id=dup.image_job_id, job_done_at_answer=dup.image_job_done)
        with self.step("S2.2", "T.job every 3 s <= 120 s (C1): done; the seconds since D1's answer"):
            job_id = self.dup.image_job_id if self.dup else None
            if not job_id:
                self.check("job", "an imageJob id from D1", "D1 returned no imageJob", False)
                c1.update(job_done=None, job_seconds=None, job_polls=0)
            else:
                done, tries, last = False, 0, None
                for i in range(contract.JOB_TRIES):
                    if i:
                        self.sleep(contract.JOB_POLL_S)
                    tries = i + 1
                    try:
                        last = self.t.graphql(docs.JOB, {"id": job_id}).get("job")
                    except ShopifyTransportError as exc:
                        last = f"error: {type(exc).__name__}: {exc}"
                        continue
                    if isinstance(last, dict) and last.get("done") is True:
                        done = True
                        break
                seconds = round(self.clock() - self.t_dup, 1) if done else None
                self.check("job done", True, last, done)
                self.check("seconds from D1's answer", "recorded, or 'not done in 120 s'",
                           seconds if done else f"not done in {contract.JOB_POLL_FOR_S} s", True)
                c1.update(job_done=done, job_seconds=seconds, job_polls=tries)
        with self.step("S2.3", "D6 A, D6 B, T.mediaStatus B (C1): B's count = A's (2); READY"):
            a_urls, a_err = self._media_urls("A")
            b_urls, b_err = self._media_urls("B")
            nodes, err = self._media_nodes("B")
            self.check("D6 A's images", 2, len(a_urls) if a_urls is not None else a_err,
                       a_urls is not None and len(a_urls) == 2)
            self.check("D6 B's images = A's", len(a_urls or []), len(b_urls) if b_urls is not None else b_err,
                       a_urls is not None and b_urls is not None and len(b_urls) == len(a_urls))
            statuses = err if nodes is None else [(n.get("mediaContentType"), n.get("status")) for n in nodes]
            ready = err is None and self._ready(nodes, len(a_urls or []))
            self.check("B's media", [("IMAGE", "READY")] * len(a_urls or []), statuses, ready)
            copied = a_urls is not None and b_urls is not None and len(a_urls) == 2 and len(b_urls) == len(a_urls)
            c1.update(b_images=len(b_urls) if b_urls is not None else None, b_ready=ready, images_copied=copied)
        with self.step("S2.4", "D13 B, D19 B: levels exactly [M] active at 0; DRAFT, collections []"):
            self._expect_levels(ops.read_variant_inventory(self.t, self.ids["B"]), ("B1", "B2"), ("J1", "J2"),
                                {M: (True, 0)})
            self._expect_core(ops.get_product_core(self.t, self.ids["B"]), "DRAFT")

    # -- S3: CREATE's inventory phase in the fix's order (C2) ------------------------------------------
    def _l2_s3(self) -> None:
        keys, c2 = self.keys, self.answers["C2"]
        c2.update(d10={}, d11={}, refused=[])
        with self.step("S3.1", "per Bi: D12 Ji@P; D10 Ji@P (K1, K2); D12 Ji@P (C2)", roots=(ACT,)):
            for role, key in (("J1", "K1"), ("J2", "K2")):
                before = self._level(role)
                self.check(f"{role}@P before", "absent", self._state(before), before["found"] and not before["present"])
                ans = self._send(ops.activate_request(self.ids[role], P, keys[key]))
                lvl = ans.get("level") or {}
                self.check(f"{role} D10 ({key})", "ok, inventoryLevel.isActive true", ans,
                           ans["ok"] and lvl.get("isActive") is True)
                after = self._level(role)
                self.check(f"{role}@P after", {"active": True, "available": 0, "committed": 0, "on_hand": 0},
                           self._state(after), after["present"] and after["active"] is True and _is_zero(after))
                c2["d10"][role] = _brief(ans)
                if not ans["ok"]:
                    self.d10_refused.append(role)
                    c2["refused"].append(f"D10 {role}: {_brief(ans)}")
        skip = (f"S3.1's D10 refused ({', '.join(self.d10_refused)}): CREATE would abort on the store (C2: no) — "
                "S3.2–S3.4 skipped") if self.d10_refused else None
        with self.step("S3.2", "D13 B (the re-read): each variant P active 0, M active 0"):
            if skip:
                self.skip(skip)
            else:
                self._expect_levels(ops.read_variant_inventory(self.t, self.ids["B"]), ("B1", "B2"), ("J1", "J2"),
                                    {P: (True, 0), M: (True, 0)})
        with self.step("S3.3", "per Bi: D12 Ji@M; D11 its M level; D12 Ji@M (C2)", roots=(DEACT,)):
            if skip:
                self.skip(skip)
            else:
                for role in ("J1", "J2"):
                    before = self._level(role, loc=M)
                    self.check(f"{role}@M before", {"active": True, "available": 0, "committed": 0, "on_hand": 0},
                               self._state(before), before["present"] and before["active"] is True and _is_zero(before))
                    if not before["present"] or not before["id"]:
                        self.check(f"{role} D11", "an M level to deactivate", "absent: nothing sent", False)
                        c2["d11"][role] = "no M level"
                        continue
                    ans = self._send(ops.deactivate_request(before["id"]))
                    self.check(f"{role} D11", "ok (no userErrors: P keeps it stocked)", ans, ans["ok"])
                    after = self._level(role, loc=M)
                    self.check(f"{role}@M after", "inactive, quantities recorded", self._state(after),
                               after["present"] and after["active"] is False)
                    c2["d11"][role] = _brief(ans)
                    if not ans["ok"]:
                        c2["refused"].append(f"D11 {role}: {_brief(ans)}")
        with self.step("S3.4", "D13 B (C2's oracle, invariant (b)): each variant P active 0, M inactive 0"):
            if skip:
                self.skip(skip)
                c2["promo_only"] = False
            else:
                inv = ops.read_variant_inventory(self.t, self.ids["B"])
                self._expect_levels(inv, ("B1", "B2"), ("J1", "J2"), {P: (True, 0), M: (False, 0)})
                # C2's answer is invariant (b): each variant stocked at Promo and nowhere else active — the
                # states; a quantity the store does not return for an inactive level is the row's, not C2's.
                c2["promo_only"] = len(inv) == 2 and all(
                    not v.get("levels_truncated")
                    and {x.get("location_id"): x.get("is_active") for x in v.get("levels") or []} == {P: True, M: False}
                    for v in inv)
        c2["skipped"] = skip

    # -- S4: E15 on A's I1 (C3) --------------------------------------------------------------------------
    def _l2_s4(self) -> None:
        i1, keys, c3 = self.ids["I1"], self.keys, self.answers["C3"]
        with self.step("S4.1", "D12 I1@P; D10 I1@P (K3); D12: absent; ok; active 0", roots=(ACT,)):
            before = self._level("I1")
            self.check("I1@P before", "absent", self._state(before), before["found"] and not before["present"])
            ans = self._send(ops.activate_request(i1, P, keys["K3"]))
            after = self._level("I1")
            self.check("D10 (K3)", "ok", ans, ans["ok"])
            self.check("I1@P after", {"active": True, "available": 0, "committed": 0, "on_hand": 0},
                       self._state(after), after["present"] and after["active"] is True and _is_zero(after))
            self.i1_p = after
        with self.step("S4.2", "D9 +2 on I1@P, changeFromQuantity 0 (K4); D12: ok; available 2", roots=(ADJ,)):
            ans = self._send(ops.adjust_request(i1, P, 2, 0, keys["K4"]))
            after = self._level("I1")
            self.check("D9 (K4)", "ok", ans, ans["ok"])
            self.check("I1@P available", 2, after["available"], after["available"] == 2)
            self.i1_p = after
        with self.step("S4.3", "D11 I1's P level; D12 (F4): ok (M keeps it stocked); inactive, units kept (2) or "
                               "cleared (0)", roots=(DEACT,)):
            level_id = self.i1_p.get("id")
            if not level_id:
                self.skip("no P level on I1 to deactivate: S4.4–S4.6 not constructible")
                c3["f4"] = "not constructible"
            else:
                held = self.i1_p.get("available")
                ans = self._send(ops.deactivate_request(level_id))
                after = self._level("I1")
                inactive = after["present"] and after["active"] is False
                self.check("I1@P held before the deactivation", 2, held, held == 2)
                self.check("D11", "ok (M keeps I1 stocked)", ans, ans["ok"])
                self.check("I1@P after", "inactive; units kept (2) or cleared (0)", self._state(after),
                           inactive and after["available"] in (2, 0))
                self.f4_ok = bool(ans["ok"] and inactive)
                self.f4_after = after
                c3["f4_answer"] = _brief(ans)
                if not self.f4_ok:
                    c3["f4"] = "refused" if not ans["ok"] else "level did not read inactive"
                    self.current.note = "S4.3 refused: S4.4–S4.6 not constructible"
                else:
                    c3["f4"] = (f"not measurable: I1@P held {held} unit(s) before, not the 2 of S4.2" if held != 2
                                else "kept" if after["available"] == 2 else "cleared" if after["available"] == 0
                                else "other")
                    c3["f4_units"] = after["available"]
        skip = None if self.f4_ok else "S4.3 refused: S4.4–S4.6 not constructible (list 1's rule for T5)"
        if skip:
            c3.setdefault("f4", "not constructible")
        with self.step("S4.4", "D13 A; T.levelNoInactive I1@P (T2): isActive false with its quantities; "
                               "control: null"):
            if skip:
                self.skip(skip)
                c3["t2"] = "not constructible"
            else:
                inv = ops.read_variant_inventory(self.t, self.ids["A"])
                v1 = next((v for v in inv if v.get("inventoryItemId") == i1), {})
                lvl = next((x for x in v1.get("levels") or [] if x.get("location_id") == P), None)
                units = self.f4_after["available"]
                got = None if lvl is None else {"is_active": lvl.get("is_active"), "available": lvl.get("available"),
                                                "on_hand": lvl.get("on_hand")}
                returned = lvl is not None and lvl.get("is_active") is False and lvl.get("available") == units
                self.check("D13: I1's P level", f"isActive false, available {units}", got, returned)
                ctl = self.t.graphql(docs.LEVEL_WITHOUT_INACTIVE, {"id": i1, "loc": P}).get("inventoryItem") or {}
                null = "inventoryLevel" in ctl and ctl["inventoryLevel"] is None
                self.check("control (no includeInactive)", {"inventoryLevel": None}, ctl, null)
                c3["t2"] = {"includeInactive_read_returned_the_level": returned, "control_null": null, "level": got}
        with self.step("S4.5", "D12; D9 +1 on I1's inactive level, changeFromQuantity live (K5); D12 (T1)",
                       roots=(ADJ,)):
            if skip:
                self.skip(skip)
                c3["t1"] = "not constructible"
            else:
                before = self._level("I1")
                live = self._cfq(before)
                ans = self._send(ops.adjust_request(i1, P, 1, live, keys["K5"]))
                after = self._level("I1")
                self.check("D9 (K5) on the inactive level", "recorded (ok or refused)", ans, True)
                self.check("quantities", "recorded", {"before": self._state(before), "after": self._state(after)}, True)
                c3["t1"] = {"answer": _brief(ans), "ok": ans["ok"], "available_before": before["available"],
                            "available_after": after["available"], "active_after": after["active"]}
                self.i1_p = after
        with self.step("S4.6", "D10 I1@P available 0 (K6); D12 (E15's activation): active; units dropped (0) "
                               "or kept", roots=(ACT,)):
            if skip:
                self.skip(skip)
                c3["activation"] = "not constructible"
            else:
                before = self.i1_p                                       # S4.5's read: the table has W 1, R 1
                ans = self._send(ops.activate_request(i1, P, keys["K6"]))
                after = self._level("I1")
                self.check("D10 (K6)", "recorded", ans, True)
                self.check("I1@P after", "active; units dropped (0) or kept", self._state(after),
                           after["present"] and after["active"] is True)
                units_before = before.get("available")
                c3["activation"] = {"answer": _brief(ans), "ok": ans["ok"], "active": after["active"],
                                    "units_before": units_before, "units_after": after["available"],
                                    "result": _units_result(units_before, after["available"])}
                self.i1_p = after
        with self.step("S4.7", "D12; D9 to 0 if any unit (K7); D12 if written: I1@P at 0", roots=(ADJ,)):
            level = self._level("I1")
            live = level["available"]
            if live:
                ans = self._send(ops.adjust_request(i1, P, -live, live, keys["K7"]))
                after = self._level("I1")           # the oracle is the state: the store answers quantityAfterChange
                #                                     null (run 202610091404, R059), so the answer says nothing here
                self.check("D9 (K7)", "ok", ans, ans["ok"])
                self.check("I1@P after the zeroing", "available 0", self._state(after),
                           after["present"] and after["available"] == 0)
            elif not level["present"]:                      # an absent level holds no unit: nothing to zero
                self.check("I1@P (absent: no unit to zero)", "at 0, or absent", self._state(level), level["found"])
            else:
                self.check("I1@P available (no write)", 0, live, live == 0)

    # -- S5: the old activation body on an absent level (C4) -----------------------------------------------
    def _l2_s5(self) -> None:
        i2 = self.ids["I2"]
        with self.step("S5.1", "D12 I2@P; T.activateOld I2@P (K8); D12 (C4): absent; refused or ok", roots=(ACT,)):
            before = self._level("I2")
            self.check("I2@P before", "absent", self._state(before), before["found"] and not before["present"])
            ans = self._send(docs.activate_old_request(i2, P, self.keys["K8"]))
            after = self._level("I2")
            r053 = any(R053_TEXT in (e.get("message") or "") for e in ans.get("errors") or [])
            self.check("T.activateOld (K8)", "refused (R053's message) or ok — recorded", ans, True)
            absent = after["found"] and not after["present"]
            self.check("I2@P after", "absent (refused) or active (ok)", self._state(after),
                       absent or (after["present"] and after["active"] is True))
            level_after = ("item not found" if not after["found"] else "absent" if absent else
                           "active" if after["active"] else "inactive")
            self.answers["C4"].update(answer="accepted" if ans["ok"] else "refused", detail=_brief(ans),
                                      r053_message=r053, level_after=level_after)

    # -- S6: the idempotency re-send (C5) --------------------------------------------------------------------
    def _l2_s6(self) -> None:
        j1, keys, c5 = self.ids["J1"], self.keys, self.answers["C5"]
        with self.step("S6.1", "D12 J1@P; D9 +1, changeFromQuantity 0 (KA = K9); D12 (C5): 0; ok; 1", roots=(ADJ,)):
            before = self._level("J1")
            self.check("J1@P before", 0, before["available"], before["available"] == 0)
            self.body_ka = ops.adjust_request(j1, P, 1, 0, keys["K9"])
            ans = self._send(self.body_ka)
            after = self._level("J1")
            self.check("D9 (KA = K9)", "ok", ans, ans["ok"])
            self.check("J1@P available", 1, after["available"], after["available"] == 1)
            c5["first"] = _brief(ans)
        with self.step("S6.2", "D9 -1, changeFromQuantity 1 (KB, a new key); D12: ok; 0", roots=(ADJ,)):
            ans = self._send(ops.adjust_request(j1, P, -1, 1, keys["KB"]))
            after = self._level("J1")
            self.check("D9 (KB)", "ok", ans, ans["ok"])
            self.check("J1@P available", 0, after["available"], after["available"] == 0)
            c5["second"] = _brief(ans)
        with self.step("S6.3", "KA's stored body re-sent byte for byte; D12 (C5): answer recorded; 0 = not "
                               "applied, 1 = applied again", roots=(ADJ,)):
            ans = self._send(self.body_ka)
            after = self._level("J1")
            self.check("KA's body again", "recorded (the cached result, a STALE, an IDEMPOTENCY_*, or applied)", ans, True)
            self.check("J1@P available", "0 (not applied) or 1 (applied again)", after["available"],
                       after["available"] in (0, 1))
            self.s63_units = after["available"]
            level_now = after["available"]
            kind = ("applied again" if level_now == 1 else
                    ("the cached result (not applied)" if ans["ok"] else _brief(ans)) if level_now == 0 else
                    f"other: the level reads {level_now}")
            c5.update(resend=_brief(ans), resend_codes=list(ans.get("codes") or []), resend_ok=ans["ok"],
                      level_after=after["available"], applied=after["available"] == 1, kind=kind)
            self.current.note = f"{kind}; level {after['available']}"
        with self.step("S6.4", "if 1: D9 -1, changeFromQuantity 1 (KC, a new key); D12: 0", roots=(ADJ,)):
            live = self.s63_units
            if not live:
                self.skip("S6.3 read 0: nothing to undo")
            else:
                ans = self._send(ops.adjust_request(j1, P, -live, live, keys["KC"]))
                after = self._level("J1")
                self.check("D9 (KC)", "ok", ans, ans["ok"])
                self.check("J1@P available", 0, after["available"], after["available"] == 0)
                c5["undo"] = _brief(ans)

    # -- S7: the deletes ----------------------------------------------------------------------------------------
    def _l2_s7(self) -> None:
        for step, role in (("S7.1", "B"), ("S7.2", "A")):
            with self.step(step, f"D19 {role}; D14 {role}; D19 {role}: DRAFT, []; deletedProductId; null",
                           roots=("productDelete",)):
                self._expect_core(ops.get_product_core(self.t, self.ids[role]), "DRAFT")
                deleted = ops.product_delete(self.t, self.ids[role])
                self.check("deletedProductId", self.ids[role], deleted, deleted == self.ids[role])
                try:
                    ops.get_product_core(self.t, self.ids[role])
                    self.gone[role] = self.check(f"D19 {role} after", "null (ProductNotFound)", "found", False)
                except ops.ProductNotFound:
                    self.gone[role] = self.check(f"D19 {role} after", "null (ProductNotFound)", "null", True)

    # -- the summary ----------------------------------------------------------------------------------------------
    def answer_texts(self) -> Dict[str, str]:
        """C1–C5 as sentences, from what the steps read (a question the run never reached says so)."""
        a = self.answers
        c1, c2, c3, c4, c5 = (a[f"C{n}"] for n in range(1, 6))
        out: Dict[str, str] = {}
        if "images_copied" not in c1:
            out["C1"] = "not reached"
        else:
            job = ("no imageJob returned" if not c1.get("job_id") else
                   f"image job done after {c1['job_seconds']} s ({c1['job_polls']} reads)" if c1.get("job_done")
                   else f"image job not done in {contract.JOB_POLL_FOR_S} s ({c1.get('job_polls')} reads)"
                   if c1.get("job_done") is False else "image job unread")
            out["C1"] = (f"images copied: {'yes' if c1['images_copied'] else 'no'} (A {c1.get('a_images')} → B "
                         f"{c1.get('b_images')}; B {'READY' if c1.get('b_ready') else 'not READY'}); {job}; "
                         f"A's media {'READY' if c1.get('a_ready') else 'not READY'} after {c1.get('a_polls')} read(s)")
        if "promo_only" not in c2:
            out["C2"] = "not reached"
        elif c2.get("skipped"):
            out["C2"] = f"no — {c2['skipped']}; refused: {c2.get('refused')}"
        else:
            out["C2"] = (f"Promo-only end state reached: {'yes' if c2['promo_only'] else 'NO'} (D10 {c2.get('d10')}, "
                         f"D11 {c2.get('d11')}); refused: {c2.get('refused') or 'nothing'}")
        if "f4" not in c3:
            out["C3"] = "not reached"
        else:
            parts = [f"F4: {c3['f4']}" + (f" (units {c3['f4_units']})" if "f4_units" in c3 else "")]
            t2, t1, act = c3.get("t2"), c3.get("t1"), c3.get("activation")
            if t2 is None:
                parts.append("T2: not reached")
            elif isinstance(t2, str):
                parts.append(f"T2: {t2}")
            else:
                parts.append("T2: the includeInactive read "
                             + ("returned" if t2["includeInactive_read_returned_the_level"] else "did NOT return")
                             + " the inactive level; the control read "
                             + ("returned null" if t2["control_null"] else "did NOT return null"))
            if t1 is None:
                parts.append("T1: not reached")
            elif isinstance(t1, str):
                parts.append(f"T1: {t1}")
            else:
                parts.append(f"T1: {t1['answer']} (available {t1['available_before']} → {t1['available_after']}, "
                             f"isActive {t1['active_after']})")
            if act is None:
                parts.append("activation: not reached")
            elif isinstance(act, str):
                parts.append(f"activation: {act}")
            else:
                parts.append(f"activation (available 0): {act['answer']}; units {act['units_before']} → "
                             f"{act['units_after']}: {act['result']}")
            out["C3"] = "; ".join(parts)
        out["C4"] = ("not reached" if "answer" not in c4 else
                     f"the old body on an absent level: {c4['answer']} ({c4['detail']}; R053's message "
                     f"{'yes' if c4['r053_message'] else 'no'}); level after: {c4['level_after']}")
        out["C5"] = ("not reached" if "resend" not in c5 else
                     f"the re-send: {c5['resend']} → {c5['kind']}; level {c5['level_after']} "
                     f"({'applied again' if c5['applied'] else 'not applied'})")
        return out

    def _step_counts(self, by_seq: Dict[int, Any]) -> Dict[str, Dict[str, int]]:
        """W and R per step of the run, not counting the transport's own re-sends."""
        counts: Dict[str, Dict[str, int]] = {}
        for rec in self.steps:
            calls = [by_seq[s] for s in rec.calls if s in by_seq and not by_seq[s].resend]
            counts[rec.name] = {"W": sum(1 for c in calls if c.op == "mutation"),
                                "R": sum(1 for c in calls if c.op == "query")}
        return counts

    def _write_summary(self, residue: bool) -> None:
        run_calls = [c for c in self.guard.calls if c.mode == "run"]
        by_seq = {c.seq: c for c in self.guard.calls}
        totals = self._call_totals(run_calls)
        texts = self.answer_texts()
        counts = self._step_counts({c.seq: c for c in run_calls})
        pre = self.RESIDUE_PREFIX
        s8 = {rec.name: rec.checks for rec in self.steps if rec.name.startswith(f"{pre}.")}
        summary = {
            "list": self.LIST, "run_id": self.run_id, "verdict": self.verdict, "residue_empty": residue,
            "no_order": self.no_order, "answers": self.answers, "answer_texts": texts, "step_counts": counts,
            "steps": [{"name": r.name, "title": r.title, "verdict": r.verdict, "note": r.note, "checks": r.checks,
                       "answers": [by_seq[s].ans_file for s in r.calls if s in by_seq]} for r in self.steps],
            "totals_run": totals,
            "totals_cleanup": self._call_totals([c for c in self.guard.calls if c.mode == "cleanup"]),
            "s8": s8, "ids": dict(self.ids), "refusals": self.guard.refusals, "findings": self.guard.findings,
            "cleanup": self.cleanup.result if self.cleanup else None,
        }
        self.log.write_json("summary.json", summary)
        verdicts = {v: sum(1 for r in self.steps if r.verdict == v) for v in ("PASS", "FAIL", "SKIPPED", "ABORTED")}
        md = [f"# F7.3 fixes live check {self.run_id} — summary", "",
              f"- Verdict: **{self.verdict}**",
              f"- Residue ({pre}.1–{pre}.3): **{'EMPTY' if residue else 'NOT PROVEN — run cleanup --list fixes --run-id'}**"
              f"; orders ({pre}.4): {self.no_order}",
              f"- Steps: {verdicts}",
              f"- Run calls: {totals['calls']} (mutations {totals['mutations']}, queries {totals['queries']}); "
              f"POSTs {totals['posts']} (transport re-sends {totals['resends']}); cost requested "
              f"{totals['cost_requested']:.0f}, actual {totals['cost_actual']:.0f}; throttle floor "
              f"{totals['throttle_available_min']}",
              f"- Ids: {json.dumps(dict(self.ids))}", "", "## Answers (C1–C5)", ""]
        md += [f"- **{key}** — {text}" for key, text in texts.items()]
        md += ["", "## Steps", ""]
        md += self._steps_md(by_seq)
        md += ["", "## W / R per step", ""]
        md += [f"- {name}: W {c['W']}, R {c['R']}" for name, c in counts.items() if c["W"] or c["R"]]
        md += ["", f"## {pre} reads", ""]
        md += [f"- {name}: " + "; ".join(f"{c['label']} {c['read']} ({'ok' if c['ok'] else 'NOT empty'})"
                                         for c in checks) for name, checks in s8.items()]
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


def run_fixes_cleanup(**kwargs: Any) -> Dict[str, Any]:
    """``python -m f73_live cleanup --list fixes --run-id <RUN_ID>``: list §6's clean-up with list 2's
    guard policy and its S8 residue proof."""
    return run_cleanup(policy=FIXES, residue_prefix=RESIDUE_PREFIX, **kwargs)
