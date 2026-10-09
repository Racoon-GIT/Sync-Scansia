"""The F7.3 runner's offline store: a fake of the Admin API at the ``requests``
layer, under a REAL ``ShopifyTransport``.

:class:`FakeAdapter` is mounted on the transport's own ``requests.Session``; the
guard (``f73_live.guard``) wraps the session's ``post`` and adapters on top of it,
so a body reaches :attr:`LiveFakeShop.received` only after the guard approved it
and ``requests`` built it. The fake refuses any other URL, a body without the
token in the header, a token in the body, and any document that is not the
run's. :func:`no_network` (autouse in the f73 test modules) makes the real
``HTTPAdapter.send`` raise, so an un-faked request fails the test.

:class:`LiveFakeShop` extends ``tests/fake_shop.FakeShop`` (the engine tests'
fake: inventory levels, idempotency, products) with the run's test-only documents,
the real Promo / Online Store ids, a search index that lags, and switches for the
answers the list leaves open (T3d's CONCURRENT, T4, T5, the activation's units).
"""
from __future__ import annotations

import copy
import itertools
import json
import threading
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import requests
from requests.adapters import BaseAdapter
from requests.structures import CaseInsensitiveDict

from backend.shopify.transport import ShopifyTransport
from f73_live import contract
from f73_live.documents import DOCUMENTS
from f73_live.runner import Run, run_cleanup
from tests.fake_shop import FakeShop, Level, Product, Variant

TOKEN = "shpat_F73_SENTINEL_TOKEN_never_logged_0123456789"  # synthetic sentinel, not a credential — guard-secrets: allow
NOW = datetime(2026, 10, 9, 12, 0, tzinfo=timezone.utc)   # 14:00 Europe/Rome
RUN_ID = "202610091200"
P = contract.PROMO
OS = contract.ONLINE_STORE
MAG = "gid://shopify/Location/61184900001"
ABB = "gid://shopify/Location/61184900002"
ULTIMI_ARRIVI = "gid://shopify/Collection/77690241136"
SHOP_CHANNEL = "gid://shopify/Publication/24094048001"


class _TopLevel(Exception):
    def __init__(self, code: str, field: str) -> None:
        super().__init__(code)
        self.code, self.field = code, field


@dataclass
class Received:
    name: str
    op: str
    root: str
    variables: Dict[str, Any]
    body: bytes
    tag: int


class FakeClock:
    def __init__(self, t: float = 10_000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


class LiveFakeShop(FakeShop):
    def __init__(self) -> None:
        super().__init__()
        self.lock = threading.RLock()
        self.locations = {P: "Promo", MAG: "Magazzino", ABB: "Abbigliamento"}
        self.publication_list = [(OS, "Online Store"), (SHOP_CHANNEL, "Shop")]
        self.meta: Dict[str, Dict[str, Any]] = {}
        self.received: List[Received] = []
        self.version: Optional[str] = contract.API_VERSION
        self.searches = 0
        self.index_lag = 0          # a new product shows in searches after this many more searches
        self.delete_lag = 0         # a deleted product keeps showing for this many more searches
        self.visible_from: Dict[str, int] = {}
        self.ghosts: Dict[str, Tuple[Product, Dict[str, Any], int]] = {}
        self.key_policy: Dict[str, str] = {}
        self.key_hits: Counter = Counter()
        self.activate_keeps_units = False
        self.deactivate_refuses = False
        self.refuse_last_level = False      # True: the store's answer to an item's last active level (R061)
        self.lose_after: Set[str] = set()   # doc names: applied, then the answer is lost (once each)
        self.answer_429: Counter = Counter()  # doc name → how many 429s it answers next, nothing applied
        self.orders: List[str] = []
        self.violations: List[str] = []
        self.delete_refuses: Set[str] = set()   # product gids whose productDelete answers a userError
        self.delete_noop: Set[str] = set()      # product gids whose productDelete answers success, deleting nothing
        self.productset_vendor: Optional[str] = None   # the vendor productSet's answer reads (None: the input's)
        for i in range(3):
            p = self.product(f"Scarpa Outlet {i}", status="ACTIVE" if i else "DRAFT", outlet=True, sku=f"REAL{i}",
                             gid=f"gid://shopify/Product/90000000{i}")
            self.meta[p.gid] = {"vendor": "Nike", "productType": "Sneakers", "collections": [], "publications": set(),
                                "media": ["https://cdn.example/x.jpg"]}

    # -- test helpers ----------------------------------------------------------------------------------
    def names(self) -> List[str]:  # type: ignore[override]
        return [r.name for r in self.received]

    def mutations(self) -> List[Received]:
        return [r for r in self.received if r.op == "mutation"]

    def marker_products(self) -> List[str]:
        return [g for g, p in self.products.items() if p.title.startswith("ZZ-F73-LIVETEST")]

    def add_collection(self, gid: str, collection: str = ULTIMI_ARRIVI, handle: str = "ultimi-arrivi") -> None:
        self.meta[gid]["collections"].append({"id": collection, "title": handle, "handle": handle})

    def add_level(self, item: str, location: str = MAG, available: int = 0) -> None:
        self.levels[(item, location)] = Level(self._id("InventoryLevel"), True, available, 0, available)

    def impostor(self, title: str, vendor: str, skus: Tuple[str, ...]) -> str:
        """A product the clean-up's searches find, failing (or passing) the marker."""
        gid = self._id("Product")
        variants = [Variant(self._id("ProductVariant"), s, f"X{i}", self._id("InventoryItem")) for i, s in enumerate(skus)]
        self.products[gid] = Product(gid, title, "DRAFT", variants)
        self.meta[gid] = {"vendor": vendor, "productType": "X", "collections": [], "publications": set(), "media": []}
        self.visible_from[gid] = 0
        return gid

    # -- the HTTP answer --------------------------------------------------------------------------------
    def answer(self, name: str, variables: Dict[str, Any], body: bytes) -> Tuple[Any, Dict[str, Any], Dict[str, str]]:
        headers = {"Content-Type": "application/json", "X-Request-Id": f"req-{len(self.received)}"}
        if self.version is not None:
            headers["X-Shopify-API-Version"] = self.version
        if self.answer_429[name] > 0:
            self.answer_429[name] -= 1
            return 429, {"errors": "Throttled"}, {**headers, "Retry-After": "1"}
        try:
            data = getattr(self, "_h_" + name.replace(".", "_"))(variables, body.decode("utf-8"))
        except _TopLevel as top:   # a top-level error: data null, the code in errors[].extensions
            return 200, {"errors": [{"message": top.code, "extensions": {"code": top.code}}],
                         "data": {top.field: None}}, headers
        cost = {"requestedQueryCost": 10, "actualQueryCost": 10,
                "throttleStatus": {"maximumAvailable": 2000.0, "currentlyAvailable": 1990.0, "restoreRate": 100.0}}
        if name in self.lose_after:
            self.lose_after.discard(name)
            return "lose", {}, headers
        return 200, {"data": data, "extensions": {"cost": cost}}, headers

    # -- idempotency, as the 2026-10 docs state it -------------------------------------------------------
    def _keyed(self, key: str, body: Optional[str], fn: Callable[[], Dict[str, Any]], field: str) -> Dict[str, Any]:
        self.key_hits[key] += 1
        if self.key_policy.get(key) == "concurrent_toplevel" and self.key_hits[key] == 2:
            raise _TopLevel("IDEMPOTENCY_CONCURRENT_REQUEST", field)
        if self.key_policy.get(key) == "concurrent_second" and self.key_hits[key] == 2:
            return {field: {"userErrors": [{"field": None, "message": "in progress",
                                            "code": "IDEMPOTENCY_CONCURRENT_REQUEST"}]}}
        if key in self.keys:
            fingerprint, answer = self.keys[key]
            if fingerprint != (body or ""):
                return {field: {"userErrors": [{"field": None, "message": "mismatch",
                                                "code": "IDEMPOTENCY_KEY_PARAMETER_MISMATCH"}]}}
            if (answer.get(field) or {}).get("userErrors"):
                return {field: {"userErrors": [{"field": None, "message": "previous attempt failed",
                                                "code": "IDEMPOTENCY_PREVIOUS_ATTEMPT_FAILED"}]}}
            return copy.deepcopy(answer)
        answer = fn()
        self.keys[key] = (body or "", copy.deepcopy(answer))
        return answer

    # -- search index -------------------------------------------------------------------------------------
    def _searchable(self) -> List[Tuple[Product, Dict[str, Any]]]:
        self.searches += 1
        out = [(p, self.meta.get(g, {})) for g, p in self.products.items()
               if self.visible_from.get(g, 0) <= self.searches]
        out += [(p, m) for g, (p, m, until) in self.ghosts.items() if self.searches <= until]
        return out

    # -- F7's documents -------------------------------------------------------------------------------------
    def _h_D1(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        out = self._duplicate(v, body)
        gid = out["productDuplicate"]["newProduct"]["id"]
        src = self.meta[v["productId"]]
        self.meta[gid] = {"vendor": src["vendor"], "productType": src["productType"], "collections": [],
                          "publications": set(), "media": []}
        p = self.products[gid]
        p.handle = f"{self.products[v['productId']].handle}-1"
        self.visible_from[gid] = self.searches + 1 + self.index_lag
        out["productDuplicate"]["newProduct"].update({"handle": p.handle, "status": p.status})
        return out

    def _h_D2(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        out = self._variants(v, body)
        for e in (out.get("node") or {}).get("variants", {}).get("edges", []):
            e["node"]["selectedOptions"] = [{"name": "Taglia", "value": e["node"]["title"]}]
        return out

    def _h_D3(self, v, body):
        return self._bulk(v, body)

    def _h_D4(self, v, body):
        return self._metafields(v, body)

    def _h_D6(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        if v["id"] not in self.products:
            return {"product": None}
        return {"product": {"media": {"nodes": [{"id": f"gid://shopify/MediaImage/{i}", "alt": "",
                                                  "image": {"url": u}} for i, u in enumerate(self.meta[v["id"]]["media"])]}}}

    def _h_D8(self, v, body):
        return self._locations(v, body)

    def _h_D9(self, v, body):
        return self._adjust(v, body)

    def _h_D10(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        if not self.activate_keeps_units:
            return self._activate(v, body)

        def run() -> Dict[str, Any]:
            lvl = self.levels[(v["inventoryItemId"], v["locationId"])]
            lvl.active = True
            return {"inventoryActivate": {"inventoryLevel": {"id": lvl.id, "isActive": True}, "userErrors": []}}

        return self._keyed(v["idempotencyKey"], body, run, "inventoryActivate")

    def _h_D11(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        if self.deactivate_refuses:
            return {"inventoryDeactivate": {"userErrors": [{"field": None, "message":
                    "The product couldn't be unstocked from Promo because it is the only location"}]}}
        if not self.refuse_last_level:
            # List 1's offline model, written before run 202610091404 (R061): an item's last
            # active level can be deactivated. The merged base fake now refuses it (the store's
            # real answer), so list 1's tests keep their accepted-path coverage (S3.9-S3.11)
            # through this switch; `refuse_last_level = True` is the store's answer.
            for lvl in self.levels.values():
                if lvl.id == v["inventoryLevelId"]:
                    lvl.active = False
                    return {"inventoryDeactivate": {"userErrors": []}}
        return self._deactivate(v, body)

    def _h_D12(self, v, body):
        return self._read_level(v, body)

    def _h_D13(self, v, body):
        return self._read_inventory(v, body)

    def _h_D14(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        gid = v["input"]["id"]
        if gid in self.delete_noop and gid in self.products:
            return {"productDelete": {"deletedProductId": gid, "userErrors": []}}
        if gid in self.delete_refuses:
            return {"productDelete": {"deletedProductId": None, "userErrors": [{"field": ["id"], "message": "busy"}]}}
        p = self.products.get(gid)
        out = self._delete(v, body)
        if p is not None:
            self.ghosts[gid] = (p, self.meta.get(gid, {}), self.searches + self.delete_lag)
        return out

    def _h_D15(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        return {"publications": {"nodes": [{"id": g, "name": n} for g, n in self.publication_list]}}

    def _h_D16(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        pubs = self.meta[v["id"]]["publications"]
        pubs.update(x["publicationId"] for x in v["input"])
        return {"publishablePublish": {"publishable": {"publishedOnPublication": v["publicationId"] in pubs,
                                                       "resourcePublicationsCount": {"count": len(pubs)}},
                                       "userErrors": []}}

    def _h_D17(self, v, body):
        return self._status(v, body)

    def _h_D18(self, v, body):
        return self._enumerate(v, body)

    def _h_D19(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        out = self._core(v, body)
        if out["product"] is not None:
            extra = [{**c, "sources": [{"__typename": "CollectionConditionsSource",
                                        "inclusion": {"conditions": [{"__typename": "C"}]}}]}
                     for c in self.meta.get(v["id"], {}).get("collections", [])]
            out["product"]["collections"]["nodes"].extend(extra)
        return out

    def _h_D20(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        sku = v["q"][len("sku:"):]
        edges = []
        for p, _ in self._searchable():
            if any((x.sku or "") == sku for x in p.variants):
                edges.append({"node": {"id": p.gid, "title": p.title, "handle": p.handle, "status": p.status,
                                       "inCollection": p.outlet_member,
                                       "variants": {"edges": [{"node": {"id": x.id, "sku": x.sku}} for x in p.variants]}}})
        return {"products": {"edges": edges, "pageInfo": {"hasNextPage": False}}}

    # -- the test-only documents -----------------------------------------------------------------------------
    def _h_T_productSet(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        inp = v["input"]
        gid = self._id("Product")
        variants = []
        for row in inp["variants"]:
            item = self._id("InventoryItem")
            var = Variant(self._id("ProductVariant"), row["sku"], row["optionValues"][0]["name"], item,
                          policy=row["inventoryPolicy"], tracked=row["inventoryItem"]["tracked"], price=row["price"])
            variants.append(var)
            for q in row["inventoryQuantities"]:
                self.levels[(item, q["locationId"])] = Level(self._id("InventoryLevel"), True, q["quantity"], 0, q["quantity"])
        self.products[gid] = Product(gid, inp["title"], inp["status"], variants, outlet_member=False, handle=inp["handle"])
        vendor = self.productset_vendor or inp["vendor"]
        self.meta[gid] = {"vendor": vendor, "productType": inp["productType"], "collections": [],
                          "publications": set(), "media": []}
        self.visible_from[gid] = self.searches + 1 + self.index_lag
        return {"productSet": {"product": {
            "id": gid, "title": inp["title"], "handle": inp["handle"], "status": inp["status"],
            "vendor": vendor, "productType": inp["productType"],
            "variants": {"nodes": [{"id": x.id, "title": x.title, "sku": x.sku,
                                    "inventoryItem": {"id": x.item, "tracked": x.tracked}} for x in variants]}},
            "userErrors": []}}

    def _h_T_publication(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        p = self.products.get(v["id"])
        if p is None:
            return {"product": None}
        pubs = self.meta[p.gid]["publications"]
        return {"product": {"status": p.status, "publishedOnPublication": v["publicationId"] in pubs,
                            "resourcePublicationsCount": {"count": len(pubs)}}}

    def _h_T_unpublish(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        self.meta[v["id"]]["publications"].difference_update(x["publicationId"] for x in v["input"])
        return {"publishableUnpublish": {"userErrors": []}}

    def _h_T_levelNoInactive(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        if not any(x.item == v["id"] for p in self.products.values() for x in p.variants):
            return {"inventoryItem": None}
        lvl = self.levels.get((v["id"], v["loc"]))
        return {"inventoryItem": {"inventoryLevel": {"id": lvl.id} if lvl is not None and lvl.active else None}}

    def _h_T_variantsBySku(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        sku = v["query"][len("sku:"):]
        nodes = [{"product": {"id": p.gid}} for p, _ in self._searchable() for x in p.variants if x.sku == sku]
        return {"productVariants": {"nodes": nodes[: v["first"]]}}

    def _h_T_productsByTitle(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        prefix = v["query"][len("title:"):].rstrip("*")
        nodes = [{"id": p.gid, "title": p.title} for p, _ in self._searchable() if p.title.startswith(prefix)]
        return {"products": {"nodes": nodes[: v["first"]]}}

    def _h_T_markerRead(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        p = self.products.get(v["id"])
        if p is None:
            return {"product": None}
        selects_id = "product(id: $id) {\n    id\n" in json.loads(body)["query"]   # answer what is selected
        return {"product": {**({"id": p.gid} if selects_id else {}), "title": p.title,
                            "vendor": self.meta.get(p.gid, {}).get("vendor"),
                            "variants": {"pageInfo": {"hasNextPage": len(p.variants) > 5},
                                         "nodes": [{"sku": x.sku} for x in p.variants[:5]]}}}

    def _h_T_ordersBySku(self, v: Dict[str, Any], body: str) -> Dict[str, Any]:
        return {"orders": {"nodes": [{"id": o} for o in self.orders]}}


class FakeAdapter(BaseAdapter):
    def __init__(self, shop: LiveFakeShop, *, tag: int, token: str = TOKEN, url: str = contract.GRAPHQL_URL) -> None:
        super().__init__()
        self.shop, self.tag, self.token, self.url = shop, tag, token, url

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):  # noqa: D401
        body = request.body if isinstance(request.body, bytes) else (request.body or "").encode("utf-8")
        problem = None
        if request.url != self.url or request.method != "POST":
            problem = f"un-faked HTTP: {request.method} {request.url}"
        elif request.headers.get("X-Shopify-Access-Token") != self.token:
            problem = "the token is not in the session header"
        elif self.token.encode() in body:
            problem = "the token is in a request body"
        doc = json.loads(body) if problem is None else {}
        spec = DOCUMENTS.get(doc.get("query")) if problem is None else None
        if problem is None and spec is None:
            problem = "a document that is not the run's reached the fake"
        if problem is not None:
            self.shop.violations.append(problem)   # a recorder: the runner swallows what it raises
            raise AssertionError(problem)
        with self.shop.lock:
            self.shop.received.append(Received(spec.name, spec.op, spec.roots[0], doc["variables"], body, self.tag))
            status, payload, headers = self.shop.answer(spec.name, doc["variables"], body)
        if status == "lose":
            raise requests.exceptions.ConnectionError("simulated: the answer was lost after the store applied it")
        resp = requests.Response()
        resp.status_code = status
        resp.headers = CaseInsensitiveDict(headers)
        resp._content = json.dumps(payload).encode("utf-8")
        resp.encoding = "utf-8"
        resp.url = request.url
        resp.request = request
        resp.reason = "OK" if status == 200 else "Too Many Requests"
        return resp

    def close(self) -> None:
        pass


def no_network(monkeypatch) -> List[str]:
    """Make the real adapter refuse; the returned list records every attempt (the
    runner swallows what the refusal raises, so a test asserts on the list)."""
    attempts: List[str] = []

    def refuse(self, request, *args, **kwargs):
        attempts.append(f"{request.method} {request.url}")
        raise AssertionError(f"real network: {request.method} {request.url}")

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", refuse)
    return attempts


def make_factory(shop: LiveFakeShop, token: str = TOKEN) -> Callable[[Any], ShopifyTransport]:
    tags = itertools.count(1)

    def factory(config: Any) -> ShopifyTransport:
        t = ShopifyTransport(config=config)   # the real transport; only its requests layer is faked
        t.min_interval = 0.0
        t.sess.mount("https://", FakeAdapter(shop, tag=next(tags), token=token))
        return t

    return factory


def fake_keys() -> Dict[str, str]:
    return {name: f"key-{name}" for name in contract.KEY_NAMES}


def run_fake(tmp_path: Path, shop: Optional[LiveFakeShop] = None, *, hooks=None, clock: Optional[FakeClock] = None,
             concurrent: Optional[Dict[str, str]] = None) -> Tuple[Run, LiveFakeShop, int, List[str], List[float]]:
    """One run against the fake. Default: CONCURRENT at T3d's first attempt."""
    shop = shop or LiveFakeShop()
    shop.key_policy.update(concurrent if concurrent is not None else {"key-K2": "concurrent_second"})
    keys = fake_keys()
    lines: List[str] = []
    sleeps: List[float] = []
    run = Run(token=TOKEN, log_root=tmp_path, transport_factory=make_factory(shop), clock=clock or FakeClock(),
              sleep=sleeps.append, now_utc=lambda: NOW, new_key=lambda name: keys[name], hooks=hooks,
              out=lines.append)
    code = run.execute()
    return run, shop, code, lines, sleeps


def cleanup_fake(tmp_path: Path, shop: LiveFakeShop, run_id: str = RUN_ID, hooks=None) -> Tuple[Dict[str, Any], List[float]]:
    sleeps: List[float] = []
    res = run_cleanup(run_id=run_id, token=TOKEN, log_root=tmp_path, transport_factory=make_factory(shop),
                      clock=FakeClock(), sleep=sleeps.append, hooks=hooks, out=lambda s: None)
    return res, sleeps


def logical(run: Run, mode: str = "run") -> List[Tuple[str, str]]:
    return [(c.step, c.doc) for c in run.guard.calls if c.mode == mode and not c.resend]


def posted_bodies(run: Run, mode: Optional[str] = None) -> List[bytes]:
    """The bodies the guard approved and handed to requests (refused ones excluded)."""
    out = []
    for c in run.guard.calls:
        if c.outcome in ("refused:barrier", "exception:GuardRefusal") or (mode and c.mode != mode):
            continue
        out.append((run.log.dir / c.req_file).read_bytes())
    return out


def assert_stopped_and_clean(run: Run, shop: LiveFakeShop, code: int, attempts: List[str], step: str,
                             reason: str) -> Dict[str, Any]:
    """The stop happened at ``step`` for ``reason`` (a regex), the refused body never
    reached the fake, every body that did was one the guard approved, the clean-up
    deleted only marker-verified products and left none, and nothing un-faked ran."""
    import re

    assert run.verdict.startswith(f"ABORTED at {step}:"), run.verdict
    where = [r for r in run.guard.refusals if re.search(reason, r["reason"])]
    stops = where or ([{"reason": run.guard.aborted}] if run.guard.aborted and re.search(reason, run.guard.aborted)
                      else [])
    assert stops, (run.guard.refusals, run.guard.aborted)
    # Every body the fake received is one the guard approved and posted, as many times
    # as it posted it: a refused send (logged to its .refused.json, never a Call)
    # would be one reception too many — even when an approved send had the same bytes.
    received = [r.body for r in shop.received]
    assert sorted(received) == sorted(posted_bodies(run))
    for r in where:
        if "file" in r:
            assert (run.log.dir / r["file"]).is_file()
    for c in run.guard.calls:
        if c.mode == "cleanup" and c.op == "mutation":
            assert c.root == "productDelete"
            gid = json.loads((run.log.dir / c.req_file).read_bytes())["variables"]["input"]["id"]
            assert gid in run.guard.verified
    assert run.cleanup is not None and run.cleanup.result["residue_empty"] is True, run.cleanup and run.cleanup.result
    assert shop.marker_products() == []
    assert code == 2
    assert shop.violations == [] and attempts == []
    return stops[0]
