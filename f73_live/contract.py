"""The run's fixed values, each from ``docs/f7.3-live-tests.md`` @``18411fd`` (list 1,
cited as "list §n") or ``docs/f7.3-fixes-live-check.md`` (list 2, "list 2 §n"), or the
brief (cited as "brief"). Nothing here is read from the environment: the store, the
pin and the real ids the run may write with are the lists', checked live at S0 before
any write. Names with ``FIXES_`` / ``MEDIA_`` / ``JOB_`` / ``MAGAZZINO`` are list 2's.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Sequence

STORE = "racoon-lab.myshopify.com"                       # list §5
API_VERSION = "2026-10"                                  # list §5 "Version header"; backend.config's pin
GRAPHQL_URL = f"https://{STORE}/admin/api/{API_VERSION}/graphql.json"   # transport.py:92-94

PROMO = "gid://shopify/Location/61184966721"             # P, list notation (R3)
ONLINE_STORE = "gid://shopify/Publication/24094015600"   # OS, list notation (R2)
OUTLET = "gid://shopify/Collection/650952442188"         # ops.OUTLET_COLLECTION_GID (D18, S0.4)

# list 2 §3: M = Magazzino (the orchestrator's read, 2026-10-09 16:47:49Z, active), checked live
# by name at S0.1 like Promo. List 2 never writes a unit there: its levels hold 0 from creation to
# deletion, and the only writes at M are the two D11 of S3.3.
MAGAZZINO = "gid://shopify/Location/8251572336"

PROMO_NAME = "Promo"
MAGAZZINO_NAME = "Magazzino"
ONLINE_STORE_NAME = "Online Store"
TEST_VENDOR = "ZZ-F73-TEST"
TITLE_SEARCH = "title:ZZ-F73-LIVETEST*"                   # list §6 step 1, S4.3

# list §5 guard 3: abort to clean-up 15 minutes after S1.1.
RUN_DEADLINE_S = 15 * 60
# list §5 "Number of calls" + brief addition 4 (R6): 72–99 calls, 23–30 mutations.
# Logical calls (a transport re-send after 429 / THROTTLED is not a new call);
# POSTs bound the re-sends too. Each cap refuses the next send, never the past one.
MAX_RUN_CALLS = 99
MAX_RUN_MUTATIONS = 30
MAX_RUN_POSTS = 150
# The clean-up's own budget: 7 polls x 2 searches, <= 20 candidates read + deleted, S4.
MAX_CLEANUP_CALLS = 80
MAX_CLEANUP_MUTATIONS = 20
MAX_CLEANUP_POSTS = 120

# list 2 §5 "Number of calls": 63-125 calls, 17-19 mutations; the caps are 130 calls, 20
# mutations, 190 POSTs (the transport's re-sends); its clean-up keeps list 1's budget above.
FIXES_MAX_RUN_CALLS = 130
FIXES_MAX_RUN_MUTATIONS = 20
FIXES_MAX_RUN_POSTS = 190
# list 2 §5 S0.4: D6 on the ACTIVE outlet members in D18 order, until one has >= 2 image URLs — at most 3 reads.
OUTLET_D6_READS = 3
# list 2 §5 S1.3: T.mediaStatus "every 5 s, <= 60 s" (R 1-12); S2.2: T.job "every 3 s, <= 120 s" (R 1-40).
MEDIA_POLL_S = 5
MEDIA_POLL_FOR_S = 60
MEDIA_TRIES = MEDIA_POLL_FOR_S // MEDIA_POLL_S
JOB_POLL_S = 3
JOB_POLL_FOR_S = 120
JOB_TRIES = JOB_POLL_FOR_S // JOB_POLL_S

SEARCH_POLL_S = 5            # S2.12 / S4.1: "polled every 5 s, <= 6 tries"
SEARCH_TRIES = 6
CLEANUP_POLL_S = 10          # list §6 step 1: "poll both searches every 10 s for 60 s"
CLEANUP_POLL_FOR_S = 60
CONCURRENT_RESEND_S = 2.0    # T3d: F7's first back-off, ledger.CONCURRENT_BACKOFF_S[0] (ledger.py:93)
NIGHT_START = (2, 45)        # list §5 "Window": never 02:45-05:30 Europe/Rome
NIGHT_END = (5, 30)
NIGHT_LEAD_MIN = 20          # a run (<= 15 min) plus its clean-up started 20 min before 02:45 could reach it

# K1…K9 (list notation); T3d's attempts 2 and 3 need a new key each (list §2 T3d).
KEY_NAMES = ("K1", "K2", "K2.2", "K2.3", "K3", "K4", "K5", "K6", "K7", "K8", "K9")
# list 2 §5: K1…K9 logged at S0.5 before any write, and S6's two new keys: KB (the -1) and KC
# (the undo, only if S6.3 applied the re-send). KA is K9 (S6.1's key, whose stored body S6.3 re-sends).
FIXES_KEY_NAMES = ("K1", "K2", "K3", "K4", "K5", "K6", "K7", "K8", "K9", "KB", "KC")
FIXES_KEY_ALIASES = {"KA": "K9"}

# sha256 of the files whose documents and transport the run posts through, at the
# fix branch (fix/f7-create-order, bbc1cfb: `ops.activate_request` sends `available`
# only, D1 sends includeImages): the run refuses to start on any other bytes.
# Re-pinned from 619e6ae (what Render runs): of the four files only ops.py differs
# (its old pin was e1e6574e9cde…); resolvers.py, transport.py, config.py are the
# same bytes at both revisions.
CODE_PINS_REV = "bbc1cfb"
CODE_PINS = {
    "backend/shopify/ops.py": "b7422e560c6d29e1316753da1693f074ed4509493be0ae65d3ef65e51e46ec75",
    "backend/services/resolvers.py": "13716d98d4a2e115b317a1380cb416959b713758b14bbbd2e4922fdb96078fd5",
    "backend/shopify/transport.py": "dffc86669d6c0d1cd0d2538a643a7b9b7f0f5170d68048cc79f5ef2ae9e32aca",
    "backend/config.py": "f341ecbb2380d585ed89a6397896de644437d333788c3acba32a7502643f1ac3",
}


@dataclass(frozen=True)
class Marker:
    """The test product's marker (list §3): title prefix, SKU, handle, vendor/type."""

    run_id: str

    @property
    def prefix(self) -> str:
        return f"ZZ-F73-LIVETEST {self.run_id}"

    @property
    def title(self) -> str:
        return f"{self.prefix} (test tecnico, non vendibile)"

    @property
    def dup_title(self) -> str:
        return f"{self.prefix} DUP (test tecnico, non vendibile)"

    @property
    def sku(self) -> str:
        return f"ZZF73LT{self.run_id}"

    @property
    def handle(self) -> str:
        return f"zz-f73-livetest-{self.run_id.lower()}"

    @property
    def vendor(self) -> str:
        return TEST_VENDOR

    @property
    def product_type(self) -> str:
        return TEST_VENDOR

    def title_matches(self, title: Any) -> bool:
        """The clean-up's title check: the prefix, then the end or a space — a
        longer RUN_ID sharing the prefix is not this run's."""
        return isinstance(title, str) and (title == self.prefix or title.startswith(self.prefix + " "))


def _variants(marker: Marker, location: str) -> List[Dict[str, Any]]:
    return [
        {
            "optionValues": [{"optionName": "Taglia", "name": size}],
            "sku": marker.sku,
            "price": "30.00",
            "inventoryPolicy": "DENY",
            "inventoryItem": {"tracked": True},
            "inventoryQuantities": [{"locationId": location, "name": "available", "quantity": 0}],
        }
        for size in ("F73-1", "F73-2")
    ]


def _product_set(marker: Marker, location: str) -> Dict[str, Any]:
    return {
        "title": marker.title,
        "handle": marker.handle,
        "status": "DRAFT",
        "vendor": marker.vendor,
        "productType": marker.product_type,
        "tags": [],
        "productOptions": [{"name": "Taglia", "values": [{"name": "F73-1"}, {"name": "F73-2"}]}],
        "variants": _variants(marker, location),
    }


def product_set_input(marker: Marker, promo: str = PROMO) -> Dict[str, Any]:
    """S1.1's ``ProductSetInput`` (list §3), the one input ``productSet`` may carry."""
    return _product_set(marker, promo)


def product_set_input_fixes(marker: Marker, urls: Sequence[str], magazzino: str = MAGAZZINO) -> Dict[str, Any]:
    """List 2's S1.1 input (list 2 §3): list 1's, with each variant's ``inventoryQuantities`` at
    Magazzino only (quantity 0, no Promo level — the 927-of-932 shape) and ``files`` = X's first two
    image URLs, X being the first ACTIVE outlet member in D18's order with at least two (S0.4 reads at
    most :data:`OUTLET_D6_READS` of them; the store's own CDN: nothing uploaded from here, no
    third-party URL)."""
    inp = _product_set(marker, magazzino)
    inp["files"] = [{"originalSource": url, "contentType": "IMAGE", "alt": ""} for url in urls]
    return inp
