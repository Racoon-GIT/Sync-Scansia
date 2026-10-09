"""The run's documents: a body leaves only if its ``query`` is byte-identical to one
of these (brief, addition 2). Its operation type and root fields are read off the
text by :func:`operation` — never off ``transport.is_mutation``, which a comment
in front of ``mutation`` would fool (brief, addition 1).

F7's documents are imported from the pinned modules (contract.CODE_PINS), never copied (list §1:
D1–D20 minus D5 / D7, which F7 never sends and §5 never names). The test-only
ones are defined here, once each.
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Dict, List, Tuple

from backend.services import resolvers
from backend.shopify import ops
from backend.shopify.transport import is_mutation, request_body

# -- test-only documents ---------------------------------------------------------------------

# S1.1 — list §3, the text as written there.
PRODUCT_SET = """
mutation($input: ProductSetInput!) {
  productSet(synchronous: true, input: $input) {
    product { id title handle status vendor productType
      variants(first: 5) { nodes { id title sku inventoryItem { id tracked } } } }
    userErrors { field message code }
  }
}"""

# S1.4, and "S1.4's read" at S2.10 / S2.11 (list §5).
PUBLICATION_READ = """
query($id: ID!, $publicationId: ID!) {
  product(id: $id) {
    status
    publishedOnPublication(publicationId: $publicationId)
    resourcePublicationsCount { count }
  }
}"""

# S2.11 — publishableUnpublish(id: B, input: [{publicationId: OS}]).
UNPUBLISH = """
mutation($id: ID!, $input: [PublicationInput!]!) {
  publishableUnpublish(id: $id, input: $input) {
    userErrors { field message }
  }
}"""

# T2's control read (list §2): a COPY of `_GET_INVENTORY_LEVEL_ID`,
# `git show fdfaf2f:backend/shopify/ops.py` lines 527-532 — absent at 619e6ae, so it
# cannot be imported. Pinned byte for byte by tests/test_f73_live_documents.py.
LEVEL_WITHOUT_INACTIVE = """
query($id: ID!, $loc: ID!) {
  inventoryItem(id: $id) {
    inventoryLevel(locationId: $loc) { id }
  }
}"""
LEVEL_WITHOUT_INACTIVE_SOURCE = ("fdfaf2f", "backend/shopify/ops.py", "_GET_INVENTORY_LEVEL_ID")

# list §6 step 1 (first: 10) and S4.2 (first: 5).
VARIANTS_BY_SKU = """
query($first: Int!, $query: String!) {
  productVariants(first: $first, query: $query) {
    nodes { product { id } }
  }
}"""

# list §6 step 1 (first: 10) and S4.3 (first: 5).
PRODUCTS_BY_TITLE = """
query($first: Int!, $query: String!) {
  products(first: $first, query: $query) {
    nodes { id title }
  }
}"""

# list §6 step 2: the marker check before a clean-up delete, and the clean-up's by-id
# null read. `id` added: the guard allows a delete only of an id read in an answer of
# this process. `pageInfo` added: with more than five variants "every variant's SKU"
# cannot be read, and the check fails.
MARKER_READ = """
query($id: ID!) {
  product(id: $id) {
    id
    title
    vendor
    variants(first: 5) {
      pageInfo { hasNextPage }
      nodes { sku }
    }
  }
}"""

# S4.4 — no order, no fulfilment.
ORDERS_BY_SKU = """
query($first: Int!, $query: String!) {
  orders(first: $first, query: $query) {
    nodes { id }
  }
}"""

# -- list 2's test-only documents (docs/f7.3-fixes-live-check.md §2) -------------------------------
# Each is pinned byte for byte by tests/test_f73_fixes_documents.py: JOB and MEDIA_STATUS against
# the list's own fenced text, ACTIVATE_OLD against `git show 619e6ae:backend/shopify/ops.py`.

# T.job — C1's poll of D1's image job (S2.2).
JOB = "query($id: ID!) { job(id: $id) { id done } }"

# T.mediaStatus — C1: media processing state (D6 selects no status) (S1.3, S2.3).
MEDIA_STATUS = "query($id: ID!) { product(id: $id) { media(first: 10) { nodes { id status mediaContentType } } } }"

# T.activateOld — C4 (S5.1): a COPY of `ops._INVENTORY_ACTIVATE` at 619e6ae — `available` AND
# `onHand` — absent from the fix branch (its D10 sends `available` only), so it cannot be imported.
ACTIVATE_OLD = """
mutation($inventoryItemId: ID!, $locationId: ID!, $available: Int, $onHand: Int, $idempotencyKey: String!) {
  inventoryActivate(
    inventoryItemId: $inventoryItemId
    locationId: $locationId
    available: $available
    onHand: $onHand
  ) @idempotent(key: $idempotencyKey) {
    inventoryLevel { id isActive }
    userErrors { field message }
  }
}"""
ACTIVATE_OLD_SOURCE = ("619e6ae", "backend/shopify/ops.py", "_INVENTORY_ACTIVATE")


def activate_old_request(inventory_item_gid: str, location_gid: str, idempotency_key: str) -> str:
    """The body 619e6ae's ``ops.activate_request`` built (variables ``{inventoryItemId, locationId,
    available: 0, onHand: 0, idempotencyKey}``, in that order) for :data:`ACTIVATE_OLD` — C4's probe:
    the old body on an ABSENT level (the store refused it on an active one, R053)."""
    return request_body(ACTIVATE_OLD, {
        "inventoryItemId": inventory_item_gid,
        "locationId": location_gid,
        "available": 0,
        "onHand": 0,
        "idempotencyKey": idempotency_key,
    })


# -- the operation, read off the text -------------------------------------------------------

_TOKEN = re.compile(r'''
    (?P<ignored>[\s,﻿]+|\#[^\n\r]*)
  | (?P<spread>\.\.\.)
  | (?P<punct>[!$&()\[\]{}:=@|])
  | (?P<block>"""(?:\\"""|[^"]|"(?!""))*""")
  | (?P<string>"(?:\\.|[^"\\\n\r])*")
  | (?P<name>[_A-Za-z][_0-9A-Za-z]*)
  | (?P<number>-?[0-9][0-9A-Za-z.+\-]*)
''', re.VERBOSE)
_NAME = re.compile(r"[_A-Za-z][_0-9A-Za-z]*\Z")


def _tokens(text: str) -> List[str]:
    out: List[str] = []
    i = 0
    while i < len(text):
        m = _TOKEN.match(text, i)
        if m is None:
            raise ValueError(f"unexpected character at {i}")
        kind = m.lastgroup
        if kind != "ignored":
            out.append('"' if kind in ("block", "string") else m.group())
        i = m.end()
    return out


def _skip(toks: List[str], i: int, open_: str, close: str) -> int:
    """Index after the bracket matching ``toks[i]``."""
    depth = 0
    while i < len(toks):
        if toks[i] == open_:
            depth += 1
        elif toks[i] == close:
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    raise ValueError(f"unbalanced {open_}")


def _directives(toks: List[str], i: int) -> int:
    while i < len(toks) and toks[i] == "@":
        i += 2
        if i < len(toks) and toks[i] == "(":
            i = _skip(toks, i, "(", ")")
    return i


def operation(text: str) -> Tuple[str, Tuple[str, ...]]:
    """``(operation type, root field names)`` of a single-operation document.

    Comments and whitespace are skipped as GraphQL skips them, so ``# x\\nmutation``
    is a mutation here though ``is_mutation`` calls it a query. Fragments, several
    definitions or anything unparsed raise ``ValueError``."""
    toks = _tokens(text)
    if not toks:
        raise ValueError("empty document")
    i = 0
    if toks[0] == "{":
        op = "query"
    elif toks[0] in ("query", "mutation", "subscription"):
        op = toks[0]
        i = 1
        if i < len(toks) and _NAME.match(toks[i]):
            i += 1
        if i < len(toks) and toks[i] == "(":
            i = _skip(toks, i, "(", ")")
        i = _directives(toks, i)
    else:
        raise ValueError(f"not an operation: {toks[0]!r}")
    if i >= len(toks) or toks[i] != "{":
        raise ValueError("no selection set")
    roots: List[str] = []
    i += 1
    while i < len(toks) and toks[i] != "}":
        if not _NAME.match(toks[i]):
            raise ValueError(f"unexpected root token {toks[i]!r}")
        if i + 2 < len(toks) and toks[i + 1] == ":":
            i += 2  # an alias: the field is the next name
            if not _NAME.match(toks[i]):
                raise ValueError("bad alias")
        roots.append(toks[i])
        i += 1
        if i < len(toks) and toks[i] == "(":
            i = _skip(toks, i, "(", ")")
        i = _directives(toks, i)
        if i < len(toks) and toks[i] == "{":
            i = _skip(toks, i, "{", "}")
    if i >= len(toks):
        raise ValueError("unbalanced selection set")
    if i + 1 != len(toks):
        raise ValueError("more than one definition")
    if not roots:
        raise ValueError("empty selection set")
    return op, tuple(roots)


def describe(query: object) -> str:
    """A refusal's account of a document that is not the run's: its type and roots
    as read off the text, and a hash (the text itself goes to the refused file)."""
    if not isinstance(query, str):
        return f"query is {type(query).__name__}, not a string"
    digest = hashlib.sha256(query.encode("utf-8")).hexdigest()[:12]
    try:
        op, roots = operation(query)
        return f"{op} {','.join(roots)}; sha256 {digest}"
    except ValueError as exc:
        return f"unparsed ({exc}); sha256 {digest}"


# -- the registry ------------------------------------------------------------------------------

@dataclass(frozen=True)
class Doc:
    name: str
    text: str
    op: str
    roots: Tuple[str, ...]
    source: str


_F7 = (
    ("D1", ops._PRODUCT_DUPLICATE, "ops._PRODUCT_DUPLICATE"),
    ("D2", ops._GET_PRODUCT_VARIANTS, "ops._GET_PRODUCT_VARIANTS"),
    ("D3", ops._PRODUCT_VARIANTS_BULK_UPDATE, "ops._PRODUCT_VARIANTS_BULK_UPDATE"),
    ("D4", ops._GET_PRODUCT_METAFIELDS, "ops._GET_PRODUCT_METAFIELDS"),
    ("D6", ops._GET_PRODUCT_MEDIA, "ops._GET_PRODUCT_MEDIA"),
    ("D8", ops._GET_LOCATIONS, "ops._GET_LOCATIONS"),
    ("D9", ops._INVENTORY_ADJUST, "ops._INVENTORY_ADJUST"),
    ("D10", ops._INVENTORY_ACTIVATE, "ops._INVENTORY_ACTIVATE"),
    ("D11", ops._INVENTORY_DEACTIVATE, "ops._INVENTORY_DEACTIVATE"),
    ("D12", ops._READ_LEVEL, "ops._READ_LEVEL"),
    ("D13", ops._READ_VARIANT_INVENTORY, "ops._READ_VARIANT_INVENTORY"),
    ("D14", ops._PRODUCT_DELETE, "ops._PRODUCT_DELETE"),
    ("D15", ops._GET_PUBLICATIONS, "ops._GET_PUBLICATIONS"),
    ("D16", ops._PRODUCT_PUBLISH, "ops._PRODUCT_PUBLISH"),
    ("D17", ops._PRODUCT_UPDATE_STATUS, "ops._PRODUCT_UPDATE_STATUS"),
    ("D18", ops._ENUMERATE_COLLECTION_PRODUCTS, "ops._ENUMERATE_COLLECTION_PRODUCTS"),
    ("D19", ops._GET_PRODUCT_CORE, "ops._GET_PRODUCT_CORE"),
    ("D20", resolvers._CANDIDATE_QUERY, "resolvers._CANDIDATE_QUERY"),
)
_TEST_ONLY = (
    ("T.productSet", PRODUCT_SET),
    ("T.publication", PUBLICATION_READ),
    ("T.unpublish", UNPUBLISH),
    ("T.levelNoInactive", LEVEL_WITHOUT_INACTIVE),
    ("T.variantsBySku", VARIANTS_BY_SKU),
    ("T.productsByTitle", PRODUCTS_BY_TITLE),
    ("T.markerRead", MARKER_READ),
    ("T.ordersBySku", ORDERS_BY_SKU),
    ("T.job", JOB),
    ("T.mediaStatus", MEDIA_STATUS),
    ("T.activateOld", ACTIVATE_OLD),
)


def _build() -> Dict[str, Doc]:
    out: Dict[str, Doc] = {}
    entries = [(n, t, f"backend: {s}") for n, t, s in _F7] + [(n, t, "f73_live.documents") for n, t in _TEST_ONLY]
    for name, text, source in entries:
        op, roots = operation(text)
        if op not in ("query", "mutation"):
            raise RuntimeError(f"{name}: {op} is not sent by the run")
        if op == "mutation" and len(roots) != 1:
            raise RuntimeError(f"{name}: a mutation must have one root field")
        # The transport routes by `is_mutation`: every mutation the run may send takes
        # the never-blind `send_body` path, never `_query`'s retry loop.
        if is_mutation(text) != (op == "mutation"):
            raise RuntimeError(f"{name}: the transport would route it as the wrong operation")
        if text in out:
            raise RuntimeError(f"{name}: the same text as {out[text].name}")
        out[text] = Doc(name, text, op, roots, source)
    return out


DOCUMENTS: Dict[str, Doc] = _build()
BY_NAME: Dict[str, Doc] = {d.name: d for d in DOCUMENTS.values()}
