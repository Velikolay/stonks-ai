"""Tagged facts on dimensions, from each filing's own XBRL instance.

EDGAR's company facts (xbrl_facts.py) carry undimensioned facts only. A
filer tags much of its notes on dimensions, and some totals too: Amazon's
10-Qs from the third quarter of 2020 tag remaining performance obligations
only on ``RevenueRemainingPerformanceObligationExpectedTimingOfSatisfaction
StartDateAxis``, so its backlog was missing from the company facts. This
reads the filing's instance document instead (the ``_htm.xml`` EDGAR
extracts from an inline XBRL filing, else the filing's own ``.xml``
instance) and stores its numeric facts as filed, one document per filing
whose URL is the instance's. When the document is extracted, the
undimensioned facts are left to the company facts and two rules, from what
the filing declares, apply (``dimensioned``):

- A typed timing axis whose date is the day after the fact's own date, on
  an amount, means the whole amount from then on, which is the undimensioned total
  (the US GAAP taxonomy's way to tag remaining obligations), unless the
  instance tags that total of the concept at that date itself: then the
  axis marks a part (Uber's obligations due within twelve months, 52
  million of 126 at March 31, 2019). The whole's axis is dropped, and a
  fact with no other dimension is the line itself.
- Each other dimension stays on the fact, in its row label
  (``concept [axis=member, ...]``, axes in order), so a mapping that names
  a concept reads the undimensioned line only and one that names a member
  reads that member; the quote names the member it came from.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Optional

from lxml import etree

from filings.parsers.doc_tables import TableCell

from .edgar import SEC_ARCHIVES
from .xbrl_facts import cells_of, kept, unit_kind

logger = logging.getLogger(__name__)

TITLE = "Tagged facts by dimension"
#: The rules a stored instance was read by. A stored document of an older
#: version is read again from its URL and replaced where it then holds
#: every fact it held: version 2 keeps the cover page's share count
#: (``xbrl_facts.COVER_FACTS``), by class.
VERSION = 2

_XBRLI = "http://www.xbrl.org/2003/instance"
_XBRLDI = "http://xbrl.org/2006/xbrldi"
_XSI_NIL = "{http://www.w3.org/2001/XMLSchema-instance}nil"
#: Standard taxonomies by the start of their namespace, so a fact's prefix
#: does not depend on what one instance declared.
_STANDARD = (
    ("http://fasb.org/us-gaap/", "us-gaap"),
    ("http://fasb.org/srt/", "srt"),
    ("http://xbrl.sec.gov/dei/", "dei"),
    ("http://xbrl.sec.gov/country/", "country"),
    ("http://xbrl.sec.gov/currency/", "currency"),
    ("http://xbrl.sec.gov/exch/", "exch"),
    ("http://xbrl.sec.gov/stpr/", "stpr"),
    ("http://xbrl.sec.gov/ecd/", "ecd"),
    ("http://xbrl.ifrs.org/taxonomy/", "ifrs-full"),
)
#: A typed axis that dates when an amount is expected to be satisfied.
_TIMING_AXIS = "ExpectedTimingOfSatisfactionStartDateAxis"
_SKIP_FILES = ("_cal.xml", "_def.xml", "_lab.xml", "_pre.xml", "_ref.xml")


@dataclass
class FilingDimensions:
    """The numeric facts one filing's instance reported."""

    url: str
    accession: str
    form: str
    filed: date
    facts: list[dict[str, Any]] = field(default_factory=list)

    def to_bytes(self) -> bytes:
        """The stored document: stable for the same facts, whatever their order."""
        facts = sorted(
            self.facts,
            key=lambda f: (
                f["concept"],
                sorted(f.get("dims", {}).items()),
                f["unit"],
                f.get("start") or "",
                f["end"],
                str(f["val"]),
            ),
        )
        payload = {
            "source": "instance",
            "version": VERSION,
            "accession": self.accession,
            "form": self.form,
            "filed": self.filed.isoformat(),
            "facts": facts,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


def _prefix(namespace: str, declared: dict[str, str]) -> Optional[str]:
    for start, prefix in _STANDARD:
        if namespace.startswith(start):
            return prefix
    return declared.get(namespace)


def _qname(text: str, nsmap: dict[Optional[str], str], declared: dict[str, str]) -> str:
    """A QName as the filing wrote it, its prefix put on the standard one."""
    text = text.strip()
    if ":" not in text:
        return text
    prefix, local = text.split(":", 1)
    namespace = nsmap.get(prefix)
    canonical = _prefix(namespace, declared) if namespace else None
    return f"{canonical or prefix}:{local}"


def _measure(text: str) -> str:
    return text.strip().split(":")[-1]


def _unit(element: etree._Element) -> Optional[str]:
    """The unit as the company facts name it: USD, EUR/shares, shares, pure."""
    divide = element.find(f"{{{_XBRLI}}}divide")
    if divide is not None:
        num = divide.findtext(f"{{{_XBRLI}}}unitNumerator/{{{_XBRLI}}}measure")
        den = divide.findtext(f"{{{_XBRLI}}}unitDenominator/{{{_XBRLI}}}measure")
        if num is None or den is None:
            return None
        return f"{_measure(num)}/{_measure(den)}"
    measures = element.findall(f"{{{_XBRLI}}}measure")
    if len(measures) != 1 or measures[0].text is None:
        return None
    return _measure(measures[0].text)


def _context(element: etree._Element, declared: dict[str, str]) -> Optional[dict]:
    period = element.find(f"{{{_XBRLI}}}period")
    if period is None:
        return None
    instant = period.findtext(f"{{{_XBRLI}}}instant")
    start = period.findtext(f"{{{_XBRLI}}}startDate")
    end = period.findtext(f"{{{_XBRLI}}}endDate")
    dims: dict[str, str] = {}
    for member in element.iter(f"{{{_XBRLDI}}}explicitMember"):
        axis = _qname(member.get("dimension", ""), member.nsmap, declared)
        dims[axis] = _qname(member.text or "", member.nsmap, declared)
    for member in element.iter(f"{{{_XBRLDI}}}typedMember"):
        axis = _qname(member.get("dimension", ""), member.nsmap, declared)
        dims[axis] = "".join(str(text) for text in member.itertext()).strip()
    if instant:
        return {"end": instant.strip()[:10], "dims": dims}
    if start and end:
        return {"start": start.strip()[:10], "end": end.strip()[:10], "dims": dims}
    return None


def _whole(dims: dict[str, str], end: str) -> dict[str, str]:
    """``dims`` less a timing axis that starts the day after ``end``."""
    after = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
    return {
        axis: member
        for axis, member in dims.items()
        if not (axis.endswith(_TIMING_AXIS) and member[:10] == after)
    }


def facts(data: bytes) -> list[dict[str, Any]]:
    """An instance's numeric facts in the company facts' units, deduplicated,
    each with its dimensions as filed. The rules apply when the stored
    document is read (``dimensioned``), so a change to them needs only
    ``make documents-extract``."""
    root = etree.fromstring(data, parser=etree.XMLParser(huge_tree=True))
    declared = {ns: prefix for prefix, ns in root.nsmap.items() if prefix}
    contexts = {
        c.get("id"): parsed
        for c in root.iter(f"{{{_XBRLI}}}context")
        if (parsed := _context(c, declared)) is not None
    }
    units = {
        u.get("id"): unit
        for u in root.iter(f"{{{_XBRLI}}}unit")
        if (unit := _unit(u)) is not None
    }
    out: list[dict[str, Any]] = []
    seen: set[tuple] = set()
    for element in root:
        if not isinstance(element.tag, str):
            continue
        context = contexts.get(element.get("contextRef"))
        unit = units.get(element.get("unitRef"))
        if context is None or unit is None or unit_kind(unit) is None:
            continue
        if element.get(_XSI_NIL) in ("true", "1"):
            continue
        namespace, _, local = element.tag[1:].partition("}")
        prefix = _prefix(namespace, declared)
        if prefix is None or not kept(prefix, local):
            continue
        text = (element.text or "").strip()
        try:
            number = Decimal(text)
        except InvalidOperation:
            continue
        if not number.is_finite():
            continue
        value: int | float = (
            int(number) if number == number.to_integral_value() else float(number)
        )
        fact: dict[str, Any] = {
            "concept": f"{prefix}:{local}",
            "unit": unit,
            "end": context["end"],
            "val": value,
        }
        if context.get("start"):
            fact["start"] = context["start"]
        if context["dims"]:
            fact["dims"] = context["dims"]
        key = (
            fact["concept"],
            tuple(sorted(context["dims"].items())),
            unit,
            fact.get("start"),
            fact["end"],
            value,
        )
        if key in seen:
            continue
        seen.add(key)
        out.append(fact)
    return out


def dimensioned(stored: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The stored facts the company facts lack, with the module's rules.

    An undimensioned fact is left to the company facts. A timing axis of
    the whole amount is dropped where the instance tags no total of that
    concept, unit and date, so a fact with no other dimension is the line.
    """
    totals = {(f["concept"], f["unit"], f["end"]) for f in stored if not f.get("dims")}
    out = []
    for f in stored:
        if not f.get("dims"):
            continue
        dims = f["dims"]
        # Only an amount: a share of the obligations due within a window
        # (``...RemainingPerformanceObligationPercentage``) is tagged on the
        # same next-day start date and is never the whole.
        if (
            unit_kind(f["unit"]) == "currency"
            and (f["concept"], f["unit"], f["end"]) not in totals
        ):
            dims = _whole(dims, f["end"])
        fact = {k: v for k, v in f.items() if k != "dims"}
        if dims:
            fact["dims"] = dims
        out.append(fact)
    return out


def cells(data: bytes) -> list[TableCell]:
    """A stored ``xbrl`` document's cells: a filing's instance facts by the
    rules above, the company facts as they are."""
    payload = json.loads(data)
    if payload.get("source") == "instance":
        payload["facts"] = dimensioned(payload["facts"])
    return cells_of(payload)


def instance_name(names: Iterable[str]) -> Optional[str]:
    """The instance among a filing's files: EDGAR's ``_htm.xml`` extract of an
    inline filing, else the ``.xml`` named as the schema is, else the one
    ``.xml`` that is no linkbase, summary or rendering file."""
    names = list(names)
    extracted = [n for n in names if n.lower().endswith("_htm.xml")]
    if extracted:
        return sorted(extracted)[0]
    # The instance shares its name with the filing's schema
    # (amzn-20090630.xsd, amzn-20090630.xml); the 2009-2011 filings also
    # carry rendering files such as defnref.xml.
    schemas = [n[: -len(".xsd")] for n in names if n.lower().endswith(".xsd")]
    for stem in schemas:
        if f"{stem}.xml" in names:
            return f"{stem}.xml"
    own = [
        n
        for n in names
        if n.lower().endswith(".xml")
        and not n.lower().endswith(_SKIP_FILES)
        and n.lower() not in ("filingsummary.xml", "defnref.xml")
        and not re.fullmatch(r"r\d+\.xml", n.lower())  # the rendered R pages
    ]
    return sorted(own)[0] if len(own) == 1 else None


def filing_folder(cik: int, accession: str) -> str:
    return f"{SEC_ARCHIVES}/{cik}/{accession.replace('-', '')}"


def read(
    cik: int, accession: str, form: str, filed: date
) -> Optional[FilingDimensions]:
    """One filing's dimensioned facts, through edgartools' HTTP client."""
    from edgar.httprequests import download_json

    folder = filing_folder(cik, accession)
    listing = download_json(f"{folder}/index.json")
    names = [i["name"] for i in listing.get("directory", {}).get("item", [])]
    name = instance_name(names)
    if name is None:
        logger.info("No XBRL instance in %s", folder)
        return None
    return read_url(f"{folder}/{name}", accession, form, filed)


def read_url(
    url: str, accession: str, form: str, filed: date
) -> Optional[FilingDimensions]:
    """The facts of the instance at ``url``: a stored one read again."""
    from edgar.httprequests import download_file

    data = download_file(url, as_text=False)
    if not data:
        return None
    if isinstance(data, str):
        data = data.encode()
    return FilingDimensions(
        url=url, accession=accession, form=form, filed=filed, facts=facts(data)
    )


def stored_version(data: bytes) -> int:
    """The reading rules a stored instance document was read by: 1 before
    the version was recorded."""
    return int(json.loads(data).get("version", 1))
