"""Tagged facts the statement parser does not keep, from EDGAR's company facts.

The XBRL parser stores the face statements and segment notes. Other notes
tag amounts worth a KPI series too: revenue backlog
(``us-gaap:RevenueRemainingPerformanceObligation``) sits in the revenue
note. EDGAR's company-facts API returns every undimensioned fact a company
tagged, each with the filing that reported it, in one request per CIK.

The facts are grouped by filing, and each filing becomes one document whose
URL is the filing's index page. A fact is then dated, deduplicated and
linked like any table cell: the first filing that printed a value wins, and
its source is that filing.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any, Iterable, Iterator, Optional, cast

from filings.parsers.doc_tables import TableCell
from filings.parsers.doc_tables.headers import months_of_weeks

from .edgar import SEC_ARCHIVES

logger = logging.getLogger(__name__)

COMPANY_FACTS = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
FORMS = ("10-Q", "10-K", "10-Q/A", "10-K/A", "20-F", "20-F/A", "40-F", "40-F/A")
#: The API's units other than currencies, as the table parser names them.
UNITS = {
    "shares": "count",
    "pure": "ratio",
}
#: A currency's ISO code, alone or per share: "USD", "EUR", "TWD/shares".
_CURRENCY = re.compile(r"([A-Z]{3})(/shares)?")
#: The cover page's facts kept of the ``dei`` taxonomy, whose others
#: (public float, employees, the document's own period) describe the
#: filing: the shares outstanding at the cover's date, by class where a
#: filer has several, which a market value multiplies by the price.
COVER_FACTS = frozenset({"EntityCommonStockSharesOutstanding"})


def kept(taxonomy: str, name: str) -> bool:
    """Whether a fact of ``taxonomy:name`` is stored: every taxonomy but
    ``dei``, and of ``dei`` the cover page's share count."""
    return taxonomy != "dei" or name in COVER_FACTS


def unit_kind(unit: str) -> Optional[str]:
    """The table parser's unit of an API unit, or None where it reads none.

    Any ISO currency is an amount (``12co D11a``): ASML tags its us-gaap
    statements in EUR, which the global xbrl mappings read like a US
    filer's USD, and TSMC its IFRS statements in TWD.
    """
    if unit in UNITS:
        return UNITS[unit]
    found = _CURRENCY.fullmatch(unit)
    if found is None:
        return None
    return "per_share" if found.group(2) else "currency"


def unit_currency(unit: str) -> Optional[str]:
    """The ISO currency of an API unit, in lower case: ``eur`` of
    ``EUR/shares``; None for shares and pure."""
    found = _CURRENCY.fullmatch(unit)
    return found.group(1).lower() if found else None


@dataclass
class FilingFacts:
    """The undimensioned facts one filing reported."""

    cik: int
    accession: str
    form: str
    filed: date
    facts: list[dict[str, Any]] = field(default_factory=list)

    @property
    def url(self) -> str:
        return f"{SEC_ARCHIVES}/{self.cik}/{self.accession}-index.html"

    def to_bytes(self) -> bytes:
        """The stored document: stable for the same facts, whatever their order."""
        facts = sorted(
            self.facts,
            key=lambda f: (f["concept"], f["unit"], f.get("start") or "", f["end"]),
        )
        payload = {
            "accession": self.accession,
            "form": self.form,
            "filed": self.filed.isoformat(),
            "facts": facts,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


def by_filing(cik: int, payload: dict[str, Any]) -> list[FilingFacts]:
    """A company-facts payload regrouped by the filing that reported each fact."""
    filings: dict[str, FilingFacts] = {}
    for taxonomy, concepts in (payload.get("facts") or {}).items():
        for name, concept in concepts.items():
            if not kept(taxonomy, name):
                continue
            label = concept.get("label") or name
            for unit, facts in (concept.get("units") or {}).items():
                if unit_kind(unit) is None:
                    continue
                for f in facts:
                    form = str(f.get("form") or "")
                    if form not in FORMS or "accn" not in f:
                        continue
                    accession = f["accn"]
                    filing = filings.get(accession)
                    if filing is None:
                        filing = filings[accession] = FilingFacts(
                            cik=cik,
                            accession=accession,
                            form=form,
                            filed=date.fromisoformat(f["filed"]),
                        )
                    fact = {
                        "concept": f"{taxonomy}:{name}",
                        "label": label,
                        "unit": unit,
                        "end": f["end"],
                        "val": f["val"],
                    }
                    if f.get("start"):
                        fact["start"] = f["start"]
                    filing.facts.append(fact)
    return sorted(filings.values(), key=lambda f: (f.filed, f.accession))


def company_facts(cik: int) -> dict[str, Any]:
    """The company-facts payload of a CIK, through edgartools' HTTP client."""
    from edgar.httprequests import download_json

    return download_json(COMPANY_FACTS.format(cik=cik))


def discover(ciks: Iterable[int], known_accessions: set[str]) -> Iterator[FilingFacts]:
    """The filings of the CIKs whose facts are not stored yet.

    A filing reported under two of the CIKs (co-registrants) comes once.
    """
    known = set(known_accessions)
    for cik in ciks:
        try:
            payload = company_facts(cik)
        except Exception:  # noqa: BLE001 - one CIK failing must not stop the run
            logger.warning("Company facts of CIK %s failed", cik, exc_info=True)
            continue
        for filing in by_filing(cik, payload):
            if filing.accession not in known:
                known.add(filing.accession)
                yield filing


def _months(start: str, end: str) -> int:
    """The months a context spans. Both dates are inside it, so a span of
    whole weeks is counted in weeks: Costco's half year is 24 weeks, 168
    days, which as days over a month's average read as five months, and its
    36 weeks as eight."""
    days = (date.fromisoformat(end) - date.fromisoformat(start)).days
    weeks, rest = divmod(days + 1, 7)
    if rest == 0:
        months = months_of_weeks(weeks)
        if months is not None:
            return months
    return max(0, round(days / 30.44))


def _header(fact: dict[str, Any]) -> str:
    day = date.fromisoformat(fact["end"])
    end = f"{day:%B} {day.day}, {day.year}"  # "%-d" is not portable
    if not fact.get("start"):
        return f"As of {end}"
    return f"{_months(fact['start'], fact['end'])} months ended {end}"


def row_label(fact: dict[str, Any]) -> str:
    """The concept, and a dimensioned fact's axes and members after it in
    order: ``us-gaap:RevenueRemainingPerformanceObligation
    [srt:MajorCustomersAxis=amzn:AnthropicMember]``."""
    dims = fact.get("dims")
    if not dims:
        return str(fact["concept"])
    cut = ", ".join(f"{axis}={member}" for axis, member in sorted(dims.items()))
    return f"{fact['concept']} [{cut}]"


def cells(data: bytes) -> list[TableCell]:
    """A stored filing's facts as table cells: one row per concept, cut and
    unit.

    The row label is the concept's name (``us-gaap:...``), which a mapping
    matches exactly, and a dimensioned fact's cut after it (``row_label``);
    the table title is its taxonomy label, where the company facts give one.
    A filing's dimensioned facts (xbrl_instance.py) are stored in the same
    format.
    """
    return cells_of(json.loads(data))


def cells_of(payload: dict[str, Any]) -> list[TableCell]:
    """``cells`` of a parsed payload."""
    rows: dict[tuple[str, str], int] = {}
    # A filing can list a fact twice (the same span and value under two
    # frames), or two values for spans that read alike; each distinct fact
    # is its own column, an exact repeat is skipped.
    seen: dict[tuple[str, str], list[tuple]] = {}
    out = []
    for fact in payload["facts"]:
        label = row_label(fact)
        key = (label, fact["unit"])
        row = rows.setdefault(key, len(rows))
        facts = seen.setdefault(key, [])
        identity = (fact.get("start"), fact["end"], fact["val"])
        if identity in facts:
            continue
        column = len(facts)
        facts.append(identity)
        header = _header(fact)
        value = Decimal(str(fact["val"]))
        out.append(
            TableCell(
                table_index=0,
                table_title=fact.get("label") or fact["concept"],
                row_index=row,
                row_label=label,
                row_path="",
                column_index=column,
                column_header=header,
                column_kind="period",
                period_end=date.fromisoformat(fact["end"]),
                period_months=(
                    _months(fact["start"], fact["end"]) if fact.get("start") else 0
                ),
                fiscal_label=None,
                raw_text=f"{value:,}",
                value=value,
                # ``parse`` keeps only facts in a unit it reads.
                unit=cast(str, unit_kind(fact["unit"])),
                currency=unit_currency(fact["unit"]),
                scale=Decimal(1),
                footnote=None,
            )
        )
    return out
