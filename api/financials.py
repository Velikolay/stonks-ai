"""Financial data endpoints."""

import logging
from datetime import date
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from filings.db import AsyncFilingsDatabase
from filings.fx import convert_to_usd, foreign_currency
from filings.models.quarterly_financials import QuarterlyFinancialsFilter
from filings.models.yearly_financials import YearlyFinancialsFilter

logger = logging.getLogger(__name__)

# Create router for financial endpoints
router = APIRouter(prefix="/financials", tags=["financials"])

# Global database instance (will be set during app initialization)
filings_db: Optional[AsyncFilingsDatabase] = None


async def _convert_groups_to_usd(metric_groups: Dict[tuple, Dict[str, Any]]) -> None:
    """Replace foreign amounts with USD at each period's stored rate.

    Args:
        metric_groups: Grouped metric payloads. Converted groups change unit
        and value in place.
    """
    if filings_db is None:
        return
    needed: Dict[str, Set[date]] = {}
    for group in metric_groups.values():
        parsed = foreign_currency(group["unit"])
        if parsed is None:
            continue
        code, _per_share = parsed
        for value in group["values"]:
            if value.period_end:
                needed.setdefault(code, set()).add(date.fromisoformat(value.period_end))
    if not needed:
        return
    period_ends = [day for days in needed.values() for day in days]
    rates = await filings_db.exchange_rates.series(
        list(needed), min(period_ends), max(period_ends)
    )
    for group in metric_groups.values():
        period_values = [
            (
                date.fromisoformat(value.period_end) if value.period_end else None,
                value.value,
            )
            for value in group["values"]
        ]
        converted = convert_to_usd(group["unit"], period_values, rates)
        if converted is None:
            continue
        unit, amounts = converted
        group["unit"] = unit
        for value, amount in zip(group["values"], amounts):
            # The other basis converts at the same rate as the value shown.
            rate = amount / value.value if value.value else None
            for other in ("original_value", "restated_value"):
                filed = getattr(value, other)
                if filed is not None:
                    setattr(value, other, filed * rate if rate is not None else None)
            value.value = amount


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    """Set the global filings database instance."""
    global filings_db
    filings_db = db


def _resolve_abstract_hierarchies(
    *,
    all_rows: Sequence[object],
    metric_rows: Sequence[object],
    max_hops: int = 50,
) -> Tuple[Dict[int, List[str]], Dict[int, List[str]]]:
    """Reconstruct legacy abstract fields from in-memory abstract_id chains.

    Returns:
        (abstracts_by_metric_id, abstract_concepts_by_metric_id)

    Notes:
        - Labels use normalized_label if present, else label.
        - Only nodes with is_abstract=true are included in the output lists.
        - Ordering is outermost -> innermost.
    """
    id_to_row: Dict[int, object] = {}
    for r in all_rows:
        row_id = getattr(r, "id", None)
        if row_id is None:
            continue
        id_to_row[int(row_id)] = r

    abstracts_by_metric_id: Dict[int, List[str]] = {}
    abstract_concepts_by_metric_id: Dict[int, List[str]] = {}

    for m in metric_rows:
        metric_id_raw = getattr(m, "id", None)
        if metric_id_raw is None:
            continue
        metric_id = int(metric_id_raw)
        labels: List[str] = []
        concepts: List[str] = []

        current_id = getattr(m, "abstract_id", None)
        seen: Set[int] = set()
        hops = 0
        while current_id is not None and hops < max_hops:
            current_int = int(current_id)
            if current_int in seen:
                logger.warning(
                    "Detected cycle in abstract_id chain for metric id=%s",
                    metric_id,
                )
                break
            seen.add(current_int)

            node = id_to_row.get(current_int)
            if node is None:
                break

            if bool(getattr(node, "is_abstract", False)):
                label = getattr(node, "normalized_label", None) or getattr(
                    node, "label", None
                )
                if label is not None:
                    labels.append(str(label))
                concept = getattr(node, "concept", None)
                if concept is not None:
                    concepts.append(str(concept))

            current_id = getattr(node, "abstract_id", None)
            hops += 1

        labels.reverse()
        concepts.reverse()
        abstracts_by_metric_id[metric_id] = labels
        abstract_concepts_by_metric_id[metric_id] = concepts

    return abstracts_by_metric_id, abstract_concepts_by_metric_id


class BreakdownResponse(BaseModel):
    """A set of members on one axis that splits this series."""

    axis: str
    members: List[str]
    #: 10-K years the members add up in, from the company's first annual
    #: report on (the year before it is only that report's comparative). The
    #: chart reads them to tell an earlier presentation, which only fills the
    #: years a later split does not cover, from an alternative view.
    fiscal_years: List[int] = []


def _breakdowns_to_show(
    items: List[Dict[str, Any]],
    reported: Set[Tuple[str, str, str, str]],
    statement: str,
    label: str,
) -> Optional[List[BreakdownResponse]]:
    """Choose the breakdowns a response should list, with their years.

    Every set is listed, earlier presentations included: the chart draws the
    latest sets and fills the years they do not cover from the newest earlier
    set that adds up (Alphabet's U.S., U.K. and rest of the world before its
    2015 regions). A set is omitted when this granularity reports fewer than
    two of its members.
    """
    chosen: List[BreakdownResponse] = []
    for item in items:
        present = sum(
            (statement, label, item["axis"], member) in reported
            for member in item["members"]
        )
        if present >= 2:
            chosen.append(
                BreakdownResponse(
                    axis=item["axis"],
                    members=list(item["members"]),
                    fiscal_years=sorted(item.get("fiscal_years") or []),
                )
            )
    return chosen or None


class FinancialMetricValue(BaseModel):
    """Model for individual financial metric values."""

    value: float
    # The figure the period's own filing gave, and the one a later filing
    # reprinted where it differs. ``basis`` says which of the two ``value`` is.
    original_value: Optional[float] = None
    restated_value: Optional[float] = None
    basis: Optional[str] = None
    period_end: str
    label: Optional[str] = None
    fiscal_year: Optional[int] = None
    fiscal_quarter: Optional[int] = None
    source_type: Optional[str] = None
    is_synthetic: Optional[bool] = None


class FinancialMetricResponse(BaseModel):
    """Response model for financial metrics."""

    normalized_label: str
    position: Optional[int] = None
    weight: Optional[Decimal] = None
    print_sign: Optional[Decimal] = None
    unit: Optional[str] = None
    statement: Optional[str] = None
    axis: Optional[str] = None
    member: Optional[str] = None
    breakdowns: Optional[List[BreakdownResponse]] = None
    values: List[FinancialMetricValue]
    concept: Optional[str] = None
    abstracts: Optional[List[str]] = None
    abstract_concepts: Optional[List[str]] = None


class NormalizedLabelResponse(BaseModel):
    """Response model for normalized labels."""

    normalized_label: str
    statement: Optional[str] = None
    axis: Optional[str] = None
    member: Optional[str] = None
    count: int


class FinancialFilingResponse(BaseModel):
    """Response model for financial filings."""

    registry: str
    number: str
    form_type: str
    filing_date: str
    fiscal_period_end: str
    fiscal_year: int
    fiscal_quarter: int
    public_url: Optional[str] = None


@router.get(
    "/", response_model=List[FinancialMetricResponse], response_model_exclude_none=True
)
async def get_financials(
    ticker: str = Query(..., description="Company ticker symbol"),
    granularity: str = Query(
        ..., description="Data granularity: 'quarterly' or 'yearly'"
    ),
    fiscal_year_start: Optional[int] = Query(None, description="Start fiscal year"),
    fiscal_year_end: Optional[int] = Query(None, description="End fiscal year"),
    fiscal_quarter_start: Optional[int] = Query(
        None, description="Start fiscal quarter (1-4)"
    ),
    fiscal_quarter_end: Optional[int] = Query(
        None, description="End fiscal quarter (1-4)"
    ),
    labels: Optional[str] = Query(
        None, description="Filter by metric labels (comma-separated)"
    ),
    normalized_labels: Optional[str] = Query(
        None, description="Filter by normalized labels (comma-separated)"
    ),
    statement: Optional[str] = Query(None, description="Filter by financial statement"),
    axis: Optional[str] = Query(None, description="Filter by axis"),
    breakdowns: bool = Query(
        False, description="Include the series breakdowns in the response"
    ),
    short: bool = Query(False, description="Return minimal response"),
    basis: str = Query(
        "restated",
        description=(
            "'restated' (default): each period as the tables show it, restated "
            "where it moved onto the next year's filings. 'original': each "
            "period as its own filings gave it."
        ),
    ),
    debug: bool = Query(
        False, description="Include extra debug fields in the response"
    ),
    currency: Optional[str] = Query(
        None,
        description="Translate foreign monetary amounts. Only 'usd' is supported.",
    ),
) -> List[FinancialMetricResponse]:
    """Get quarterly or yearly financial metrics for a company by ticker."""

    # Validate granularity parameter
    if granularity not in ["quarterly", "yearly"]:
        raise HTTPException(
            status_code=400, detail="granularity must be either 'quarterly' or 'yearly'"
        )
    if currency is not None and currency.lower() != "usd":
        raise HTTPException(status_code=400, detail="currency must be usd")

    # Validate fiscal quarter parameters
    if fiscal_quarter_start is not None and not (1 <= fiscal_quarter_start <= 4):
        raise HTTPException(
            status_code=400, detail="fiscal_quarter_start must be between 1 and 4"
        )
    if fiscal_quarter_end is not None and not (1 <= fiscal_quarter_end <= 4):
        raise HTTPException(
            status_code=400, detail="fiscal_quarter_end must be between 1 and 4"
        )

    if basis not in ["restated", "original"]:
        raise HTTPException(
            status_code=400, detail="basis must be either 'restated' or 'original'"
        )

    # Validate that quarterly parameters are only used with quarterly granularity
    if granularity == "yearly" and (
        fiscal_quarter_start is not None or fiscal_quarter_end is not None
    ):
        raise HTTPException(
            status_code=400,
            detail="fiscal_quarter parameters can only be used with quarterly granularity",
        )

    if not filings_db:
        raise HTTPException(status_code=500, detail="FilingsDatabase not initialized")

    try:
        # Get company by ticker
        company = await filings_db.companies.get_company_by_ticker(ticker)
        if not company:
            raise HTTPException(
                status_code=404, detail=f"Company with ticker '{ticker}' not found"
            )

        # Build filter parameters
        filter_kwargs: Dict[str, Any] = {"company_id": company.id}

        if fiscal_year_start is not None:
            filter_kwargs["fiscal_year_start"] = fiscal_year_start
        if fiscal_year_end is not None:
            filter_kwargs["fiscal_year_end"] = fiscal_year_end
        if fiscal_quarter_start is not None:
            filter_kwargs["fiscal_quarter_start"] = fiscal_quarter_start
        if fiscal_quarter_end is not None:
            filter_kwargs["fiscal_quarter_end"] = fiscal_quarter_end
        if labels is not None:
            filter_kwargs["labels"] = [label.strip() for label in labels.split(";")]
        if normalized_labels is not None:
            filter_kwargs["normalized_labels"] = [
                label.strip() for label in normalized_labels.split(";")
            ]
        if statement is not None:
            filter_kwargs["statement"] = statement
        if axis is not None:
            filter_kwargs["axis"] = axis

        # Get financial data based on granularity
        rows: List[Any]
        if granularity == "quarterly":
            quarterly_filter = QuarterlyFinancialsFilter(**filter_kwargs)
            rows = await filings_db.quarterly_financials.get_quarterly_financials(
                quarterly_filter
            )
        else:  # yearly
            yearly_filter = YearlyFinancialsFilter(**filter_kwargs)
            rows = await filings_db.yearly_financials.get_yearly_financials(
                yearly_filter
            )

        def shown(fact: Any) -> Any:
            if basis == "original":
                return getattr(fact, "original_value", None)
            return fact.value

        metric_rows = [
            fact for fact in rows if not fact.is_abstract and shown(fact) is not None
        ]
        abstracts_map, abstract_concepts_map = _resolve_abstract_hierarchies(
            all_rows=rows,
            metric_rows=metric_rows,
        )
        breakdowns_by_series: Dict[Tuple[str, str, str, str], List] = {}
        reported_members: Set[Tuple[str, str, str, str]] = set()
        if breakdowns:
            breakdowns_by_series = await filings_db.dimension_breakdowns.get_breakdowns(
                company.id
            )
            financials_table = (
                filings_db.quarterly_financials.quarterly_financials_view
                if granularity == "quarterly"
                else filings_db.yearly_financials.yearly_financials_view
            )
            reported_members = (
                await filings_db.dimension_breakdowns.get_reported_members(
                    company.id, financials_table, basis
                )
            )

        # Group metrics by label, statement, etc. to reduce payload size
        metric_groups: Dict[Tuple[Any, Any, Any, Any], Dict[str, Any]] = {}
        for metric in metric_rows:
            # Create a key for grouping
            key = (
                metric.normalized_label,
                metric.statement,
                metric.axis,
                metric.member,
            )

            if key not in metric_groups:
                abstracts = abstracts_map.get(metric.id, [])
                group_data = {
                    "values": [],
                    "weight": metric.weight,
                    "print_sign": metric.print_sign,
                    "unit": metric.unit,
                    "abstracts": abstracts if abstracts else None,
                }
                if debug:
                    group_data["concept"] = getattr(metric, "concept", None)
                    abstract_concepts = abstract_concepts_map.get(metric.id, [])
                    group_data["abstract_concepts"] = (
                        abstract_concepts if abstract_concepts else None
                    )
                if breakdowns:
                    series_key = (
                        metric.statement or "",
                        metric.normalized_label,
                        metric.axis or "",
                        metric.member or "",
                    )
                    group_data["breakdowns"] = _breakdowns_to_show(
                        breakdowns_by_series.get(series_key, []),
                        reported_members,
                        series_key[0],
                        series_key[1],
                    )
                metric_groups[key] = group_data

            # Create the value object
            period_end_str = metric.period_end.isoformat() if metric.period_end else ""

            amount = shown(metric)
            original = getattr(metric, "original_value", None)
            restated = getattr(metric, "restated_value", None)
            # A minimal response carries the two bases only where they differ.
            both = restated is not None or not short
            value_obj = FinancialMetricValue(
                label=metric.label if not short else None,
                value=float(amount),
                original_value=(
                    float(original) if both and original is not None else None
                ),
                restated_value=float(restated) if restated is not None else None,
                basis=(
                    None
                    if not both
                    else (
                        "restated"
                        if restated is not None and amount == restated
                        else "original"
                    )
                ),
                fiscal_year=metric.fiscal_year if not short else None,
                fiscal_quarter=(
                    getattr(metric, "fiscal_quarter", None) if not short else None
                ),
                period_end=period_end_str,
                source_type=getattr(metric, "source_type", None) if debug else None,
                is_synthetic=getattr(metric, "is_synthetic", None) if debug else None,
            )
            metric_groups[key]["values"].append(value_obj)

        if currency is not None:
            await _convert_groups_to_usd(metric_groups)

        # Convert grouped metrics to response format
        response_metrics = []
        for (
            normalized_label,
            statement,
            axis,
            member,
        ), group_data in metric_groups.items():
            response_metric = FinancialMetricResponse(
                normalized_label=normalized_label,
                concept=group_data["concept"] if debug else None,
                weight=group_data["weight"],
                print_sign=group_data["print_sign"],
                unit=group_data["unit"],
                statement=statement,
                axis=axis,
                member=member,
                abstracts=group_data["abstracts"],
                abstract_concepts=group_data["abstract_concepts"] if debug else None,
                breakdowns=group_data.get("breakdowns"),
                values=group_data["values"],
            )
            response_metrics.append(response_metric)

        return response_metrics

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving financial data: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get(
    "/normalized-labels",
    response_model=List[NormalizedLabelResponse],
    response_model_exclude_none=True,
)
async def get_normalized_labels(
    ticker: str = Query(..., description="Company ticker symbol"),
    granularity: str = Query(
        ..., description="Data granularity: 'quarterly' or 'yearly'"
    ),
    statement: Optional[str] = Query(None, description="Filter by financial statement"),
) -> List[NormalizedLabelResponse]:
    """Get all normalized labels and their counts for quarterly or yearly financials."""

    # Validate granularity parameter
    if granularity not in ["quarterly", "yearly"]:
        raise HTTPException(
            status_code=400, detail="granularity must be either 'quarterly' or 'yearly'"
        )

    if not filings_db:
        raise HTTPException(status_code=500, detail="FilingsDatabase not initialized")

    try:
        # Convert ticker to company_id
        company = await filings_db.companies.get_company_by_ticker(ticker)
        if not company:
            raise HTTPException(
                status_code=404, detail=f"Company with ticker '{ticker}' not found"
            )
        company_id = company.id

        # Get normalized labels from the database
        if granularity == "quarterly":
            labels_data = await filings_db.quarterly_financials.get_normalized_labels(
                company_id, statement
            )
        else:  # yearly
            labels_data = await filings_db.yearly_financials.get_normalized_labels(
                company_id, statement
            )

        # Convert to response format
        response_labels = []
        for label_info in labels_data:
            response_label = NormalizedLabelResponse(
                normalized_label=label_info["normalized_label"],
                statement=label_info["statement"],
                axis=label_info["axis"],
                member=label_info["member"],
                count=label_info["count"],
            )
            response_labels.append(response_label)

        return response_labels

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving normalized labels: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get(
    "/filings",
    response_model=List[FinancialFilingResponse],
    response_model_exclude_none=True,
)
async def get_filings(
    ticker: str = Query(..., description="Company ticker symbol"),
    form_type: Optional[str] = Query(
        None,
        description="Filter by form type (e.g., '10-Q', '10-K'). If None, returns all filings.",
    ),
) -> List[FinancialFilingResponse]:
    """Get filings for a company by ticker, optionally filtered by form type."""
    if not filings_db:
        raise HTTPException(status_code=500, detail="FilingsDatabase not initialized")

    try:
        # Get company by ticker
        company = await filings_db.companies.get_company_by_ticker(ticker)
        if not company:
            raise HTTPException(
                status_code=404, detail=f"Company with ticker '{ticker}' not found"
            )

        # Get filings for the company, optionally filtered by form_type
        filings = await filings_db.filings.get_filings_by_company(company.id, form_type)

        # Convert to response format
        response_filings = []
        for filing in filings:
            response_filing = FinancialFilingResponse(
                registry=filing.registry,
                number=filing.number,
                form_type=filing.form_type,
                filing_date=filing.filing_date.isoformat(),
                fiscal_period_end=filing.fiscal_period_end.isoformat(),
                fiscal_year=filing.fiscal_year,
                fiscal_quarter=filing.fiscal_quarter,
                public_url=filing.public_url,
            )
            response_filings.append(response_filing)

        return response_filings

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving filings: {e}")
        raise HTTPException(status_code=500, detail=str(e))
