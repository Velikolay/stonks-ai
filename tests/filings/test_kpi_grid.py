"""The KPI coverage grid: one character per series and fiscal year."""

from filings.scripts.kpi_grid import render


def _quarters(kpi, member, counts, axis="", sources="table"):
    """Rows as the grid's quarterly query returns them: year -> quarters."""
    return [
        {
            "kpi": kpi,
            "axis": axis,
            "member": member,
            "fiscal_year": year,
            "n": n,
            "sources": sources,
        }
        for year, n in counts.items()
    ]


def _years(kpi, member, years, axis=""):
    return [
        {"kpi": kpi, "axis": axis, "member": member, "fiscal_year": y} for y in years
    ]


def _line(text, starts):
    return next(line for line in text.splitlines() if line.startswith(starts))


def test_a_series_shows_quarters_held_and_gaps_per_year():
    text = render(15, _quarters("revenue", "", {2020: 4, 2022: 2}), [], [])
    assert _line(text, "company").split()[1] == "4·2"
    assert "fiscal years 2020-2022" in text


def test_the_company_comes_before_its_segments():
    rows = _quarters("revenue", "", {2020: 4}) + _quarters(
        "revenue", "Sam's Club", {2020: 3}, axis="Product"
    )
    lines = render(15, rows, [], []).splitlines()
    names = [line.split()[0] for line in lines if line.startswith(("company", "Sam"))]
    assert names == ["company", "Sam's"]


def test_years_and_guidance_get_their_own_lines():
    text = render(
        15,
        _quarters("gross_margin", "", {2020: 4, 2021: 4}),
        _years("gross_margin", "", [2020]),
        [],
    )
    assert _line(text, "  year").split()[1] == "Y·"


def test_guided_years_extend_the_span():
    """A Q4 release guides next year, and a KPI may have guidance only."""
    text = render(
        15,
        _quarters("revenue", "", {2026: 4}),
        [],
        _years("capex_percent_of_net_sales", "", [2027]),
    )
    assert "fiscal years 2026-2027" in text
    assert _line(text, "  guidance").split()[1] == "·g"


def test_kpis_and_since_narrow_the_grid():
    rows = _quarters("revenue", "", {2018: 4, 2020: 4}) + _quarters(
        "store_count", "", {2020: 4}
    )
    text = render(15, rows, [], [], kpis={"revenue"}, since=2019)
    assert "store_count" not in text
    assert _line(text, "company").split()[1] == "·4"


def test_no_rows():
    assert render(15, [], [], []) == "Company 15 has no KPI rows."
