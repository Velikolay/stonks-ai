"""The symbols a listing traded under before its own (``archive-symbols.csv``)."""

from datetime import date

from filings.market.estimates.symbols import FormerSymbol, former_symbols, symbol_on


def _row(**cells):
    base = {"company_id": "13", "ticker": "spgi", "from_date": "", "note": "x"}
    return {**base, **cells}


def test_former_symbols_are_read_by_company_and_ticker_oldest_first():
    rows = [
        _row(symbol="mhfi", from_date="2013-05-02", to_date="2016-04-27"),
        _row(symbol="MHP", to_date="2013-05-01"),
        _row(company_id="#13", symbol="NOPE", to_date="2010-01-01"),
        _row(company_id="", symbol="", to_date=""),
    ]
    assert former_symbols(rows) == {
        (13, "SPGI"): [
            FormerSymbol("MHP", None, date(2013, 5, 1)),
            FormerSymbol("MHFI", date(2013, 5, 2), date(2016, 4, 27)),
        ]
    }


def test_a_day_takes_the_symbol_whose_dates_hold_it():
    formers = former_symbols(
        [
            _row(symbol="MHP", to_date="2013-05-01"),
            _row(symbol="MHFI", from_date="2013-05-02", to_date="2016-04-27"),
        ]
    )[(13, "SPGI")]
    assert symbol_on(date(2003, 10, 1), "SPGI", formers) == "MHP"
    assert symbol_on(date(2013, 5, 1), "SPGI", formers) == "MHP"
    assert symbol_on(date(2013, 5, 2), "SPGI", formers) == "MHFI"
    assert symbol_on(date(2016, 4, 27), "SPGI", formers) == "MHFI"
    assert symbol_on(date(2016, 4, 28), "SPGI", formers) == "SPGI"
    assert symbol_on(date(2016, 4, 28), "SPGI", []) == "SPGI"


def test_the_repository_names_the_former_symbols_of_meta_alphabet_and_sp_global():
    found = former_symbols()
    assert [f.symbol for f in found[(9, "META")]] == ["FB"]
    assert [f.symbol for f in found[(2, "GOOGL")]] == ["GOOG"]
    assert [f.symbol for f in found[(13, "SPGI")]] == ["MHP", "MHFI"]
