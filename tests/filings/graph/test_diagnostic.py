import re
from pathlib import Path

from filings.graph.naming import WHOLE
from filings.refresh.published import BOOKKEEPING

DIAGNOSTIC = (
    Path(__file__).resolve().parents[3] / "sql" / "diagnostics" / "23_graph.sql"
)


def _pattern(operator: str) -> str:
    """The pattern a ``member <operator> (...)`` block of 23 joins."""
    block = re.search(
        rf"member {re.escape(operator)} \((?P<parts>.*?)\n\s*\)",
        DIAGNOSTIC.read_text(),
        re.S,
    )
    assert block is not None
    return "".join(re.findall(r"'([^']*)'", block["parts"]))


def test_the_diagnostic_reads_members_as_the_node_rule_does():
    # 23's "Revenue members that are no node" lists only lines and
    # reconciling items the graph lacks, so it carries the node rule's
    # patterns as Postgres reads them (\y for \b): a whole of lines is no
    # node, any other bookkeeping member a reconciling node.
    assert _pattern("!~*") == WHOLE.replace(r"\b", r"\y")
    assert _pattern("~*") == BOOKKEEPING.replace(r"\b", r"\y")
