import re
from pathlib import Path

from filings.refresh.published import BOOKKEEPING

DIAGNOSTIC = (
    Path(__file__).resolve().parents[3] / "sql" / "diagnostics" / "23_graph.sql"
)


def test_the_diagnostic_leaves_out_the_members_the_node_rule_does():
    # 23's "Revenue members that are no node" lists only lines the graph
    # lacks, so it carries the bookkeeping rule as Postgres reads it (\y for
    # \b): the two must not drift apart.
    text = DIAGNOSTIC.read_text()
    block = re.search(r"member !~\* \((?P<parts>.*?)\n\s*\)", text, re.S)
    assert block is not None
    pattern = "".join(re.findall(r"'([^']*)'", block["parts"]))
    assert pattern == BOOKKEEPING.replace(r"\b", r"\y")
