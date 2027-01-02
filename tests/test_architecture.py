"""Which package may import which (AGENTS.md, "Layers").

Every module of ``filings/`` belongs to one layer:

- core: what every pipeline shares and nothing in particular owns (the
  table registry, database helpers, fiscal periods, models, currency
  conversion). It imports only core.
- storage: the database access the API and the loaders use. Core and
  storage only.
- sources: what reads a filing, a document or a rate from outside (the
  parsers, the documents layer, the XBRL loader, the stock-split
  library, market data). Core, storage and other sources, with no cycle between two
  source packages.
- pipelines: the statements, the KPIs, the splits and the prices. Core,
  sources and their own modules; another pipeline only through its
  published module.
- composition: what runs the pipelines or serves them (the refresh
  pipeline and CLI, the scripts, the API). Anything.

A module is placed by its longest prefix in :data:`LAYERS`; one that
matches none fails the test, so a new package is placed on purpose. Every
import counts, late ones inside functions included. A crossing the rules
refuse fails the test unless :data:`ALLOWED` lists that exact pair of
modules with the change that removes it, and an entry that no longer
matches an import fails too, so the list only shrinks. Cycles among source
packages are listed the same way in :data:`ALLOWED_CYCLES`.

"""

from __future__ import annotations

import ast
import subprocess
import sys
from functools import cache
from pathlib import Path
from typing import Iterator, Optional

ROOT = Path(__file__).resolve().parents[1]

CORE = "core"
STORAGE = "storage"
SOURCES = "sources"
COMPOSITION = "composition"
STATEMENTS = "statements"
KPIS = "kpis"
SPLITS = "splits"
PRICES = "prices"
ESTIMATES = "estimates"
RATIOS = "ratios"
GRAPH = "graph"
PIPELINES = (STATEMENTS, KPIS, SPLITS, PRICES, ESTIMATES, RATIOS, GRAPH)

#: Module prefix -> layer; the longest prefix that matches wins.
LAYERS: dict[str, str] = {
    "filings.core": CORE,
    "filings.pg_schemas": CORE,
    "filings.fiscal_periods": CORE,
    "filings.company_ids": CORE,
    "filings.models": CORE,
    "filings.exchange_rates": CORE,
    "filings.market": SOURCES,
    "filings.market.prices.stages": PRICES,
    "filings.market.estimates.stages": ESTIMATES,
    "filings.fx": CORE,
    "filings.db": STORAGE,
    "filings.kpis.facts_store": STORAGE,
    "filings.parsers": SOURCES,
    "filings.documents": SOURCES,
    "filings.entities": SOURCES,
    "filings.sec_xbrl_filings_loader": SOURCES,
    "filings.splits": SOURCES,
    "filings.refresh.stages": STATEMENTS,
    "filings.refresh.rules": STATEMENTS,
    "filings.refresh.records": STATEMENTS,
    "filings.refresh.published": STATEMENTS,
    "filings.kpis": KPIS,
    "filings.splits.stages": SPLITS,
    "filings.ratios": RATIOS,
    "filings.graph": GRAPH,
    "filings.graph.mentions_store": STORAGE,
    "filings.graph.links_store": STORAGE,
    # Composition, each module or package named: a new module elsewhere in
    # filings/ or filings/refresh/ has no layer until it is given one.
    "filings": COMPOSITION,
    "filings.refresh": COMPOSITION,
    "filings.refresh.pipeline": COMPOSITION,
    "filings.refresh.__main__": COMPOSITION,
    "filings.refresh.parity": COMPOSITION,
    "filings.scripts": COMPOSITION,
    "api": COMPOSITION,
    "app": COMPOSITION,
}

#: Modules that take their layer from :data:`LAYERS` only by their exact
#: name, not as a prefix of others.
EXACT = frozenset({"filings", "filings.refresh"})

#: The one module of each pipeline another pipeline may import.
PUBLISHED: dict[str, tuple[str, ...]] = {
    STATEMENTS: ("filings.refresh.published",),
    KPIS: (),
    SPLITS: (),
    PRICES: (),
    ESTIMATES: (),
    RATIOS: (),
    GRAPH: (),
}

ALLOWED_FROM: dict[str, frozenset[str]] = {
    CORE: frozenset({CORE}),
    STORAGE: frozenset({CORE, STORAGE}),
    SOURCES: frozenset({CORE, STORAGE, SOURCES}),
    **{p: frozenset({CORE, SOURCES, p}) for p in PIPELINES},
    COMPOSITION: frozenset({CORE, STORAGE, SOURCES, COMPOSITION, *PIPELINES}),
}

#: Crossings the rules refuse that are still in the code: (importing module,
#: imported module) -> the change that removes it.
ALLOWED: dict[tuple[str, str], str] = {}

#: Source packages that import each other today, directly or round a longer
#: cycle -> the change that ends it.
ALLOWED_CYCLES: dict[frozenset[str], str] = {}


def module_name(path: Path) -> str:
    parts = list(path.relative_to(ROOT).with_suffix("").parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def python_files() -> dict[str, Path]:
    paths = [*(ROOT / "filings").rglob("*.py"), *(ROOT / "api").rglob("*.py")]
    paths.append(ROOT / "app.py")
    return {module_name(p): p for p in paths if "__pycache__" not in p.parts}


MODULES = python_files()


def _resolve(name: str) -> Optional[str]:
    """The module ``name`` imports: ``from a.b import c`` is ``a.b.c`` when
    that is a module, else ``a.b``."""
    while name and name not in MODULES:
        name = name.rpartition(".")[0]
    return name or None


@cache
def imports(module: str) -> tuple[tuple[str, int], ...]:
    """Each ``filings`` module ``module`` imports, once per statement, with
    its line."""
    return tuple(_imports(module))


def _imports(module: str) -> Iterator[tuple[str, int]]:
    path = MODULES[module]
    package = (
        module.split(".") if path.name == "__init__.py" else module.split(".")[:-1]
    )
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package[: len(package) - node.level + 1]
                origin = ".".join([*base, *([node.module] if node.module else [])])
            else:
                origin = node.module or ""
            names = [f"{origin}.{alias.name}" for alias in node.names]
        else:
            continue
        targets = {
            _resolve(name) for name in names if name.startswith(("filings", "api"))
        }
        for target in sorted(t for t in targets if t and t != module):
            yield target, node.lineno


def layer(module: str) -> Optional[str]:
    """The layer of ``module``, or None when :data:`LAYERS` places it nowhere."""
    matches = [
        p
        for p in LAYERS
        if module == p or (p not in EXACT and module.startswith(p + "."))
    ]
    return LAYERS[max(matches, key=len)] if matches else None


def _prefixed(module: str, prefix: str) -> bool:
    return module == prefix or module.startswith(prefix + ".")


def _refused(importer: str, imported: str) -> bool:
    source, target = layer(importer), layer(imported)
    if source is None or target is None:
        return True  # test_every_module_has_a_layer names it
    if target in ALLOWED_FROM[source]:
        return False
    if source in PIPELINES and target in PIPELINES:
        return not any(_prefixed(imported, p) for p in PUBLISHED[target])
    return True


def crossings() -> list[tuple[str, str, int]]:
    return [
        (module, imported, line)
        for module in sorted(MODULES)
        for imported, line in imports(module)
        if _refused(module, imported)
    ]


def test_the_rules_refuse_what_they_should():
    refused = [
        ("filings.kpis.llm", "filings.refresh.stages.quarterly.rows"),
        ("filings.refresh.stages.yearly", "filings.kpis.clauses"),
        ("filings.parsers.sec_xbrl.parser", "filings.refresh.rules.facts"),
        ("filings.fiscal_periods", "filings.db"),
        ("filings.db.companies", "filings.parsers.sec_xbrl.parser"),
        ("filings.refresh.stages.yearly", "filings.db.companies"),
        ("filings.refresh.rules.facts", "filings.scripts.ingest"),
        ("filings.refresh.stages.splits", "filings.splits.stages"),
        ("filings.splits.stages", "filings.refresh.stages.splits"),
    ]
    allowed = [
        ("filings.kpis.segments", "filings.refresh.published"),
        ("filings.refresh.stages.yearly", "filings.fiscal_periods"),
        ("filings.refresh.stages.splits", "filings.splits.resolve"),
        ("filings.sec_xbrl_filings_loader", "filings.db"),
        ("filings.scripts.ingest", "filings.refresh.stages.yearly"),
    ]
    for importer, imported in refused:
        assert _refused(importer, imported), (importer, imported)
    for importer, imported in allowed:
        assert not _refused(importer, imported), (importer, imported)


def test_every_module_has_a_layer():
    unplaced = sorted(m for m in MODULES if layer(m) not in ALLOWED_FROM)
    assert not unplaced, "give these a layer in LAYERS: " + ", ".join(unplaced)


def test_a_new_module_is_placed_only_on_purpose():
    assert layer("filings.newthing") is None
    assert layer("filings.refresh.newthing") is None
    assert layer("filings.refresh.parity.snapshot") == COMPOSITION
    assert layer("filings.refresh.stages.yearly") == STATEMENTS


def test_imports_follow_the_layers():
    unexplained = [
        f"{MODULES[m].relative_to(ROOT)}:{line} ({layer(m)}) imports {i} ({layer(i)})"
        for m, i, line in crossings()
        if (m, i) not in ALLOWED
    ]
    assert not unexplained, "\n".join(unexplained)


def test_every_allowed_crossing_is_still_there():
    used = {(m, i) for m, i, _ in crossings()}
    stale = [f"{a} -> {b}" for (a, b) in ALLOWED if (a, b) not in used]
    assert not stale, "remove from ALLOWED: " + ", ".join(stale)


def _source_package(module: str) -> Optional[str]:
    if layer(module) != SOURCES:
        return None
    return ".".join(module.split(".")[:2])


def _source_edges() -> set[tuple[str, str]]:
    edges = set()
    for module in MODULES:
        a = _source_package(module)
        for imported, _ in imports(module):
            b = _source_package(imported)
            if a and b and a != b:
                edges.add((a, b))
    return edges


def _cycles(edges: set[tuple[str, str]]) -> set[frozenset[str]]:
    """The packages that reach each other, one set per cycle (Tarjan's
    strongly connected components of more than one package)."""
    graph: dict[str, list[str]] = {}
    for a, b in sorted(edges):
        graph.setdefault(a, []).append(b)
        graph.setdefault(b, [])
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    stack: list[str] = []
    found: set[frozenset[str]] = set()

    def visit(node: str) -> None:
        index[node] = low[node] = len(index)
        stack.append(node)
        for nxt in graph[node]:
            if nxt not in index:
                visit(nxt)
                low[node] = min(low[node], low[nxt])
            elif nxt in stack:
                low[node] = min(low[node], index[nxt])
        if low[node] == index[node]:
            members = set()
            while True:
                member = stack.pop()
                members.add(member)
                if member == node:
                    break
            if len(members) > 1:
                found.add(frozenset(members))

    for node in graph:
        if node not in index:
            visit(node)
    return found


def test_cycles_are_found_round_more_than_two_packages():
    edges = {("a", "b"), ("b", "c"), ("c", "a"), ("c", "d")}
    assert _cycles(edges) == {frozenset({"a", "b", "c"})}
    assert _cycles({("a", "b")}) == set()


def test_no_source_packages_import_each_other_round_a_cycle():
    cycles = _cycles(_source_edges())
    assert cycles <= set(ALLOWED_CYCLES), sorted(
        map(sorted, cycles - set(ALLOWED_CYCLES))
    )
    stale = set(ALLOWED_CYCLES) - cycles
    assert not stale, "remove from ALLOWED_CYCLES: " + str(sorted(map(sorted, stale)))


#: KPI scripts are composition, but they are the KPI pipeline's own tools:
#: they reach the statements only through the published module, as its
#: stages do.
KPI_SCRIPTS = "filings.scripts.kpi_"


def test_kpi_scripts_reach_the_statements_only_through_published():
    leaks = [
        f"{m} imports {i}"
        for m in sorted(MODULES)
        if m.startswith(KPI_SCRIPTS)
        for i, _ in imports(m)
        if layer(i) == STATEMENTS
        and not any(_prefixed(i, p) for p in PUBLISHED[STATEMENTS])
    ]
    assert not leaks, "\n".join(leaks)


def _loaded_by(statement: str) -> set[str]:
    code = f"import sys; {statement}; print(chr(10).join(sorted(sys.modules)))"
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    return set(result.stdout.split())


def test_the_database_layer_loads_no_pipeline():
    """The API and the loaders read through ``filings.db``: importing it
    loads no pipeline, parser, polars or edgartools."""
    loaded = _loaded_by("import filings.db")
    heavy = ("filings.refresh", "filings.parsers", "filings.splits", "polars", "edgar")
    assert not [m for m in loaded if m.startswith(heavy)]


def test_the_package_loads_its_models_only():
    loaded = _loaded_by("import filings")
    assert {m for m in loaded if m.startswith("filings.")} <= {
        m for m in loaded if m.startswith("filings.models")
    }


def test_the_core_loads_no_pipeline():
    """Every pipeline imports core: core alone loads none of them."""
    core = sorted(m for m in MODULES if layer(m) == CORE)
    loaded = _loaded_by("; ".join(f"import {m}" for m in core))
    heavy = ("filings.refresh", "filings.kpis", "filings.splits", "filings.parsers")
    assert not [m for m in loaded if m.startswith(heavy)]


def test_every_pipeline_module_imports_first():
    """Each pipeline module imports on its own in a fresh interpreter, so no
    cycle hides behind the order the suite happens to import them in."""
    from concurrent.futures import ThreadPoolExecutor

    def first_import(module: str) -> Optional[str]:
        result = subprocess.run(
            [sys.executable, "-c", f"import {module}"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            return None
        return f"{module}: {result.stderr.strip().splitlines()[-1]}"

    modules = sorted(m for m in MODULES if layer(m) in PIPELINES)
    with ThreadPoolExecutor(max_workers=8) as pool:
        failed = [f for f in pool.map(first_import, modules) if f]
    assert not failed, "\n".join(failed)


# ---------------------------------------------------------------------------
# The tables each stage reads, by its pipeline's record.

#: Documents tables a statement stage reads, and why. The statements read
#: nothing else of another layer's tables.
STATEMENT_DOCUMENT_READS = {
    ("quarterly_financials", "source_documents"): "the Q4 EPS a 10-K tagged",
    ("quarterly_financials", "document_cells"): "the Q4 EPS a 10-K tagged",
}


def _pipelines():
    from filings.refresh import pipeline

    return pipeline.PIPELINES


def test_each_stage_reads_only_what_its_pipeline_may():
    """A stage reads source tables (``core``, ``raw``, and ``docs`` except
    for the statements), the tables its pipeline wrote before it, and what
    an earlier pipeline publishes. Config comes from its pipeline's record,
    never ``reads``, and nothing reads ``review``."""
    from filings.pg_schemas import SCHEMA_OF

    refused = []
    published: dict[str, str] = {}
    for pipeline in _pipelines():
        own: set[str] = set()
        for stage in pipeline.stages:
            for name in stage.reads:
                schema = SCHEMA_OF.get(name)
                if name in own or schema in ("core", "raw"):
                    continue
                if schema == "docs" and (
                    pipeline.name != "financials"
                    or (stage.name, name) in STATEMENT_DOCUMENT_READS
                ):
                    continue
                if name in published:
                    continue
                refused.append(f"{pipeline.name}.{stage.name} reads {name}")
            own.add(stage.output.name)
        for name in pipeline.publishes:
            published[name] = pipeline.name
    assert not refused, "\n".join(refused)


def test_every_documents_read_of_the_statements_is_still_there():
    statements = next(p for p in _pipelines() if p.name == "financials")
    reads = {(s.name, name) for s in statements.stages for name in s.reads}
    assert set(STATEMENT_DOCUMENT_READS) <= reads


def test_a_pipeline_publishes_its_own_tables_or_frames():
    from filings.refresh.published import VIEWS

    for pipeline in _pipelines():
        outputs = {stage.output.name for stage in pipeline.stages}
        frames = set(VIEWS) if pipeline.name == "financials" else set()
        assert set(pipeline.publishes) <= outputs | frames, pipeline.name
    statements = next(p for p in _pipelines() if p.name == "financials")
    assert set(VIEWS) <= set(statements.publishes)


def test_a_pipeline_follows_only_what_it_reads():
    """``follows`` names earlier pipelines whose published tables or frames
    its stages read, so a refresh that changes them brings it along."""
    pipelines = _pipelines()
    names = [p.name for p in pipelines]
    for n, pipeline in enumerate(pipelines):
        reads = {name for stage in pipeline.stages for name in stage.reads}
        for followed in pipeline.follows:
            assert followed in names[:n], (pipeline.name, followed)
            upstream = pipelines[names.index(followed)]
            assert reads & set(upstream.publishes), (pipeline.name, followed)


def test_each_config_table_is_a_pipeline_input():
    """Config is the override and catalog tables, and the prose facts a
    reader accepted; no pipeline's config is another's output."""
    from filings.pg_schemas import SCHEMA_OF

    for pipeline in _pipelines():
        for table in pipeline.config:
            assert SCHEMA_OF[table.name] in ("config", "raw"), table.name
