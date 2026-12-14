"""Which package may import which (AGENTS.md, "Layers").

Every module of ``filings/`` belongs to one layer:

- core: what every pipeline shares and nothing in particular owns (the
  table registry, database helpers, fiscal periods, models, currency
  conversion). It imports only core.
- storage: the database access the API and the loaders use. Core and
  storage only.
- sources: what reads a filing, a document or a rate from outside (the
  parsers, the documents layer, the XBRL loader, the stock-split
  library). Core, storage and other sources, with no cycle between two
  source packages.
- pipelines: the statements, the KPIs and the splits. Core, sources and
  their own modules; another pipeline only through its published module.
- composition: what runs the pipelines or serves them (the refresh
  pipeline and CLI, the scripts, the API). Anything.

A module is placed by its longest prefix in :data:`LAYERS`, late imports
inside functions included. A crossing the rules refuse fails the test
unless :data:`ALLOWED` lists it with the change that removes it, and an
entry that no longer matches any import fails too, so the list only
shrinks.
"""

from __future__ import annotations

import ast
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
PIPELINES = (STATEMENTS, KPIS, SPLITS)

#: Module prefix -> layer; the longest prefix that matches wins.
LAYERS: dict[str, str] = {
    "filings.core": CORE,
    "filings.pg_schemas": CORE,
    "filings.fiscal_periods": CORE,
    "filings.company_ids": CORE,
    "filings.models": CORE,
    "filings.exchange_rates": CORE,
    "filings.fx": CORE,
    # Core that still lives under filings/refresh.
    "filings.refresh.io": CORE,
    "filings.refresh.inputs": CORE,
    "filings.refresh.rules.ids": CORE,
    "filings.db": STORAGE,
    "filings.kpis.facts_store": STORAGE,
    "filings.parsers": SOURCES,
    "filings.documents": SOURCES,
    "filings.sec_xbrl_filings_loader": SOURCES,
    "filings.splits": SOURCES,
    "filings.refresh.stages": STATEMENTS,
    "filings.refresh.rules": STATEMENTS,
    "filings.refresh.records": STATEMENTS,
    "filings.refresh.published": STATEMENTS,
    "filings.refresh.stages.kpis": KPIS,
    "filings.kpis": KPIS,
    "filings": COMPOSITION,
    "filings.refresh": COMPOSITION,
    "filings.scripts": COMPOSITION,
    "api": COMPOSITION,
    "app": COMPOSITION,
}

#: The one module of each pipeline another pipeline may import.
PUBLISHED: dict[str, tuple[str, ...]] = {
    STATEMENTS: ("filings.refresh.published",),
    KPIS: (),
    SPLITS: (),
}

ALLOWED_FROM: dict[str, frozenset[str]] = {
    CORE: frozenset({CORE}),
    STORAGE: frozenset({CORE, STORAGE}),
    SOURCES: frozenset({CORE, STORAGE, SOURCES}),
    **{p: frozenset({CORE, SOURCES, p}) for p in PIPELINES},
    COMPOSITION: frozenset({CORE, STORAGE, SOURCES, COMPOSITION, *PIPELINES}),
}

#: Crossings the rules refuse that are still in the code: (importer prefix,
#: imported prefix) -> the change that removes it.
ALLOWED: dict[tuple[str, str], str] = {
    ("filings.db", "filings.refresh"): (
        "the database layer wraps refresh_companies; its callers call it directly"
    ),
    ("filings.db.dimension_breakdowns", "filings.refresh.rules.periods"): (
        "the annual form types come from fiscal_periods"
    ),
    ("filings.refresh.inputs", "filings.refresh.published"): (
        "the engine is given the published frames instead of importing them"
    ),
    ("filings.splits.reprints", "filings.refresh.rules.facts"): (
        "SHARE_CLASS_AXES moves beside local_name in the parser's concepts"
    ),
    ("filings.refresh.stages.kpis.calendar", "filings.refresh.rules.periods"): (
        "calendar_of moves to core"
    ),
}

#: Source packages that import each other today -> the change that ends it.
ALLOWED_CYCLES: dict[frozenset[str], str] = {
    frozenset({"filings.documents", "filings.parsers"}): (
        "decode moves from the documents' text module to the parsers"
    ),
}


def module_name(path: Path) -> str:
    parts = list(path.relative_to(ROOT).with_suffix("").parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def sources() -> dict[str, Path]:
    paths = [*(ROOT / "filings").rglob("*.py"), *(ROOT / "api").rglob("*.py")]
    paths.append(ROOT / "app.py")
    return {module_name(p): p for p in paths if "__pycache__" not in p.parts}


MODULES = sources()


def _resolve(name: str) -> Optional[str]:
    """The module ``name`` imports: ``from a.b import c`` is ``a.b.c`` when
    that is a module, else ``a.b``."""
    while name and name not in MODULES:
        name = name.rpartition(".")[0]
    return name or None


def imports(module: str) -> Iterator[tuple[str, int]]:
    """Each ``filings`` module ``module`` imports, with its line."""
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
        for name in names:
            if name.startswith(("filings", "api")):
                target = _resolve(name)
                if target and target != module:
                    yield target, node.lineno


def layer(module: str) -> str:
    best = max(
        (p for p in LAYERS if module == p or module.startswith(p + ".")), key=len
    )
    return LAYERS[best]


def _prefixed(module: str, prefix: str) -> bool:
    return module == prefix or module.startswith(prefix + ".")


def _refused(importer: str, imported: str) -> bool:
    source, target = layer(importer), layer(imported)
    if target in ALLOWED_FROM[source]:
        return False
    if source in PIPELINES and target in PIPELINES:
        return not any(_prefixed(imported, p) for p in PUBLISHED[target])
    return True


def _allowed_by(importer: str, imported: str) -> Optional[tuple[str, str]]:
    """The most specific entry of :data:`ALLOWED` that covers the import."""
    keys = [
        key
        for key in ALLOWED
        if _prefixed(importer, key[0]) and _prefixed(imported, key[1])
    ]
    return max(keys, key=lambda k: (len(k[0]), len(k[1])), default=None)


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
    for module in MODULES:
        assert layer(module) in ALLOWED_FROM, module


def test_imports_follow_the_layers():
    unexplained = [
        f"{MODULES[m].relative_to(ROOT)}:{line} ({layer(m)}) imports {i} ({layer(i)})"
        for m, i, line in crossings()
        if _allowed_by(m, i) is None
    ]
    assert not unexplained, "\n".join(unexplained)


def test_every_allowed_crossing_is_still_there():
    used = {_allowed_by(m, i) for m, i, _ in crossings()}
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


def test_no_two_source_packages_import_each_other():
    edges = _source_edges()
    cycles = {frozenset({a, b}) for a, b in edges if (b, a) in edges}
    assert cycles <= set(ALLOWED_CYCLES), sorted(
        map(sorted, cycles - set(ALLOWED_CYCLES))
    )
    stale = set(ALLOWED_CYCLES) - cycles
    assert not stale, "remove from ALLOWED_CYCLES: " + str(sorted(map(sorted, stale)))
