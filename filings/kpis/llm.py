"""Ask a local model for the KPI figures and guidance a passage states.

The model runs behind an OpenAI-compatible endpoint (llama.cpp's
``llama-server`` on the Mac and the GPU server alike; Ollama or vLLM also
serve one), reached with the ``openai`` client: ``KPI_LLM_BASE_URL`` and
``KPI_LLM_MODEL``. Output is constrained to a JSON schema, and every answer
is cached on disk by document, chunk, prompt version and model, so a re-run
asks nothing it has asked before. Nothing downstream depends on the cache:
accepted results live in ``kpi-extracted-facts.csv``.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence

#: Bump when the prompt or schema changes, so cached answers are not reused.
PROMPT_VERSION = 1
#: Characters per chunk; a chunk and the prompt fit an 8k-token context.
CHUNK_CHARS = 9000
CHUNK_OVERLAP = 600

DEFAULT_CACHE = Path.home() / ".edgar" / "_kpi_llm"


@dataclass(frozen=True)
class KpiSpec:
    kpi: str
    label: str
    unit: str
    aggregation: str
    description: str = ""


@dataclass(frozen=True)
class Proposal:
    kpi: str
    kind: str
    fiscal_year: int
    fiscal_quarter: Optional[int]
    value: Optional[Decimal]
    low: Optional[Decimal]
    high: Optional[Decimal]
    scale: str
    quote: str


def schema(kpis: Sequence[str]) -> dict[str, Any]:
    number = {"type": ["number", "null"]}
    return {
        "type": "object",
        "properties": {
            "facts": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "kpi": {"type": "string", "enum": list(kpis)},
                        "kind": {"type": "string", "enum": ["actual", "guidance"]},
                        "fiscal_year": {"type": "integer"},
                        "fiscal_quarter": {"type": ["integer", "null"]},
                        "value": number,
                        "low": number,
                        "high": number,
                        "scale": {
                            "type": "string",
                            "enum": ["units", "thousands", "millions", "billions"],
                        },
                        "quote": {"type": "string"},
                    },
                    "required": [
                        "kpi",
                        "kind",
                        "fiscal_year",
                        "fiscal_quarter",
                        "value",
                        "low",
                        "high",
                        "scale",
                        "quote",
                    ],
                },
            }
        },
        "required": ["facts"],
    }


def prompt(
    company: str,
    kpis: Sequence[KpiSpec],
    document_period: str,
    published: str,
    passage: str,
) -> str:
    catalog = "\n".join(
        f"- {k.kpi}: {k.label} ({k.unit}, {k.aggregation})"
        + (f". {k.description}" if k.description else "")
        for k in kpis
    )
    return f"""You extract reported figures and guidance from a {company} document.

The document was published on {published} and reports on {document_period}.
Fiscal periods are {company}'s own fiscal years and quarters.

KPIs to look for:
{catalog}

Rules:
- Report only figures the passage states explicitly for one of the KPIs above.
- kind "actual" is a result for a past period; "guidance" is a forecast,
  outlook, target or expected range for a future period.
- fiscal_quarter is 1-4 for a quarter, null for a full fiscal year.
- For an actual put the number in value. For guidance put a range in low and
  high, a single figure in value.
- scale is how the number is printed: "$73-76 billion" is low 73, high 76,
  scale billions. Do not multiply.
- Percentages are numbers in percent (12.5 for 12.5%), scale units.
- quote is the exact sentence or clause from the passage that states the
  figure, copied character for character, at most 300 characters.
- Do not report growth rates for a KPI measured in currency or counts, and do
  not compute anything. If nothing qualifies return an empty list.

Passage:
\"\"\"
{passage}
\"\"\"
"""


def chunks(text: str) -> list[str]:
    """Overlapping chunks that break at sentence ends where possible."""
    out = []
    start = 0
    while start < len(text):
        end = min(len(text), start + CHUNK_CHARS)
        if end < len(text):
            cut = text.rfind(". ", start + CHUNK_CHARS // 2, end)
            if cut > 0:
                end = cut + 1
        out.append(text[start:end])
        if end >= len(text):
            break
        start = max(end - CHUNK_OVERLAP, start + 1)
    return out


def _decimal(value: Any) -> Optional[Decimal]:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def parse_answer(answer: dict[str, Any], kpis: set[str]) -> list[Proposal]:
    proposals = []
    for f in answer.get("facts") or []:
        try:
            if f["kpi"] not in kpis or f["kind"] not in ("actual", "guidance"):
                continue
            quarter = f.get("fiscal_quarter")
            if quarter is not None and not 1 <= int(quarter) <= 4:
                continue
            proposals.append(
                Proposal(
                    kpi=f["kpi"],
                    kind=f["kind"],
                    fiscal_year=int(f["fiscal_year"]),
                    fiscal_quarter=int(quarter) if quarter is not None else None,
                    value=_decimal(f.get("value")),
                    low=_decimal(f.get("low")),
                    high=_decimal(f.get("high")),
                    scale=str(f.get("scale") or "units"),
                    quote=str(f.get("quote") or "").strip(),
                )
            )
        except (KeyError, TypeError, ValueError):
            continue
    return proposals


#: A callable that takes a prompt and a JSON schema and returns the parsed JSON.
Ask = Callable[[str, dict[str, Any]], dict[str, Any]]


def openai_ask(base_url: Optional[str] = None, model: Optional[str] = None) -> Ask:
    """An :data:`Ask` over an OpenAI-compatible server with JSON-schema output."""
    from openai import OpenAI

    url = base_url or os.getenv("KPI_LLM_BASE_URL") or "http://localhost:8080/v1"
    name = model or os.getenv("KPI_LLM_MODEL") or "local"
    client = OpenAI(base_url=url, api_key=os.getenv("KPI_LLM_API_KEY") or "none")

    def ask(text: str, json_schema: dict[str, Any]) -> dict[str, Any]:
        response = client.chat.completions.create(
            model=name,
            temperature=0,
            messages=[{"role": "user", "content": text}],
            response_format={
                "type": "json_schema",
                "json_schema": {"name": "kpi_facts", "schema": json_schema},
            },
        )
        content = response.choices[0].message.content or "{}"
        parsed: dict[str, Any] = json.loads(content)
        return parsed

    return ask


class CachedAsk:
    """An :data:`Ask` whose answers are kept on disk per prompt and model."""

    def __init__(self, ask: Ask, model: str, root: Optional[Path] = None) -> None:
        self.ask = ask
        self.model = model
        configured = os.getenv("KPI_LLM_CACHE")
        self.root = root or (Path(configured) if configured else DEFAULT_CACHE)

    def __call__(self, text: str, json_schema: dict[str, Any]) -> dict[str, Any]:
        key = hashlib.sha256(
            f"{PROMPT_VERSION}|{self.model}|{json.dumps(json_schema, sort_keys=True)}|"
            f"{text}".encode()
        ).hexdigest()
        path = self.root / key[:2] / f"{key}.json"
        if path.exists():
            cached: dict[str, Any] = json.loads(path.read_text())
            return cached
        answer = self.ask(text, json_schema)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(answer))
        return answer


def propose(
    ask: Ask,
    company: str,
    kpis: Sequence[KpiSpec],
    document_period: str,
    published: str,
    text: str,
) -> Iterable[Proposal]:
    """Every proposal the model makes over a document's chunks."""
    json_schema = schema([k.kpi for k in kpis])
    names = {k.kpi for k in kpis}
    for passage in chunks(text):
        answer = ask(
            prompt(company, kpis, document_period, published, passage), json_schema
        )
        yield from parse_answer(answer, names)
