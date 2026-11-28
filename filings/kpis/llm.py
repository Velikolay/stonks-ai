"""Ask a local model for the KPI figures and guidance a passage states.

The model runs behind an OpenAI-compatible endpoint (llama.cpp's
``llama-server`` on the Mac and the GPU server alike; Ollama or vLLM also
serve one), reached with the ``openai`` client: ``KPI_LLM_BASE_URL`` and
``KPI_LLM_MODEL``. ``KPI_LLM_EXTRA_BODY`` is JSON merged into every request,
for what a model needs said to it: Qwen3 answers four times faster with
``{"chat_template_kwargs": {"enable_thinking": false}}``. Output is
constrained to a JSON schema, and every answer
is cached on disk by document, chunk, prompt version and model, so a re-run
asks nothing it has asked before. Nothing downstream depends on the cache:
accepted results live in ``kpi-extracted-facts.csv``.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence

logger = logging.getLogger(__name__)

#: Bump when the prompt or schema changes, so cached answers are not reused.
PROMPT_VERSION = 3
#: Characters per chunk; a chunk and the prompt fit an 8k-token context.
CHUNK_CHARS = 9000
CHUNK_OVERLAP = 600

#: Most facts one passage may yield, and the room an answer gets. Both stop a
#: model that repeats itself from filling the server's context.
MAX_FACTS = 12
DEFAULT_MAX_TOKENS = 2000


class ModelError(Exception):
    """The model's answer to one passage cannot be used."""


#: Requests in flight at once. llama-server's slots share its context
#: (``--ctx-size``), and a passage with its answer needs about 6,000 tokens,
#: so the default 16,384 holds two.
DEFAULT_PARALLEL = 2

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
    #: 1 or 2 for a figure covering the first or second half of the year.
    fiscal_half: Optional[int]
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
                "maxItems": MAX_FACTS,
                "items": {
                    "type": "object",
                    "properties": {
                        "kpi": {"type": "string", "enum": list(kpis)},
                        "kind": {"type": "string", "enum": ["actual", "guidance"]},
                        "fiscal_year": {"type": "integer"},
                        "fiscal_quarter": {"type": ["integer", "null"]},
                        "fiscal_half": {"type": ["integer", "null"]},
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
                        "fiscal_half",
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
- The measure must be the KPI itself. A similar measure does not count: an
  operating margin is not a gross margin, revenue growth is not revenue, an
  audience size is not a membership count. When unsure, leave it out.
- Every fact needs a number that the quote prints. No number, no fact.
- Ignore tables of analyst estimates or consensus figures, and rows of
  numbers without a sentence around them.
- kind "actual" is a result for a past period; "guidance" is a forecast,
  outlook, target or expected range for a future period.
- fiscal_quarter is 1-4 for a quarter, null otherwise. fiscal_half is 1 or 2
  for a figure covering the first or second half of a year ("in the first
  half of 2026, members watched 97 billion hours"), null otherwise. Both null
  means the full fiscal year.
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
            half = f.get("fiscal_half")
            if half is not None and (int(half) not in (1, 2) or quarter is not None):
                continue
            low, high = _decimal(f.get("low")), _decimal(f.get("high"))
            # A range has no point: a model asked not to compute still
            # offers the midpoint, which no document prints.
            value = _decimal(f.get("value"))
            if low is not None and high is not None:
                value = None
                if low == high:
                    value, low, high = low, None, None
            if value is None and low is None and high is None:
                continue
            proposals.append(
                Proposal(
                    kpi=f["kpi"],
                    kind=f["kind"],
                    fiscal_year=int(f["fiscal_year"]),
                    fiscal_quarter=int(quarter) if quarter is not None else None,
                    fiscal_half=int(half) if half is not None else None,
                    value=value,
                    low=low,
                    high=high,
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
    client = OpenAI(
        base_url=url,
        api_key=os.getenv("KPI_LLM_API_KEY") or "none",
        # A local server's errors (context exceeded) do not pass on a retry.
        max_retries=0,
    )
    extra_body = json.loads(os.getenv("KPI_LLM_EXTRA_BODY") or "null")
    max_tokens = int(os.getenv("KPI_LLM_MAX_TOKENS") or DEFAULT_MAX_TOKENS)

    def ask(text: str, json_schema: dict[str, Any]) -> dict[str, Any]:
        response = client.chat.completions.create(
            model=name,
            temperature=0,
            messages=[{"role": "user", "content": text}],
            response_format={
                "type": "json_schema",
                "json_schema": {"name": "kpi_facts", "schema": json_schema},
            },
            max_tokens=max_tokens,
            extra_body=extra_body,
        )
        choice = response.choices[0]
        if choice.finish_reason == "length":
            # A model can repeat one fact until it runs out of room; half an
            # answer is not an answer.
            raise ModelError(f"answer cut off at {max_tokens} tokens")
        try:
            parsed: dict[str, Any] = json.loads(choice.message.content or "{}")
        except ValueError as e:
            raise ModelError(f"answer is not JSON: {e}") from e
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
            f"{PROMPT_VERSION}|{self.model}|{os.getenv('KPI_LLM_EXTRA_BODY') or ''}|"
            f"{json.dumps(json_schema, sort_keys=True)}|"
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
    prompts = [
        prompt(company, kpis, document_period, published, passage)
        for passage in chunks(text)
    ]
    # llama-server answers several requests at once (its slots); the answers
    # come back in chunk order whatever order they finish in.
    workers = max(1, int(os.getenv("KPI_LLM_PARALLEL") or DEFAULT_PARALLEL))

    def answer_of(text_: str) -> Optional[dict[str, Any]]:
        try:
            return ask(text_, json_schema)
        except Exception as e:  # noqa: BLE001
            logger.info("Passage failed, to be retried alone: %s", e)
            return None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        answers = list(pool.map(answer_of, prompts))
    for index, answer in enumerate(answers):
        if answer is None:
            # llama-server's slots share one context, so passages sent
            # together can overflow it where each alone fits. A passage
            # that still fails alone costs that passage, not the document;
            # failures are not cached, so a re-run tries them again.
            try:
                answer = ask(prompts[index], json_schema)
            except Exception as e:  # noqa: BLE001
                logger.warning("Passage %s skipped: %s", index + 1, e)
                continue
        yield from parse_answer(answer, names)
