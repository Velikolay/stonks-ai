"""Business-description similarity, the method of Hoberg and Phillips' TNIC.

Hoberg and Phillips (Journal of Political Economy, 2016) score every pair of
firms, year by year, by the words of their 10-K business descriptions. A firm
is the set of words its Item 1 uses, less the common and the geographic ones,
as a vector of unit length, and a pair's score is the cosine of the two. TNIC-3
calls a pair related above the score that relates 2.05% of all pairs, the
share of pairs that have a three-digit SIC code in common. A firm's peers are
its own list for the year and are not transitive (docs/entity-graph.md,
Description similarity).

Here a firm's words are every alphabetic word of three letters or more that
is no function word and no place name: no part-of-speech dictionary picks the
nouns, as the paper's does. A word used by more than a quarter of the firms is
common and counts for no one, and a word only one firm uses scores no pair
but still lengthens its vector. The vectors are binary, as TNIC builds them,
or counts weighted by rarity (TF-IDF); the trial measures both.

The pairs are scored as one matrix product, a slice of the vocabulary at a
time, so a universe of thousands of firms fits in memory: 6,000 firms take a
144 MB matrix of scores.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from dataclasses import dataclass
from typing import Iterable, Mapping, Sequence

import numpy as np

#: Words that say nothing of a business.
FUNCTION_WORDS = frozenset(
    """the and for that with are was were this from have has had not but our its
    their which will may can also other such any all more than these those into
    over under been being would could should they them his her she him who whom
    whose what when where why how each both some most many much few own same upon
    about above below between through during before after while because there
    here then only very including include includes included use used using uses
    well new one two three four five six seven eight nine ten first second third
    per among within without however therefore addition certain various further
    either neither whether you your yours ours itself themselves does did doing
    done get gets got make makes made via etc""".split()
)

#: Place names, standing in for the paper's list of geographic words: the
#: countries and regions, the U.S. states, and the words of their names no
#: ordinary word shares.
GEOGRAPHY = frozenset(
    """united states america american americas europe european asia asian pacific
    africa african middle east latin north south west western eastern northern
    southern central international global worldwide world kingdom emirates
    arabia saudi zealand lanka rica salvador
    afghanistan albania algeria andorra angola argentina armenia australia austria
    azerbaijan bahamas bahrain bangladesh barbados belarus belgium belize benin
    bermuda bhutan bolivia bosnia botswana brazil brunei bulgaria burundi cambodia
    cameroon canada chad chile china chinese colombia congo croatia cuba cyprus
    czech denmark djibouti dominican ecuador egypt eritrea estonia eswatini
    ethiopia fiji finland france french gabon gambia georgia germany german ghana
    greece guatemala guinea guyana haiti honduras hong kong hungary iceland india
    indian indonesia iran iraq ireland irish israel italy italian jamaica japan
    japanese jordan kazakhstan kenya korea korean kosovo kuwait laos latvia lebanon
    lesotho liberia libya liechtenstein lithuania luxembourg macau madagascar
    malawi malaysia maldives mali malta mauritius mexico mexican moldova monaco
    mongolia montenegro morocco mozambique myanmar namibia nepal netherlands dutch
    nicaragua niger nigeria norway oman pakistan panama paraguay peru philippines
    poland portugal puerto qatar romania russia russian rwanda senegal serbia
    seychelles singapore slovakia slovenia somalia spain spanish sudan suriname
    sweden swedish switzerland swiss syria taiwan tajikistan tanzania thailand
    togo tonga trinidad tobago tunisia turkey uganda ukraine uruguay uzbekistan
    venezuela vietnam yemen zambia zimbabwe britain british england scotland wales
    alabama alaska arizona arkansas california colorado connecticut delaware
    florida hawaii idaho illinois indiana iowa kansas kentucky louisiana maine
    maryland massachusetts michigan minnesota mississippi missouri montana
    nebraska nevada hampshire jersey york carolina dakota ohio oklahoma oregon
    pennsylvania rhode tennessee texas utah vermont virginia washington wisconsin
    wyoming columbia""".split()
)

WORD = re.compile(r"[A-Za-z]{3,}")

#: TNIC's common-word rule: a word used by more than this share of the firms.
COMMON_SHARE = 0.25
#: TNIC-3's share of related pairs: as many as share a three-digit SIC code.
RELATED_SHARE = 0.0205


def words(text: str) -> Counter[str]:
    """A description's words and how often each is used, lower case, with the
    function words and the place names left out."""
    found = Counter(w.lower() for w in WORD.findall(text))
    for w in list(found):
        if w in FUNCTION_WORDS or w in GEOGRAPHY:
            del found[w]
    return found


@dataclass(frozen=True)
class Scores:
    """Every pair's score over one universe of firms."""

    #: The firms, in the order of the matrix.
    firms: tuple[str, ...]
    #: The cosine of each pair; the diagonal is 1 where a firm has words.
    matrix: np.ndarray
    #: How many firms use each word.
    document_frequency: Mapping[str, int]
    #: The words that count: used by two firms or more, and by no more
    #: than ``COMMON_SHARE`` of them.
    vocabulary: frozenset[str]

    def index(self, firm: str) -> int:
        return self.firms.index(firm)

    def score(self, a: str, b: str) -> float:
        return float(self.matrix[self.index(a), self.index(b)])

    def pair_scores(self) -> np.ndarray:
        """The score of each pair once, the diagonal left out."""
        upper = np.triu_indices(len(self.firms), k=1)
        return self.matrix[upper]

    def threshold(self, share: float = RELATED_SHARE) -> float:
        """The score above which ``share`` of all pairs lie."""
        pairs = self.pair_scores()
        return float(np.quantile(pairs, 1 - share)) if pairs.size else math.nan

    def nearest(self, firm: str, count: int) -> list[tuple[str, float]]:
        """The firm's ``count`` nearest firms, best first."""
        row = self.matrix[self.index(firm)].copy()
        row[self.index(firm)] = -1.0
        order = np.argsort(-row, kind="stable")[:count]
        return [(self.firms[i], float(row[i])) for i in order]

    def shared_words(
        self,
        a: str,
        b: str,
        descriptions: Mapping[str, Counter[str]],
        count: int = 8,
    ) -> list[str]:
        """The words two firms have in common that weigh most: the rarest."""
        both = (set(descriptions[a]) & set(descriptions[b])) & self.vocabulary
        return sorted(both, key=lambda w: (self.document_frequency[w], w))[:count]


def score(
    descriptions: Mapping[str, Counter[str]],
    *,
    weighted: bool = False,
    common_share: float = COMMON_SHARE,
    frequency_from: Mapping[str, Counter[str]] | None = None,
    chunk: int = 4096,
) -> Scores:
    """Score every pair of the firms' descriptions.

    ``frequency_from`` takes the word counts of another universe, as the
    segments do with the filers': which words are common, and how rare each
    is, come from it, and the firms scored are ``descriptions``.
    """
    firms = tuple(sorted(descriptions))
    universe = frequency_from if frequency_from is not None else descriptions
    size = len(universe)
    df: Counter[str] = Counter()
    for counts in universe.values():
        df.update(counts.keys())
    limit = common_share * size
    vocabulary = frozenset(w for w, n in df.items() if n <= limit)
    # A word no other firm of the scored set uses scores no pair, but it
    # lengthens its firm's vector: each firm's norm is over all its words.
    scored_df: Counter[str] = Counter()
    for counts in descriptions.values():
        scored_df.update(w for w in counts if w in vocabulary)
    shared = sorted(w for w, n in scored_df.items() if n >= 2)
    column = {w: i for i, w in enumerate(shared)}

    def weight(word: str, count: int) -> float:
        if not weighted:
            return 1.0
        return (1.0 + math.log(count)) * math.log(size / df[word])

    norms = np.zeros(len(firms), dtype=np.float64)
    rows: list[int] = []
    cols: list[int] = []
    values: list[float] = []
    for row, firm in enumerate(firms):
        total = 0.0
        for w, c in descriptions[firm].items():
            if w not in vocabulary:
                continue
            v = weight(w, c)
            total += v * v
            if w in column:
                rows.append(row)
                cols.append(column[w])
                values.append(v)
        norms[row] = math.sqrt(total)
    order = np.argsort(np.asarray(cols, dtype=np.int64), kind="stable")
    row_at = np.asarray(rows, dtype=np.int64)[order]
    col_at = np.asarray(cols, dtype=np.int64)[order]
    value_at = np.asarray(values, dtype=np.float32)[order]
    matrix = np.zeros((len(firms), len(firms)), dtype=np.float32)
    for start in range(0, len(shared), chunk):
        width = min(chunk, len(shared) - start)
        lo, hi = np.searchsorted(col_at, [start, start + width])
        block = np.zeros((len(firms), width), dtype=np.float32)
        block[row_at[lo:hi], col_at[lo:hi] - start] = value_at[lo:hi]
        matrix += block @ block.T
    with np.errstate(divide="ignore", invalid="ignore"):
        scale = np.where(norms > 0, 1.0 / norms, 0.0).astype(np.float32)
    matrix *= scale[:, None]
    matrix *= scale[None, :]
    np.fill_diagonal(matrix, np.where(norms > 0, 1.0, 0.0))
    return Scores(firms, matrix, df, vocabulary)


def auc(scores: Sequence[float], positive: Iterable[bool]) -> float:
    """The chance that a positive pair outscores a negative one (0.5 is
    chance), ties counting half."""
    marks = list(positive)
    pos = sorted(s for s, p in zip(scores, marks) if p)
    neg = sorted(s for s, p in zip(scores, marks) if not p)
    if not pos or not neg:
        return math.nan
    neg_array = np.asarray(neg)
    wins = 0.0
    for s in pos:
        below = np.searchsorted(neg_array, s, side="left")
        equal = np.searchsorted(neg_array, s, side="right") - below
        wins += below + 0.5 * equal
    return wins / (len(pos) * len(neg))
