-- The entity graph (docs/entity-graph.md): each company's nodes in
-- derived.graph_nodes (the company, its segments, product lines, regions and
-- KPI series), every name each goes by in derived.graph_names, and the
-- edges between them in derived.graph_edges, rebuilt by the refresh's graph
-- group from what the statements publish, the KPI tables, the
-- registrants make entities-ingest stores and the accepted mentions of
-- make graph-propose (raw.relationship_mentions, review.relationship_decisions).

\echo '--- Companies with filings and no graph, or a graph off their profile ---'
-- No company node: the graph group has not run since the company was
-- ingested (make refresh COMPANY_IDS=<id>). No SIC code: its registrants'
-- profiles are not stored (make entities-ingest COMPANY_IDS=<id>), or EDGAR
-- gives the registry number of its latest filing none. A SIC code, or a
-- current name of that number, that the graph does not hold: the profile
-- was stored and the graph not rebuilt since (a rebuild that failed, or
-- NO_REFRESH=1); make entities-ingest COMPANY_IDS=<id> rebuilds it. The
-- latest filing is the company node's (nodes.company_node): by filing date,
-- then id, of the filings the refresh reads (no shell's).
WITH latest AS (
    SELECT DISTINCT ON (f.company_id) f.company_id, e.registry, e.number
    FROM core.filings f
    JOIN core.filing_entities e ON e.id = f.filing_entity_id
    WHERE NOT f.is_shell
    ORDER BY f.company_id, f.filing_date DESC, f.id DESC
)
SELECT c.id AS company_id,
       c.name,
       n.id IS NOT NULL AS has_graph,
       n.sic,
       r.sic AS profile_sic,
       r.name AS profile_name,
       (SELECT count(*) FROM core.registrants rr
        JOIN core.filing_entities e ON e.registry = rr.registry AND e.number = rr.number
        WHERE e.company_id = c.id) AS registrants
FROM core.companies c
LEFT JOIN derived.graph_nodes n ON n.company_id = c.id AND n.kind = 'company'
LEFT JOIN latest l ON l.company_id = c.id
LEFT JOIN core.registrants r ON r.registry = l.registry AND r.number = l.number
WHERE EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = c.id AND NOT f.is_shell)
  AND (n.id IS NULL
       OR n.sic IS NULL
       OR n.sic IS DISTINCT FROM r.sic
       OR (r.name IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM derived.graph_names g
           WHERE g.company_id = c.id AND g.node_id = n.id AND lower(g.name) = lower(r.name)
       )))
ORDER BY c.id;

\echo '--- Revenue members that are no node ---'
-- A member of revenue on a segment, product or region cut that no node goes
-- by. The rule leaves out a whole of lines (a total, the whole of the
-- segments: naming.WHOLE) and a member of one fiscal year in no breakdown
-- with no operating income (Apple's one-off adjustments), and a nested
-- split ("Americas - MA") names lines, not one, so this query leaves them
-- out too. A bookkeeping member (corporate, eliminations, hedging,
-- unallocated and reconciling items: published.BOOKKEEPING) is a
-- reconciling node wherever revenue is reported on it. Both patterns are
-- mirrored below with \y for \b, so change each with its mirror. Every row
-- is a line or a reconciling item the graph lacks.
WITH members AS (
    SELECT company_id,
           axis,
           member,
           member ~* (
               'corporate(?! financ)|eliminat|reconcil|unallocated|hedg|intersegment'
               '|reportable segment|^total\y'
               '|^operating segments?$|^equity in (?:net )?(?:income|earnings|loss)'
           ) AS is_reconciling,
           count(DISTINCT fiscal_year) AS years,
           min(fiscal_year) AS first_year,
           max(fiscal_year) AS last_year
    FROM derived.yearly_financials
    WHERE statement = 'Income Statement'
      AND normalized_label = 'Revenue'
      AND axis IN ('Business Segment', 'Geographical', 'Product')
      AND member <> ''
      AND member NOT LIKE '% - %'
      AND value IS NOT NULL
      AND member !~* (
          '^total\y|reportable segment|^operating segments?$'
      )
    GROUP BY company_id, axis, member
)
SELECT *
FROM (
    SELECT m.company_id,
           m.axis,
           m.member,
           m.is_reconciling,
           m.years,
           m.first_year,
           m.last_year,
           EXISTS (
               SELECT 1 FROM derived.dimension_breakdowns b
               WHERE b.company_id = m.company_id
                 AND b.statement = 'Income Statement'
                 AND b.normalized_label = 'Revenue'
                 AND b.axis = m.axis
                 AND (b.parent_member = m.member OR m.member = ANY(b.members))
           ) AS in_breakdown,
           EXISTS (
               SELECT 1 FROM derived.yearly_financials o
               WHERE o.company_id = m.company_id
                 AND o.normalized_label = 'Operating Income'
                 AND o.member = m.member
           ) AS has_operating_income
    FROM members m
    WHERE EXISTS (SELECT 1 FROM derived.graph_nodes g WHERE g.company_id = m.company_id)
      AND NOT EXISTS (
          SELECT 1 FROM derived.graph_names n
          JOIN derived.graph_nodes g ON g.id = n.node_id AND g.company_id = n.company_id
          WHERE n.company_id = m.company_id
            AND g.kind IN ('segment', 'product', 'region', 'reconciling')
            AND lower(n.name) = lower(m.member)
      )
) lacking
WHERE years >= 2 OR in_breakdown OR has_operating_income OR is_reconciling
ORDER BY company_id, axis, member;

\echo '--- KPI lines beside a statement line whose name holds theirs ---'
-- A segment, product line or region only a KPI series names, of the same
-- kind as a node of the statements whose name holds its name as whole words
-- (or the reverse): one line under two names that the naming rules do not
-- join (TSMC's releases' EMEA beside its 20-F's "Europe, the Middle East
-- and Africa" is joined by neither), or two lines (Microsoft's fiscal 2027
-- Devices and Consumer beside its fiscal 2013-2015 segment, "Devices and
-- Consumer (FY2013-FY2015)").
WITH lines AS (
    SELECT company_id, id, kind, name, source, first_year, last_year,
           ' ' || trim(regexp_replace(lower(name), '[^a-z0-9]+', ' ', 'g')) || ' ' AS words
    FROM derived.graph_nodes
    WHERE kind IN ('segment', 'product', 'region')
)
SELECT k.company_id,
       k.kind,
       k.name AS kpi_line,
       k.first_year AS kpi_first_year,
       k.last_year AS kpi_last_year,
       s.name AS statement_line,
       s.first_year AS statement_first_year,
       s.last_year AS statement_last_year
FROM lines k
JOIN lines s
  ON s.company_id = k.company_id
 AND s.kind = k.kind
 AND s.source = 'statements'
 AND (s.words LIKE '%' || k.words || '%' OR k.words LIKE '%' || s.words || '%')
WHERE k.source = 'kpis'
ORDER BY k.company_id, k.kind, k.name, s.name;

\echo '--- KPI series on a cut that measure the company ---'
-- A KPI series split by a segment, product or region member that names no
-- node, so its measures edge goes to the company: a whole of lines whose
-- total names no node ("Total International" beside a node named "Walmart
-- International"), or a name of a line the naming rules do not read as
-- that line's. A whole that is the company's own line ("Total revenues")
-- is right where it is.
SELECT m.company_id,
       m.metric,
       m.axis,
       m.member,
       m.first_year,
       m.last_year
FROM derived.graph_nodes m
JOIN derived.graph_edges e
  ON e.company_id = m.company_id AND e.subject_id = m.id AND e.predicate = 'measures'
JOIN derived.graph_nodes c
  ON c.company_id = e.company_id AND c.id = e.object_id AND c.kind = 'company'
WHERE m.kind = 'metric'
  AND m.member <> ''
  AND m.axis IN ('Business Segment', 'Geographical', 'Product')
ORDER BY m.company_id, m.metric, m.axis, m.member;

\echo '--- Accepted mentions whose name is no entity ---'
-- An accepted competitor or peer whose name no rule of
-- filings/graph/resolve.py resolves, so it is no edge (derived.graph_mentions
-- keeps it with an empty entity). Give the name an alias in
-- entity-aliases.csv where the entity exists (a registrant, an entities.csv
-- row), else pin the counterparty in entities.csv, or alias it to none where
-- the name is no one entity ("regional banks"). A name two entities share
-- ("Meta" beside another issuer keyed "meta") lands here too. An engaged_in
-- mention here names a key activities.csv no longer holds.
--
-- make graph-link COMPANY_IDS=<id> asks the entity linker about each such
-- name (raw.entity_link_proposals): link_entity is the candidate it chose
-- (none for none) and link_status its decision. A name with no link was
-- not asked, or had no candidate. An accepted link is no edge until make
-- graph-links-export writes it to the CSVs and they are loaded and
-- refreshed (make overrides-load, make refresh STAGES=graph).
SELECT g.company_id,
       g.predicate,
       g.object,
       g.ticker,
       g.mentions,
       g.first_year,
       g.last_year,
       l.entity AS link_entity,
       l.entity_name AS link_name,
       l.status AS link_status,
       g.source_url,
       g.quote
FROM (
    SELECT company_id,
           predicate,
           object,
           ticker,
           count(*) AS mentions,
           min(fiscal_year) AS first_year,
           max(fiscal_year) AS last_year,
           (array_agg(source_url ORDER BY published_date DESC, mention_key))[1] AS source_url,
           (array_agg(quote ORDER BY published_date DESC, mention_key))[1] AS quote
    FROM derived.graph_mentions
    WHERE entity = ''
    GROUP BY company_id, predicate, object, ticker
) g
LEFT JOIN LATERAL (
    -- The name's latest proposal: an accepted one first, then one awaiting
    -- review, then a rejected one.
    SELECT p.entity, p.entity_name, COALESCE(d.status, 'proposed') AS status
    FROM raw.entity_link_proposals p
    LEFT JOIN review.entity_link_decisions d ON d.proposal_key = p.proposal_key
    WHERE p.company_id = g.company_id
      AND lower(regexp_replace(btrim(p.name), '\s+', ' ', 'g'))
        = lower(regexp_replace(btrim(g.object), '\s+', ' ', 'g'))
    ORDER BY CASE COALESCE(d.status, 'proposed')
                 WHEN 'accepted' THEN 0 WHEN 'proposed' THEN 1 ELSE 2 END,
             p.id DESC
    LIMIT 1
) l ON TRUE
ORDER BY g.company_id, g.predicate, g.object, g.ticker;

\echo '--- Accepted mentions that state no edge ---'
-- An accepted mention whose object resolves, to another entity than the
-- company itself, and that no edge cites (derived.graph_edge_evidence): its
-- subject names no line of the company's graph, as a segment renamed since
-- the mention was proposed. Name the line as the graph does with a
-- dimension override, or reject the mention and propose the document again.
SELECT m.company_id,
       m.predicate,
       m.subject,
       m.object,
       m.entity,
       m.fiscal_year,
       m.source_url,
       m.quote
FROM derived.graph_mentions m
WHERE m.entity NOT IN ('', 'none')
  AND m.entity_company_id IS DISTINCT FROM m.company_id
  AND NOT EXISTS (
      SELECT 1 FROM derived.graph_edge_evidence v
      WHERE v.company_id = m.company_id AND v.mention_key = m.mention_key
  )
ORDER BY m.company_id, m.predicate, m.subject, m.object, m.fiscal_year;

\echo '--- Mentions awaiting review ---'
-- Mentions make graph-propose wrote that no decision accepts or rejects
-- yet (review.relationship_decisions): decide them through
-- /admin/graph-review, then POST /admin/graph-review/apply or make refresh
-- STAGES=graph builds their edges.
SELECT m.company_id,
       m.predicate,
       m.document_type,
       count(*) AS mentions,
       min(m.published_date) AS first_published,
       max(m.published_date) AS last_published
FROM raw.relationship_mentions m
LEFT JOIN review.relationship_decisions d ON d.mention_key = m.mention_key
WHERE d.mention_key IS NULL
GROUP BY m.company_id, m.predicate, m.document_type
ORDER BY m.company_id, m.predicate, m.document_type;

\echo '--- Entity links awaiting review ---'
-- Links make graph-link proposed that no decision accepts or rejects yet
-- (review.entity_link_decisions): decide them through
-- /admin/graph-review/links, then make graph-links-export. The rule
-- (rule:one-candidate) accepts a link of one candidate the model chose;
-- these had several, a line, a GLEIF record, or none chosen.
SELECT p.company_id,
       count(*) AS links,
       count(*) FILTER (WHERE p.entity = 'none') AS none_chosen,
       count(*) FILTER (WHERE p.entity LIKE 'lei:%') AS gleif,
       count(*) FILTER (WHERE p.member <> '') AS lines,
       min(p.created_at)::date AS first_proposed
FROM raw.entity_link_proposals p
LEFT JOIN review.entity_link_decisions d ON d.proposal_key = p.proposal_key
WHERE d.proposal_key IS NULL
GROUP BY p.company_id
ORDER BY p.company_id;

\echo '--- Names linked to a line that is no node ---'
-- An alias that says a name is a line of an onboarded company
-- (entity-aliases.csv's member: Costco's "Sam's Club", Walmart's segment)
-- whose line no node of that company's graph is, so its edge points at no
-- node: the line was renamed since, or the company's graph is not built.
-- Write the member as the line's node names it.
SELECT m.company_id,
       m.predicate,
       m.object,
       m.entity,
       m.entity_company_id,
       m.entity_member,
       m.fiscal_year,
       m.source_url
FROM derived.graph_mentions m
WHERE m.entity_member <> ''
  AND NOT EXISTS (
      SELECT 1 FROM derived.graph_nodes n
      WHERE n.company_id = m.entity_company_id
        AND lower(n.member) = lower(m.entity_member)
  )
ORDER BY m.company_id, m.object, m.fiscal_year;
