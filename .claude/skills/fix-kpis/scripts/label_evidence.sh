#!/usr/bin/env bash
# Dump every table row label a company printed in 3+ documents, with how
# often, when, in which document types and tables, its latest value, and
# whether a mapping already reads it. The starting evidence for a company's
# KPI catalog (references/catalog-building.md).
#
#   DATABASE_URL=postgresql://.../rag_db \
#     .claude/skills/fix-kpis/scripts/label_evidence.sh <out-dir> <company_id>...
set -euo pipefail
out=$1; shift
mkdir -p "$out"
for c in "$@"; do
  psql "$DATABASE_URL" -A -F$'\t' -c "
WITH labels AS (
  SELECT f.row_label, COUNT(DISTINCT f.document_id) AS docs,
         MIN(d.published_date) AS first_pub, MAX(d.published_date) AS last_pub,
         string_agg(DISTINCT d.document_type, ',') AS doc_types,
         MIN(f.row_path) AS sample_path, MIN(f.table_title) AS sample_table,
         MIN(f.unit) AS unit,
         (array_agg(f.value ORDER BY d.published_date DESC))[1] AS latest_value
  FROM docs.document_facts f JOIN docs.source_documents d ON d.id = f.document_id
  WHERE d.company_id = $c AND f.column_kind = 'period' AND f.value IS NOT NULL
    AND length(f.row_label) BETWEEN 3 AND 120
  GROUP BY f.row_label)
SELECT l.*, EXISTS (
  SELECT 1 FROM config.kpi_mappings m
  WHERE m.company_id IN (0, $c)
    AND btrim(l.row_label) ~* ('^(' || m.row_pattern || ')$')) AS mapped
FROM labels l WHERE l.docs >= 3
ORDER BY mapped, l.docs DESC, l.row_label" > "$out/company-$c-labels.tsv"
done
