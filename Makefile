.PHONY: help install format lint test clean db-init db-reset db-status \
	ingest refresh refresh-snapshot refresh-compare chart-audit xbrl-facts parser-snapshot parser-compare overrides-load overrides-check psql diagnose \
	documents-ingest documents-extract documents-backup review-backup review-restore kpi-propose kpi-accept kpi-eval kpi-grid doc-tables \
	prices-ingest prices-schedule estimates-ingest estimates-schedule estimates-backup estimates-restore \
	estimates-due estimates-pages estimates-reread estimates-import entities-ingest graph-propose graph-eval \
	estimates-universe estimates-universe-update estimates-capture estimates-capture-verify \
	estimates-capture-sync estimates-capture-pull estimates-capture-backup estimates-capture-schedule \
	graph-link graph-links-export

# Connection string used by the psql-based targets below. Override per-invocation
# with `make psql DATABASE_URL=...`.
DATABASE_URL ?= postgresql://rag_user:rag_password@localhost:5432/rag_db

# Ingest defaults; override on the command line, e.g. `make ingest TICKERS=AAPL,MSFT`
TICKERS ?=
TICKERS_FILE ?=
FORMS ?= 10-K,10-Q
# 0 loads every available XBRL filing, which is what a new company needs.
LIMIT ?= 0
COMPANY_IDS ?=

# The project's own Python; runs/, backups/ and notebooks/ are not code.
PY_SOURCES = filings api tests migrations app.py run.py

# Default target
help:
	@echo "Available commands:"
	@echo "  install    - Install dependencies"
	@echo "  format     - Format code with black and isort"
	@echo "  lint       - Run flake8 linting"
	@echo "  typecheck  - Run mypy type checking"
	@echo "  test       - Run tests"
	@echo "  test-cov   - Run tests with coverage"
	@echo "  run        - Start the API on localhost:8000 (needs DATABASE_URL)"
	@echo "  clean      - Clean up cache files"
	@echo "  all        - Run format, lint, typecheck, and test"
	@echo ""
	@echo "Database commands:"
	@echo "  db-init    - Initialize database with migrations"
	@echo "  db-reset   - Reset database (drop and recreate)"
	@echo "  db-status  - Show migration status"
	@echo "  db-history - Show migration history"
	@echo ""
	@echo "Filings data commands (see AGENTS.md):"
	@echo "  ingest          - Ingest all SEC filings (TICKERS=AAPL,MSFT; LIMIT=N caps per form)"
	@echo "  refresh         - Recompute normalized/quarterly/yearly financials (COMPANY_IDS=1,2 STAGES=...)"
	@echo "  refresh-snapshot - Save derived tables and diagnostics counts (OUT=dir)"
	@echo "  refresh-compare - Diff two snapshots (BASE=dir NEW=dir)"
	@echo "  chart-audit     - Run the UI's stacking rules over every split (TICKERS=, UI_DIR=, OUT=, BASE=)"
	@echo "  xbrl-facts      - A filing's XBRL facts with every dimension (ACCESSION=, CONCEPT=, DIMENSION=)"
	@echo "  parser-snapshot - Parse a fixed sample of filings (OUT=dir, SAMPLE=file optional)"
	@echo "  parser-compare  - Diff two parser snapshots (BASE=dir NEW=dir)"
	@echo "  overrides-load  - Sync the override CSVs (migrations/data/global, companies/<ticker>) into the database (COMPANY_IDS= one company's rows only, 0 global; TABLES=, FORCE=1)"
	@echo "  overrides-check - Show what overrides-load would change (dry run; COMPANY_IDS=, TABLES=)"
	@echo "  diagnose        - Run the data-quality queries in sql/diagnostics (COMPANY_IDS=, FILES=)"
	@echo ""
	@echo "KPI commands (see docs/kpi-pipeline.md):"
	@echo "  entities-ingest   - Store each company's registrants' profiles (SIC code, every name filed under) from EDGAR, then refresh their graph (COMPANY_IDS=, NO_REFRESH=1)"
	@echo "  graph-propose     - Read the peer groups of the stored proxies, then ask the model for the competitors and activities of the latest business sections and the competitors of the latest risk factors (COMPANY_IDS=, RULES_ONLY=1, YEARS=3, SECTIONS=business,risk_factors, DRY_RUN=1, REPLACE=1)"
	@echo "  graph-eval        - Score the graph's readers against the hand-checked golden documents (SPLIT=dev|test, ONLY=set, RULES_ONLY=1, LINKS=1, OUT=run.json, BASE=earlier.json, V=1)"
	@echo "  graph-link        - Ask the model which entity each name no rule resolves means, among its candidates (COMPANY_IDS=, DRY_RUN=1, REPLACE=1, NO_GLEIF=1)"
	@echo "  graph-links-export - Write the accepted links to entity-aliases.csv and entities.csv (COMPANY_IDS=); then overrides-load and refresh STAGES=graph"
	@echo "  documents-ingest  - Store earnings exhibits, MD&A, business and headcount sections, tagged facts, IR documents and proxies' compensation discussions (COMPANY_IDS=, SOURCES=edgar,mdna,xbrl,ir,proxy)"
	@echo "  documents-extract - Parse stored documents' tables into document_cells (COMPANY_IDS=, FORCE=1)"
	@echo "  documents-backup  - Copy the document blob store to DEST= (rsync)"
	@echo "  review-backup     - Dump the extracted KPI facts, the relationship mentions, their decisions and the reported issues to DEST= (pg_dump)"
	@echo "  review-restore    - Load a review-backup dump (SRC=) into an empty review schema"
	@echo "  kpi-propose       - Propose KPI facts and guidance from prose with the model (COMPANY_IDS=, TYPES=, SINCE=, KPIS=, JOBS=4)"
	@echo "  kpi-accept        - Accept proposed guidance from releases, remarks and letters that is a range or printed twice (COMPANY_IDS=, KIND=guidance, WRITE=1)"
	@echo "  kpi-eval          - Score the model against the hand-checked golden documents (SPLIT=dev|test, ONLY=set, PRODUCTION=1, SINCE=, UNTIL=, JOBS=8, OUT=run.json, BASE=earlier.json, V=1)"
	@echo "  kpi-grid          - A company's KPI coverage, one character per series and fiscal year (COMPANY_ID=, KPIS=, SINCE=)"
	@echo "  doc-tables        - Print one document's parsed tables (DOC=url-or-path)"
	@echo "  psql            - Open an interactive psql shell"
	@echo ""
	@echo "Market data commands (see docs/market-data.md):"
	@echo "  prices-ingest     - Store daily price bars of every priced listing (TICKERS=, COMPANY_IDS=, PROBE=1 one request per exchange until a new day is final, FULL=1 whole histories, FORCE=1 take the provider's bars over a conflict)"
	@echo "  prices-schedule   - Print the crontab lines that keep the prices up to date from this checkout (add them with crontab -e)"
	@echo "  estimates-ingest  - Store today's analyst consensus of every priced listing (TICKERS=, COMPANY_IDS=; BACKFILL=1 WEEKS= also reads the quarterly record and archived pages; docs/estimates.md)"
	@echo "  estimates-reread  - Read the stored archived pages again after a parser change, and refresh (TICKERS=, COMPANY_IDS=)"
	@echo "  estimates-import  - Store the capture's files in raw.estimate_* as the ingest would have, and refresh (TICKERS=, COMPANY_IDS=, FROM=, TO=, DRY_RUN=1)"
	@echo "  estimates-schedule - Print the crontab line that stores the consensus once a day from this checkout"
	@echo "  estimates-backup  - Write every stored consensus snapshot to DEST= (nothing can fetch a past day again)"
	@echo "  estimates-restore - Load an estimates-backup file (SRC=), merging with what is stored, and refresh"
	@echo "  estimates-due     - List the listings the agent tier should read public pages for, and why (COMPANY_IDS=)"
	@echo "  estimates-pages   - Read their pages and print the manual-estimates.csv rows (TICKERS=, COMPANY_IDS=; WRITE=1 appends)"
	@echo "  estimates-capture - Keep tonight's raw consensus of every listing of the capture's universe as files, no database (SYMBOLS=; SYNC=1 then sends them to the bucket; docs/estimates.md, section 18)"
	@echo "  estimates-capture-verify - Check the capture's files against their manifests, each day's coverage and the live list (DAYS=30; REMOTE=1 the bucket too)"
	@echo "  estimates-capture-sync - Send the capture's files to the bucket (CAPTURE_S3_BUCKET), never deleting"
	@echo "  estimates-capture-pull - Fetch the bucket's capture files into this copy, never deleting"
	@echo "  estimates-capture-backup - estimates-backup into backups/, then every such file the bucket lacks to it"
	@echo "  estimates-capture-schedule - Print a launchd agent for this checkout (AGENT=capture, universe or pull)"
	@echo "  estimates-universe - Build estimates-universe.csv from the SEC's listings and Yahoo's quotes (EDGAR_IDENTITY; FORCE=1 rebuilds; FOLD=1 writes the live list into it instead)"
	@echo "  estimates-universe-update - The weekly update of the capture's live list: new listings, companies over the floors, delistings, renames (EDGAR_IDENTITY; SYNC=1)"
	@echo ""
	@echo "Docker commands:"
	@echo "  docker-up          - Start services"
	@echo "  docker-down        - Stop services (preserves data)"
	@echo "  docker-migrate     - Run database migrations"
	@echo "  docker-logs        - View logs"
	@echo "  docker-backup      - Create database backup"
	@echo "  docker-restore     - Restore database from backup"
	@echo "  docker-volume-status - Check volume status"
	@echo "  docker-cleanup     - Safe cleanup (preserves volumes)"
	@echo "  docker-cleanup-all - DANGEROUS: Remove all data"

# Install dependencies
install:
	pip install -r requirements.txt

# Run the application
run:
	python run.py

# Format code
format:
	@echo "🎨 Formatting code..."
	black $(PY_SOURCES)
	isort $(PY_SOURCES)

# Lint code
lint:
	@echo "🔍 Linting code..."
	flake8 $(PY_SOURCES)

# Type checking
typecheck:
	@echo "🔍 Type checking..."
	mypy

# Run tests
test:
	@echo "🧪 Running tests..."
	pytest

# Run tests with coverage
test-cov:
	@echo "🧪 Running tests with coverage..."
	pytest --cov=. --cov-report=html --cov-report=term

# Clean up
clean:
	@echo "🧹 Cleaning up..."
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	find . -type d -name ".mypy_cache" -exec rm -rf {} +
	rm -rf htmlcov/
	rm -rf .coverage

# Run all checks
all: format lint typecheck test
	@echo "✅ All checks completed!"

# Development setup
dev-setup: install format lint typecheck test
	@echo "🚀 Development environment ready!"

# Database commands
db-start:
	@echo "🐳 Starting database..."
	brew services start postgresql@17

db-stop:
	@echo "🐳 Stopping database..."
	brew services stop postgresql@17

# The migrations create the config tables empty; every one is loaded from
# its CSV here, through the one parser that validates them.
db-init:
	@echo "🗄️  Initializing database..."
	alembic upgrade head
	python -m filings.scripts.seed_overrides

# Dropping every table loses the review schema and the analyst consensus,
# which nothing rebuilds: the reset dumps both to backups/ first and says
# how to put them back.
db-reset:
	@echo "🔄 Resetting database..."
	$(MAKE) review-backup DEST=backups
	$(MAKE) estimates-backup DEST=backups
	alembic downgrade base
	alembic upgrade head
	python -m filings.scripts.seed_overrides

db-status:
	@echo "📊 Migration status..."
	alembic current

db-history:
	@echo "📜 Migration history..."
	alembic history

# Filings data commands (see AGENTS.md for the full workflow)
ingest:
	@echo "📥 Ingesting SEC filings..."
	python -m filings.scripts.ingest \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		$(if $(TICKERS_FILE),--tickers-file $(TICKERS_FILE)) \
		--forms $(FORMS) --limit $(LIMIT)

prices-ingest:
	@echo "📈 Ingesting daily prices..."
	python -m filings.scripts.prices \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(PROBE),--probe) \
		$(if $(FULL),--full) \
		$(if $(FORCE),--force)

# The schedule of docs/market-data.md, section 8: a probe every 30 minutes,
# whole histories every Saturday at 09:15, off the probe's half hours.
# cron runs with a bare PATH, so the venv's python goes first.
PRICES_CRON = cd $(CURDIR) && mkdir -p logs && PATH=$(CURDIR)/venv/bin:/usr/bin:/bin make -s prices-ingest
prices-schedule:
	@echo '# Daily prices (docs/market-data.md, section 8); add with crontab -e'
	@echo '*/30 * * * * $(PRICES_CRON) PROBE=1 >> logs/prices.log 2>&1'
	@echo '15 9 * * 6 $(PRICES_CRON) FULL=1 >> logs/prices.log 2>&1'

# Analyst consensus (docs/estimates.md). A past day's consensus cannot be
# fetched again: run it every day, and back it up before a reset.
estimates-ingest:
	@echo "🔭 Ingesting analyst consensus..."
	python -m filings.scripts.estimates ingest \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(JOBS),--jobs $(JOBS)) \
		$(if $(BACKFILL),--backfill) \
		$(if $(WEEKS),--weeks $(WEEKS)) \
		$(if $(LISTINGS),--listings $(LISTINGS))

estimates-import:
	python -m filings.scripts.estimates import \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(FROM),--from $(FROM)) \
		$(if $(TO),--to $(TO)) \
		$(if $(DRY_RUN),--dry-run)

estimates-reread:
	python -m filings.scripts.estimates reread \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS))

ESTIMATES_CRON = cd $(CURDIR) && mkdir -p logs && PATH=$(CURDIR)/venv/bin:/usr/bin:/bin make -s estimates-ingest
estimates-schedule:
	@echo '# Daily analyst consensus (docs/estimates.md, section 8); add with crontab -e.'
	@echo '# Any fixed hour works: a run is dated by the day in New York.'
	@echo '15 6 * * * $(ESTIMATES_CRON) >> logs/estimates.log 2>&1'

estimates-backup:
	@test -n "$(DEST)" || (echo "Set DEST=a directory" && exit 2)
	python -m filings.scripts.estimates backup "$(DEST)"

estimates-restore:
	@test -n "$(SRC)" || (echo "Set SRC=a file estimates-backup wrote" && exit 2)
	python -m filings.scripts.estimates restore "$(SRC)"

# The agent tier (docs/estimates.md, section 11; the
# source-consensus-estimates skill): what is due, and the pages' rows.
estimates-due:
	python -m filings.scripts.estimates due $(if $(COMPANY_IDS),--companies $(COMPANY_IDS))

estimates-pages:
	python -m filings.scripts.estimates pages \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(WRITE),--write)

# The capture (docs/estimates.md, section 18): the raw consensus of the
# universe's listings, as files under ESTIMATES_CAPTURE_DIR, for the
# estimates of companies not onboarded yet. It reads no database, so a
# server runs it too; three runs a night, each asking what the ones
# before it that day did not get.
estimates-capture:
	python -m filings.scripts.estimate_capture capture \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(RECORD_CAP),--record-cap $(RECORD_CAP)) \
		$(if $(SYNC),--sync)

estimates-capture-verify:
	python -m filings.scripts.estimate_capture verify $(if $(DAYS),--days $(DAYS)) \
		$(if $(REMOTE),--remote)

estimates-capture-sync:
	python -m filings.scripts.estimate_capture sync

estimates-capture-pull:
	python -m filings.scripts.estimate_capture pull

estimates-capture-backup:
	$(MAKE) estimates-backup DEST=backups
	python -m filings.scripts.estimate_capture upload-backups backups

estimates-universe:
	python -m filings.scripts.estimate_capture universe $(if $(FORCE),--force) \
		$(if $(FOLD),--fold)

estimates-universe-update:
	python -m filings.scripts.estimate_capture universe-update $(if $(SYNC),--sync)

# The Mac's launchd agents (the server's systemd units are in
# deploy/capture/): AGENT=capture runs the capture at 04:30, 05:15 and
# 06:00 local time, 21:30 to 23:00 in New York from Europe; AGENT=universe
# the weekly update on Sundays at 04:00, before the first; AGENT=pull the
# weekly pull and backup upload. Write the output to
# ~/Library/LaunchAgents/local.stonks-ai.<name>.plist and load it with
# launchctl bootstrap gui/<uid> <that file>.
CAPTURE_AGENT_capture = estimates-capture
CAPTURE_AGENT_universe = estimates-universe
CAPTURE_AGENT_pull = estimates-capture-pull
estimates-capture-schedule:
	@test -n "$(CAPTURE_AGENT_$(or $(AGENT),capture))" || (echo "AGENT= is capture, universe or pull" >&2 && exit 2)
	@sed -e 's|@CHECKOUT@|$(CURDIR)|g' deploy/capture/local.stonks-ai.$(CAPTURE_AGENT_$(or $(AGENT),capture)).plist

refresh:
	@echo "🔄 Refreshing financials..."
	python -m filings.refresh \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(STAGES),--stages $(STAGES)) \
		$(if $(SHUFFLE),--shuffle-inputs $(SHUFFLE))

refresh-snapshot:
	@echo "📸 Snapshotting derived tables to $(OUT)..."
	python -m filings.refresh.parity.snapshot --out $(OUT)

refresh-compare:
	@echo "🔍 Comparing $(BASE) with $(NEW)..."
	python -m filings.refresh.parity.compare $(BASE) $(NEW)

parser-snapshot:
	@echo "📸 Parsing the filing sample to $(OUT)..."
	python -m filings.scripts.parser_parity snapshot $(OUT) $(if $(SAMPLE),--sample $(SAMPLE))

parser-compare:
	@echo "🔍 Comparing parser snapshots $(BASE) and $(NEW)..."
	python -m filings.scripts.parser_parity compare $(BASE) $(NEW)

overrides-load:
	@echo "📤 Syncing override CSVs..."
	python -m filings.scripts.seed_overrides $(if $(FORCE),--force) $(if $(TABLES),--tables $(TABLES)) $(if $(COMPANY_IDS),--companies $(COMPANY_IDS))

overrides-check:
	@echo "🔎 Checking override CSVs (dry run)..."
	python -m filings.scripts.seed_overrides --dry-run $(if $(TABLES),--tables $(TABLES)) $(if $(COMPANY_IDS),--companies $(COMPANY_IDS))

chart-audit:
	node filings/scripts/chart_audit.mjs \
		$(if $(UI_DIR),--ui $(UI_DIR)) \
		$(if $(TICKERS),--tickers $(TICKERS)) \
		--out $(or $(OUT),chart_audit.jsonl) \
		$(if $(BASE),--base $(BASE))

xbrl-facts:
	python -m filings.scripts.xbrl_facts $(ACCESSION) \
		$(if $(CONCEPT),--concept "$(CONCEPT)") \
		$(if $(DIMENSION),--dimension "$(DIMENSION)")

diagnose:
ifdef COMPANY_IDS
	python -m filings.refresh.parity.diagnose --companies $(COMPANY_IDS) \
		$(if $(FILES),--files $(FILES))
else
	@for f in sql/diagnostics/*.sql; do \
		echo ""; \
		echo "=== $$f ==="; \
		psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -f "$$f" || exit 1; \
	done
endif

entities-ingest:
	@echo "🏢 Storing registrants' profiles from EDGAR..."
	python -m filings.scripts.entities \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(NO_REFRESH),--no-refresh)

graph-propose:
	@test -n "$(COMPANY_IDS)" || (echo "Set COMPANY_IDS=1,2" && exit 2)
	python -m filings.scripts.graph_propose --companies $(COMPANY_IDS) \
		$(if $(RULES_ONLY),--rules-only) $(if $(YEARS),--years $(YEARS)) \
		$(if $(SECTIONS),--sections $(SECTIONS)) \
		$(if $(DRY_RUN),--dry-run) $(if $(REPLACE),--replace)

graph-eval:
	python -m filings.scripts.graph_eval $(if $(SPLIT),--split $(SPLIT)) $(if $(ONLY),--only $(ONLY)) \
		$(if $(RULES_ONLY),--rules-only) $(if $(LINKS),--links) \
		$(if $(OUT),--out $(OUT)) $(if $(BASE),--base $(BASE)) $(if $(V),-v)

graph-link:
	@test -n "$(COMPANY_IDS)" || (echo "Set COMPANY_IDS=1,2" && exit 2)
	python -m filings.scripts.graph_link --companies $(COMPANY_IDS) \
		$(if $(DRY_RUN),--dry-run) $(if $(REPLACE),--replace) $(if $(NO_GLEIF),--no-gleif)

graph-links-export:
	python -m filings.scripts.graph_link --export $(if $(COMPANY_IDS),--companies $(COMPANY_IDS))

documents-ingest:
	python -m filings.scripts.documents ingest \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(SOURCES),--sources $(SOURCES))

documents-extract:
	python -m filings.scripts.documents extract \
		$(if $(COMPANY_IDS),--companies $(COMPANY_IDS)) \
		$(if $(FORCE),--force)

# The blob store is the only copy of IR documents a site has since removed.
documents-backup:
	@test -n "$(DEST)" || (echo "Set DEST=host:/path or a directory" && exit 2)
	rsync -a "$(or $(DOCUMENT_STORE),$(HOME)/.edgar/_documents)/" "$(DEST)/"

# What nothing rebuilds: the decisions and reported issues (the review
# schema) and the prose facts they were taken on (review_restore.TABLES).
# pg_dump reads the password from PGPASSWORD, not its command line.
# The database is the one alembic and the scripts use (DATABASE_URL from the
# environment or .env), not this Makefile's default: db-reset dumps the
# database it is about to wipe.
review-backup:
	@test -n "$(DEST)" || (echo "Set DEST=a directory" && exit 2)
	python -m filings.scripts.review_restore --backup "$(DEST)"
	@echo "Restore after the companies are ingested (the rows refer to them):"
	@echo "  make review-restore SRC=<file>"

# Loads a review-backup dump into an empty review schema, in one transaction.
review-restore:
	@test -n "$(SRC)" || (echo "Set SRC=a file review-backup wrote" && exit 2)
	python -m filings.scripts.review_restore "$(SRC)"

kpi-propose:
	@test -n "$(COMPANY_IDS)" || (echo "Set COMPANY_IDS=1,2" && exit 2)
	python -m filings.scripts.kpi_propose --companies $(COMPANY_IDS) \
		$(if $(TYPES),--types $(TYPES)) $(if $(SINCE),--since $(SINCE)) \
		$(if $(KPIS),--kpis $(KPIS)) $(if $(JOBS),--jobs $(JOBS)) \
		$(if $(REPLACE),--replace)

kpi-accept:
	@test -n "$(COMPANY_IDS)" || (echo "Set COMPANY_IDS=1,2" && exit 2)
	python -m filings.scripts.kpi_accept --companies $(COMPANY_IDS) \
		$(if $(KIND),--kind $(KIND)) $(if $(WRITE),--write)

kpi-grid:
	@test -n "$(COMPANY_ID)" || (echo "Set COMPANY_ID=15" && exit 2)
	python -m filings.scripts.kpi_grid $(COMPANY_ID) \
		$(if $(KPIS),--kpis $(KPIS)) $(if $(SINCE),--since $(SINCE))

kpi-eval:
	python -m filings.scripts.kpi_eval $(if $(SPLIT),--split $(SPLIT)) $(if $(ONLY),--only $(ONLY)) \
		$(if $(OUT),--out $(OUT)) $(if $(BASE),--base $(BASE)) $(if $(V),-v) \
		$(if $(PRODUCTION),--production) $(if $(SINCE),--since $(SINCE)) \
		$(if $(UNTIL),--until $(UNTIL)) $(if $(JOBS),--jobs $(JOBS))

doc-tables:
	python -m filings.scripts.doc_tables_preview $(DOC)

psql:
	psql "$(DATABASE_URL)"

# Docker commands
docker-up:
	@echo "🐳 Starting services..."
	docker compose up -d

docker-down:
	@echo "🐳 Stopping services..."
	docker compose down

docker-cleanup:
	@echo "🧹 Cleaning up Docker resources (preserving volumes)..."
	docker system prune -f
	docker image prune -f

docker-cleanup-all:
	@echo "⚠️  WARNING: This will remove ALL Docker resources including volumes!"
	@echo "This will DELETE ALL DATABASE DATA!"
	@read -p "Are you sure? Type 'yes' to continue: " confirm && [ "$$confirm" = "yes" ]
	docker system prune -a -f --volumes

docker-volume-status:
	@echo "📊 Docker volume status..."
	docker volume ls | grep stonks-ai-py

docker-migrate:
	@echo "🗄️  Running database migrations..."
	docker compose --profile migrate up db_migrate

docker-logs:
	@echo "📋 Showing logs..."
	docker compose logs -f

docker-backup:
	@echo "💾 Creating database backup..."
	@mkdir -p backups
	docker compose exec postgres pg_dump -U rag_user rag_db > backups/backup_$$(date +%Y%m%d_%H%M%S).sql
	@echo "✅ Backup created in backups/ directory"

docker-restore:
	@echo "📥 Restoring database from backup..."
	@echo "Available backups:"
	@ls -la backups/*.sql 2>/dev/null || echo "No backups found"
	@read -p "Enter backup filename: " backup_file && \
	docker compose exec -T postgres psql -U rag_user rag_db < backups/$$backup_file
	@echo "✅ Database restored from $$backup_file"
