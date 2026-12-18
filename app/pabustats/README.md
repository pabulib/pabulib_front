# Pabustats

Pabustats is Pabulib's cross-dataset analysis workspace. It turns the files
already available in Pabulib into comparable, documented statistics about
participatory budgeting outcomes and their sensitivity to allocation rules.

The public entry point is `/pabustats`.

## Why this is a separate area

Pabulib already has three related surfaces:

- `/statistics` describes the coverage of the library: files, cities, years,
  vote types, projects, and votes.
- `/preview/<filename>` explains one file and contains the experimental Rule
  Comparison tab.
- `/pabustats` compares outcomes across datasets and provides reusable
  summary tables.

Pabustats should not introduce another single-file report that duplicates the
preview page. When a Pabustats result needs project-level inspection, it should
link to the existing preview and its Rule Comparison tab.

## What existed before

The historical `Grzesiek3713/pabustats` Django application was a small rule
analysis laboratory. It could:

- select a stored election or accept an uploaded Pabulib file;
- run several voting rules;
- compare citywide and districtwise execution;
- compare score and cost interpretations of utilities;
- choose a base rule and display project-level winner differences;
- calculate total cost, total utility, voter utility, voter strength, and
  subunit strength;
- aggregate selected metrics across locations;
- cache simulations in its own database.

We want to retain the useful research questions, not the old architecture. The
historical app bundled data files, copied rule implementations, and maintained
models separate from the current Pabulib library.

## Current implementation

The current release is available at `/pabustats`. It includes:

- a database-backed, versioned analysis cache in `pabustats_analyses`;
- a batch refresh command that computes results outside public requests;
- a compact cross-dataset summary;
- a live, diacritic-insensitive dataset search;
- sortable desktop tables and dedicated mobile cards;
- separate Recorded outcomes and Rule sensitivity tabs;
- a rule selector backed by the maintained `pabutools` package;
- links back to Preview and its detailed, selectable Rule Comparison;
- a CSV export of the recorded-outcome and rule-sensitivity metrics;
- stored reasons explaining why a dataset cannot currently be analysed.

Pabustats and comparison GET endpoints only read stored results. Missing rule
comparisons are submitted with a rate-limited POST and processed by the worker.

### Recorded-outcome metrics

- voter records;
- official winners' budget utilisation;
- represented and unrepresented voter records;
- mean and median funded choices per voter record;
- the `0 / 1 / 2 / 3+` funded-choice distribution;
- share of all approvals captured by official winners.

### Cross-dataset aggregates

- total analysed voter records;
- voter-weighted representation;
- unweighted mean budget utilisation;
- unweighted mean captured-approval share.

### Rule-sensitivity metrics

- official outcome versus any cached rule from the supported catalog;
- final alternative selected by the comparison procedure;
- winner Jaccard similarity and official-winner churn;
- removed and added budget shares;
- recorded and alternative representation rates, with the change in percentage points;
- voter records gaining or losing representation;
- change in mean funded choices.

The supported alternative catalog currently contains standard Greedy, Greedy
by score per cost, Sequential Phragmén, score- and cost-utility MES, MES with
Add1, MES with Greedy or Phragmén completion, and the existing MES/Add1
popularity comparison.

Every table column has an in-page definition. Columns can be sorted in either
direction. On mobile, the same values are presented as readable cards rather
than a clipped wide table.

Financial comparisons across cities must use normalised values such as a share
of the available budget. Nominal amounts in different currencies must not be
ranked together.

## Initial scope

- Use current `PBFile` records and their existing file paths.
- Start with approval ballots when a metric requires voter-level approvals.
- Treat the winners recorded in the file as the official outcome; do not infer
  them from the `rule` metadata.
- Use the same rule engine and cache for Preview and Pabustats.
- Link Pabustats rows to `/preview/<filename>?tab=comparison` for detailed
  inspection.
- Store unavailable states and their reasons, but omit ineligible datasets from
  public comparison tables instead of presenting rows full of missing values.
- Publish a definition and denominator for every metric.
- Provide a CSV download of the stored results.

Custom file uploads, arbitrary rule parameters, notebooks, and districtwise
reconstruction are later features, not requirements for the first release.

## Code structure

- `app/pabustats/routes.py` owns the `/pabustats` blueprint.
- `app/templates/pabustats/` owns its templates.
- `app/pabustats/service.py` owns metric computation and persistence, separated
  from routes and presentation.
- Shared Pabulib parsing remains in `app/utils/`.
- `app/services/rule_comparison_service.py` is the shared, tested adapter used
  by Preview and the Pabustats batch refresh.

Recorded-outcome results live in `pabustats_analyses` rather than adding many
derived columns to `PBFile`. Rule outcomes live in `pb_rule_comparisons`, one
row per file and normalized rule configuration. This keeps the schema stable
when a new rule is introduced. The cache identity includes:

- file ID and a stable file fingerprint;
- analysis schema version;
- metric/rule configuration;
- rule-engine version.

The engine version is stored explicitly. Deployments add the nullable
`engine_version` column through the existing runtime schema migration; older
cache rows are ignored and repopulated by the refresh job.

Frequently displayed metrics are stored as scalar columns, together with the
analysis status, error/unavailability reason, file identity, and methodology
version.

## Methodological guardrails

- Validate rule results against the maintained `pabutools` package before
  presenting them as canonical.
- Name greedy variants precisely. Ordering by raw approval count is different
  from ordering by approval-to-cost ratio.
- Distinguish MES/Add1 from the final `equalshares/add1-comparison` outcome,
  which may switch to a greedy benchmark.
- Version metric definitions. A cached number without its methodology version
  is not a reproducible result.
- Add fixture-based tests for every supported vote type and unavailable-data
  state.

## Delivery plan

### Phase 0 — skeleton (completed)

- register `/pabustats` as a separate blueprint;
- publish the product scope and roadmap;
- show a metadata-only snapshot of potentially analysable files;
- do not create speculative database tables.

### Phase 1 — recorded-outcome summaries (completed for approval ballots)

- inventory metric availability across current files;
- define and test the first metric contract;
- calculate budget utilisation and approval representation statistics;
- add the filterable dataset table;
- link each row to the existing preview;
- add a CSV export.

The first Phase 1 slice is now available: the dataset explorer can calculate
and persist budget utilisation, the represented-voter rate, the mean and
median number of approved recorded winners per voter record, and the share of
approvals captured by the recorded winners.

The main table contains analysed datasets only. Files without a `selected`
field, files recording no winners, and unsupported vote types are omitted from
the comparison and summarised in the shared coverage note. The currently
supported ballot type is approval voting. Exclusion categories may overlap.
The stored `0 / 1 / 2 / 3+` funded-choice counts power the per-dataset
representation distribution.

An official winner is any project with a non-zero `selected` value (`selected
!= 0`), matching the checker's `verify_poznan_selected`, which treats `1`, `2`,
and `3` alike as selected. This matches the winner set used everywhere else in
the app (Preview's "Budget used" line, and the Rule sensitivity table's
removed/added budget shares), so comparisons stay consistent. Budget
utilisation sums the full cost of every winner and is capped at 100%: values
like `selected=2` or `3` can mark projects funded partially or entirely from
outside the regular budget envelope (e.g. the 80% rule, additional reserve
funds, or an unrelated top-up), so the recorded spend can legitimately exceed
the declared `budget` meta field.

The landing page also reports cross-dataset aggregates read from the analysis
table: total voter records, voter-weighted representation, and unweighted means
of budget utilisation and captured approval share.

The public page and `/pabustats/export.csv` read only current, version-matched
rows from `pabustats_analyses`. Refresh the table with:

```bash
python -m scripts.pabustats_refresh
```

Use `--force` after a methodology change, `--limit N` while testing, or
`--file <exact-filename>` for one dataset. Both successful results and explicit
unavailability reasons are stored in the database.

### Phase 2 — rule sensitivity (completed for the initial rule catalog)

- use maintained Pabutools 1.2.3 through a thin local adapter;
- compare the recorded outcome with any supported alternative rule;
- add overlap, churn, budget-change, and representation-change metrics;
- store full per-file results in the versioned database cache;
- duplicate list-page metrics into typed columns so Pabustats can sort, filter,
  count, and limit results in SQL without loading the cached JSON payloads;
- leave pairwise voter preference and additional rule families for a later
  slice.

Preview queues a selected alternative on demand. The Pabustats refresh
queues a bounded batch through the same worker, which stores winner Jaccard similarity, official-winner
churn, removed and added budget shares, alternative representation, voters
gaining or losing representation, and the mean change in funded choices.
Identical winner sets are hidden by default, with a checkbox to include them.
Filtering happens in SQL before pagination; CSV respects the same filters.
The web list reads at most 100 lightweight summary rows per page; full JSON is reserved
for a single dataset's Preview. Existing JSON-only cache rows are backfilled
into the summary columns when the runtime schema migration adds those columns.

Use `--rule <rule-id>` to refresh a single alternative while developing. The
default refresh admits at most 10 new comparisons, subject to the shared queue
limits (20 active globally, 2 per file). Existing failed jobs are not retried by
the batch script. Files with one project or all projects funded are skipped by
batch selection, but remain available by explicit filename.

```bash
# Refresh recorded metrics only; run inside the resource-limited worker container.
python -m scripts.pabustats_refresh --recorded-only
# Admit a small batch without rerunning recorded metrics.
python -m scripts.pabustats_refresh --rules-only --rule equalshares/add1 --max-jobs 10
```

The single worker has a 0.5 CPU quota and 5 GiB container memory limit in both
Compose configurations. Each disposable computation has a positive wall-clock
timeout (900 seconds by default) and a 3072 MiB address-space limit. Repeated
crashes stop after three attempts. A time/memory-limit failure cannot be
automatically requeued for the same file and engine version.

Schema 7 preserves fractional recorded spend; comparison engine v3 also
preserves fractional costs and includes empty VOTES rows in representation
denominators. To refresh metrics of known v2 allocations without rerunning
unchanged rule algorithms, use `python -m scripts.rule_comparison_refresh_metrics`.
Unversioned legacy results are never promoted by this command.

### Phase 3 — comparisons and research outputs

- compare selected datasets and city-year series;
- add downloadable summary tables and permanent filtered URLs;
- publish methodology pages and reproducible notebooks;
- expose a documented, versioned API if there is external demand.

## Immediate next steps

1. Investigate missing `selected` values and increase coverage beyond the small
   set of datasets currently eligible for analysis.
2. Add fixture-based tests covering more real-world file shapes and every
   stored unavailability reason.
3. Add a Pabustats section to Preview for per-dataset distributions and a clear
   official-versus-alternative project breakdown.
4. Add country, year, rule, size, and geographic-scope filters once coverage is
   large enough for them to be useful.
5. Add multi-dataset selection, comparison charts, permanent filtered URLs, and
   downloadable comparison tables.
6. Consider further metrics: vote-length distribution, support concentration,
   cost per represented voter, high-support unfunded projects, and the
   relationship between project cost and support.
