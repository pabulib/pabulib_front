# Pabustats and per-file Rule Comparison audit — 28 November 2026

## What was checked

The current comparison is the outcome recorded in `PROJECTS.selected` versus
one simulated rule. It does not reconstruct every local implementation detail
of the recorded rule (thresholds, external funding, district constraints or
historical tie-breaking). The selector names the simulated alternative; the
recorded-rule filter groups datasets by their source metadata.

All nine alternatives use Pabutools 1.2.3. Raw-approval Greedy uses Cost_Sat
because Pabutools divides satisfaction by cost; score-per-cost Greedy uses
Cardinality_Sat. MES score/cost utilities and completion variants are distinct.
Add1 raises the virtual budget by 1% of the real budget per iteration; the
popularity-comparison variant can choose Greedy instead. Its selected outcome
is retained in the result and shown in the table.

Winner similarity is intersection / union. Churn is removed official winners /
official winners. Removed and added costs are each divided by the declared
budget. Representation counts voter records approving at least one winner;
its change is alternative minus recorded, in percentage points. Gaining and
losing representation are separate counts and can cancel out in the net change.

Recorded spend is still capped at 100% in the utilisation indicator, as before:
source winners can include outside funding. Full spend is retained separately.
The official outcome is therefore not guaranteed to be feasible under the same
budget as a simulated allocation. This remains a methodological limit.

## Findings and changes

- Empty VOTES rows were omitted only by Rule Comparison, producing a different
  representation denominator from recorded Pabustats metrics. Both now count
  every voter record.
- Comparison costs and budgets were truncated to integers; recorded spend was
  rounded before calculating utilisation. Fractions are now preserved, with
  a DOUBLE column for recorded spend. Nonfinite budgets/costs are rejected.
- Versioned caches are now recorded schema 7 and comparison engine v3. Rule
  algorithms are unchanged. A bounded maintenance script can refresh the
  metrics of validated v2 winner sets without rerunning their allocations.
- The public comparison GET previously admitted jobs, bypassing the POST-only
  rate limit. It is now read-only. POST remains limited to 3/hour by the
  application's limiter, with durable queue limits as the cross-process bound.
- The HTTP limiter uses in-memory storage, so its 3/hour quota is process-local
  with multiple web workers. The transactional queue capacity and worker
  resource limits are the server-wide protections.
- Admission limits were checked outside the queue transaction. Admission now
  serializes on a shared database row and checks global/per-file capacity in
  that transaction. Active requests are idempotent, including at capacity.
- The batch refresh previously ran every alternative inline, without the
  worker timeout. It now only queues a bounded batch and skips cached, active
  and failed work. A full queue stops admission; it never runs rules inline.
- Add1 can take many iterations. Per-job wall time and memory limits now apply
  inside a disposable child process. The existing container CPU/memory quotas
  remain. Crash recovery stops after three attempts; old attempts cannot
  overwrite the status or result of newer attempts. SIGTERM now returns owned
  work to pending and stops its child process, instead of leaving it running
  until stale-job recovery.
- Rule sensitivity hides identical winner sets by default, shows their count,
  and allows them to be included. Filtering precedes the 100-row page limit;
  additional pages and matching CSV filters make all stored results accessible.
- Representation shows recorded percentage, alternative percentage and signed
  percentage-point change, on desktop, mobile and in CSV.
- The Pabustats Calculate button treated HTTP 202 (queued) as an error. It now
  polls status and reloads on completion.

## Why roughly 1,000 datasets were shown

The initial database inventory contained 2,338 current datasets, including
1,332 approval datasets. Of all current files, 283 lacked a selected column
and 2 recorded no winners. These exclusion categories overlap.

There were 1,091 current ready recorded analyses, but only 63 successful,
versioned comparisons spread over nine alternatives. MES + Add1 had 15 results:
12 identical and 3 changed. A further 1,032 legacy comparisons had no engine
version and were deliberately ignored. The "1,086 eligible" label described
possible comparisons for the chosen rule, not completed jobs. Several hundred
files also had no current recorded-analysis cache after library updates.

Counts of calculated comparisons, eligible datasets, visible differences and
identical outcomes are now separate. The eligible count and dataset picker
exclude stale recorded analyses, unknown rules and comparison with the same
rule. There is no 1,000-dataset calculation cap.

## Validation and data refresh

Validation covers hand-calculated metrics, all nine rules returning feasible
outcomes on a fixture, fractional amounts, empty ballots, invalid input,
idempotent/capacity-limited queue admission, GET/POST behavior, timeout cleanup,
bounded batch scheduling, table/CSV consistency and pagination.

The pre-refresh cache and job tables were backed up to
`cache/deployment_backups/pabustats-audit-20261128.json.gz` before data changes.
All 2,338 current files now have a current recorded analysis or an explicit
unavailability reason: **1,195 ready** (+104), **1,006 unsupported ballot types**
and **137 without recorded winners**.

All 63 valid v2 allocations were retained and their metrics refreshed. The
worker completed **50 new comparisons**, in bounded batches:

| Alternative | Before | After | Different winners after refresh |
| --- | ---: | ---: | ---: |
| MES + Add1 | 15 | 45 | 24 |
| Greedy (score per cost) | 7 | 17 | 16 |
| Sequential Phragmén | 2 | 12 | 12 |
| All nine alternatives | 63 | 113 | 81 |

The 50 jobs completed without failures; individual calculations took 6–9
seconds under the existing CPU quota. Batch selection deliberately favoured
smaller, nontrivial elections. It is not a representative sample of the library.
The queue is empty after this batch. Old unversioned results were not promoted.

Database checks over all 113 current comparisons found no infeasible simulated
allocations and no representation inconsistencies between the two views or
between net representation change and gained/lost voter counts (tolerance
1e-6). The fractional-cost fixes were verified with fixtures; current recorded
spend values happen to be integral.

36 focused unit/integration tests passed. Browser checks passed at desktop and
mobile sizes, including default hiding, the identical-outcome toggle, before /
after percentages, page width, and mocked pending/running/failed queue states.
The per-file Warszawa 2023 comparison displayed **92.08% → 94.22%, +2.14 pp**.

The app and worker were reloaded. A SIGTERM-related interrupted deployment job
was explicitly returned to pending and completed; subsequent worker shutdowns
now have an explicit handler for this case. Runtime cache-summary backfill also
skips legacy payloads without sensitivity metrics, avoiding repeated no-op
updates on every worker restart.
