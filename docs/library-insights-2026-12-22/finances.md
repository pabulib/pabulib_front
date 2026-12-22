# Budgets and selected project costs in euros

The article adds two monetary measures to the collection overview: **€624.2 million in recorded budget ceilings** and **€531.9 million in recorded costs of selected projects**. These are sums of the library's `META.budget` and `PROJECTS.cost` fields, not observed spending. Historical editions are converted at one common exchange-rate date; no inflation adjustment is applied.

The calculation is reproducible with `python3 scripts/blog_library_finances.py`. It checks input files against the census manifest and writes `finances.json`, including every file's checksum, local-currency amounts, outcome coverage and inclusion or exclusion reason. Only metadata and project sections are parsed; vote records are unnecessary for this calculation. All arithmetic uses decimal amounts, with the final euro totals rounded to cents after currency conversion.

## Exchange rates

The [ECB reference-rate table](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html) and its [PDF](https://www.ecb.europa.eu/stats/shared/pdf/eurofxref.pdf) both showed **22 December 2026** when checked. The used values are frozen in `exchange-rates.json`. Each rate gives local-currency units per euro, so the conversion is **local amount ÷ rate**, not multiplication.

| Currency | Units per EUR | Included budgets, local currency | Recorded selected costs, local currency |
| --- | ---: | ---: | ---: |
| PLN | 4.4338 | 2,391,766,844.55 | 2,285,641,921.80 |
| EUR | 1 | 25,894,931.00 | 8,870,234.00 |
| HUF | 366.55 | 2,916,100,000.00 | 2,753,100,000.00 |
| USD | 1.0690 | 54,275,310.00 | Not recorded |
| CAD | 1.5345 | 180,000.00 | Not recorded |

CHF at 0.9247 per euro is used only to document excluded experimental budgets. Missing selected-project outcomes for the USD and CAD files do not mean that no projects won or no money was spent.

## Monetary scope

Adding all 2,394 file budgets without any filtering gives **€653,816,777.62**. The article instead reports **€624,179,301.27**, after excluding 76 files representing experiments or repeat descriptions of the same budget:

- **30 experimental files:** 24 Mechanical Turk budgets totalling USD 12,000,000 and six Zurich budgets totalling CHF 360,000. Their research budget amounts should not be presented as additional municipal funding.
- **26 alternative ballot-format files:** the Stanford collection has 17 elections represented by two or three voting formats. Their budget amounts and project menus match. One budget is retained per election, removing USD 10,714,284 in repeated budget ceilings. The retained files are chosen deterministically by filename; the choice does not affect the amount. All these files lack outcome labels.
- **20 Toulouse 2022 district files:** their budgets sum to EUR 8,000,000, exactly the budget of the aggregate file. Their disjoint project lists also partition its 199 projects exactly. The aggregate file is retained, preventing an extra EUR 8,000,000 from being counted. Both versions lack outcome labels.

This leaves **2,318 recorded budget pools**. This is a count of the retained budget representations, not a reconstruction of municipal accounts. Similar project names in distinct districts are not automatically merged: for example, matching course names and prices in Gdynia or Kraków can refer to separately funded local offers. Only the verified repeated representations above are removed.

The three **Radom 2026 files remain in the monetary analysis**. Their ballots are reconstructed project-point entries, and therefore excluded from the behavioural analysis, but their budgets and selected project costs describe real PB allocations. This explains why the monetary inclusion rule differs from the behavioural exclusion of all 33 experimental-flagged files.

## Selected costs and incomplete outcomes

There are **12,647 marked projects**, exactly as in the full census, with recorded costs totalling **€531,885,143.00**. None of the files removed from the financial sum contains a marked selected project. Flags 1, 2 and 3 count as selected, following the documented interpretation of additional and partial funding.

Of the 2,318 included pools, **2,111 have complete project-outcome labels** and **207 have none**. The budget ceilings of the outcome-labelled subset total **€545,080,140.58**; other budgets total about €79.1 million but have no matched winner information in the library. Therefore **€624.2m minus €531.9m is not unspent money**. The article does not publish an expenditure rate or unused-budget percentage.

The amount attached to selected projects is the sum of their recorded `cost`, with these limits:

- Costs are project estimates, not invoices or final audited expenditure. Multi-year implementation can change the eventual cost.
- Some Amsterdam `selected=2` projects were funded partially or with extra municipal funds. The stored full project cost is included; it is not interpreted as the amount drawn from the initial pool.
- Extra funding and reserves also appear in Polish `selected=2` or `selected=3` outcomes. Their costs remain included because the projects are marked as selected.
- Veszprém 2025 uses representative costs of HUF 20m, 40m and 80m for cost bands. The analysis retains these recorded estimates and does not imply exact invoices for those projects.
- Artificial withdrawal penalties of 999,999,999 occur in the library, but **none belongs to a selected project**; the collector explicitly checks this. All selected costs and budget amounts in this snapshot are positive.

## Recorded ceilings versus net funding

Budget fields are used as recorded. Some have already been increased by reallocating unused reserves from other pools; examples include Łódź citywide editions, Częstochowa's Kiedrzyn and Olsztyn district pools. Summing these ceilings can count money in both its original pool and a receiving pool after transfer. The analysis does **not** reverse such transfers, reconstruct original municipal appropriations, or claim that €624.2m is a net funding ledger. The article calls the measure **recorded budget ceilings** and explicitly mentions retained reserve transfers.

The two values give the monetary scale of the collection under transparent field-based definitions. They do not measure cash already spent, a single year's expenditure, or inflation-adjusted purchasing power.
