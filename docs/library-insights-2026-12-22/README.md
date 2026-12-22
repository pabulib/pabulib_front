# Library-wide blog insights: audit and methodology

Snapshot date: **22 December 2026**. Article: `app/blog_posts/2026-12-22-library-voting-insights.md`.

This analysis reads every `.pb` file in the local `pb_files/` directory. It does not sample cities or extrapolate to the world's PB electorate. The public website's cached statistics and a separate local Git checkout were not used as census totals: they contain different snapshots. `manifest.csv` records the actual 2,394 input filenames, SHA-256 digests, byte sizes, and per-file counts. No individual ballot rows are copied into these audit artifacts.

## Reproduce

From the repository root, with Python 3 and matplotlib installed:

```bash
python3 scripts/blog_library_insights.py
python3 scripts/blog_library_finances.py
MPLCONFIGDIR=/tmp/pabulib-blog-matplotlib python3 scripts/plot_blog_library_insights.py
```

The first command reads the current library and overwrites the aggregates and manifest; future data updates will therefore produce a different snapshot. The second reads project costs and budgets from the files matching that manifest, applies the saved exchange rates and writes `finances.json`. The third generates the nine `library-*.png` figures. The article's prose and alternative text must be checked again after changing the snapshot. See [the finance methodology](finances.md) for monetary scope, exchange rates and exclusions.

## Census: all files

| Measure | Count | Definition |
| --- | ---: | --- |
| Vote records | 9,411,629 | Rows in `VOTES`, including experiments and reconstructed entries |
| Instances | 2,394 | Files, with unique `(country, unit, instance, subunit)` identities |
| Project entries | 41,149 | Rows in `PROJECTS`, identified within their file |
| Selected (code 1, as in Statistics) | 12,557 | `selected` equal to 1 |
| Marked selected including special codes | 12,647 | `selected` equal to 1, 2 or 3 |
| Projects with known status | 37,386 | `selected` equal to 0, 1, 2 or 3 |
| Projects without status | 3,763 | No `selected` value |

Of the selected entries, 12,557 have flag 1, 79 have flag 2 and 11 have flag 3. File comments document the special positive flags as additional or partial funding, including municipal top-ups and reserve allocations. They are counted as selected; they do not prove that the project was built. There are 2,111 files with complete outcome labels and 283 with no outcome labels. Experimental files remain in these census totals.

Files are separate contests or pools, not necessarily whole city elections. Repeated project names across years are distinct project entries. A participant can generate records in several pools and years. No cross-file or longitudinal person deduplication is attempted. Poland contributes 9,083,315 raw rows, or 96.5116% of the census. Country labels also include `Worldwide`, so counting labels would not be a valid country count.

## Voting years

The current files' `date_begin` and `date_end` fields cover voting years **2015–2026**. Nine files have a 2015 starting year: three Wrocław pools, two Cambridge ballot formats, and one file each for Chicago's 49th Ward, Dieppe, Long Beach District 9 and Vallejo. The year counts and earliest filenames are saved in `date-coverage.json`.

The six Stanford files in that earliest year record only `2015`, without month or day. The earliest fully specified start date in the files themselves is Wrocław's **28 September 2015**, with voting ending **12 October 2015**. This does not make Wrocław the first election represented in the collection: coarse year-only dates cannot be ordered against it without external sources.

The article simply states that the voting data go back to 2015. This describes the archived elections, not when Pabulib started collecting them. Edition labels such as 2027 refer to the budget year and can describe ballots cast in 2026.

## Behavioural sample

The analysis keeps **9,256,575 records in 2,361 files** after excluding:

- 33 files marked `experimental=1`, totalling 154,994 rows: three Radom files with 152,118 reconstructed project-point entries, six Zurich experimental files with 1,080 rows, and 24 Mechanical Turk files with 1,796 rows.
- 60 additional rows in Warsaw's 2027 files, identified by voter IDs beginning `999999`, representing repeated indications already belonging to original ballots. The original ballots are retained.

The experimental and reconstructed exclusions overlap; Radom is not subtracted twice. Other splits into separate records for different projects or pools remain, including documented Warsaw 2024 and Poznań 2025 cases. Gdańsk's district portions also remain separate. These decisions preserve a record-based analysis, not a reconstruction of individual people or complete cross-district ballots.

Project choices are deduplicated within each record. There are 42 repeated project indications on 31 retained records; repeated choices do not create an extra project in a ballot-length count. For cumulative concentration, positive point allocations are grouped by project identity. This matters for one Częstochowa record which names the same project more than once. Ordinal outcome analysis requires an unrepeated ranking.

| Format | Census files | Census records | Behaviour records | Records with complete project outcomes |
| --- | ---: | ---: | ---: | ---: |
| Approval | 1,332 | 4,060,598 | 4,059,288 | 3,956,900 |
| Single choice | 533 | 3,447,066 | 3,447,066 | 3,373,006 |
| Cumulative | 348 | 1,005,089 | 852,134 | 781,640 |
| Ordinal | 181 | 898,876 | 898,087 | 825,430 |

## Demographics and voting method

All usable age and sex data in this sample are Polish. Statistics weight each record equally, so large cities, repeated years and multiple tiers carry more weight. They describe the available records, not unique participants, population turnout or causal effects.

- **Age:** integer ages from 0 through 120; no imputed ages or interval midpoints. There are 6,864,686 usable values (74.1601% coverage), 2,391,889 missing values and no remaining out-of-range values. A follow-up scan after source corrections confirmed that all 37 previously invalid values across 30 files were replaced by empty age fields. Those values were already excluded from age statistics, so the valid-age distribution, mean, median and voting-channel comparisons are unchanged. Missing ages are excluded from age denominators and are never treated as zero. Actual zero values are retained: some cities explicitly permit residents of all ages. The sum is 266,628,425 years; mean 38.8406; median 38. The 25th and 75th percentiles are 28 and 48.
- **Age groups:** 813,418 under 18; 1,049,673 aged 18–29; 2,840,134 aged 30–44; 1,168,613 aged 45–59; 766,075 aged 60–74; 226,773 aged 75–120. The displayed `75+` group stops at the cleaning cutoff of 120. Group shares, rather than density per year of age, are plotted; the bins have different widths.
- **Sex:** the supplied `sex` field is normalised to uppercase. There are 4,104,654 F, 2,990,735 M and 2,161,186 missing values, with no other recorded categories. The F/M denominator is 7,095,389 (76.6524% of retained records); the female share is 57.8496%, displayed as 57.8% to one decimal place. All 16 cities and the Łódzkie region with sex data have a female majority after pooling their available years and tiers. This is not a claim about every individual election or the relative turnout of eligible women and men.
- **Method:** 5,825,842 internet, 549,182 paper and 2,881,551 missing. Paper is 8.6146% of the 6,375,024 records with known method. Age comparisons use the intersection with usable ages: 397,279 paper records (mean 44.7788) and 4,858,634 internet records (mean 38.0967). All six cities with both channels have a higher paper mean: Białystok, Bielsko-Biała, Łódź, Rybnik, Warsaw and Wrocław. This pools different years and pools within a city; Bielsko-Biała has only 62 paper records with usable ages. The pooled difference is descriptive, not an effect of voting on paper.

## Format-specific findings

**Approval.** 1,003,098 of 4,059,288 records have one distinct project (24.7112%). One is the modal length. The histogram shows exact lengths 1–15 and a final 16+ bin, so the tail is retained. Voting limits, category constraints, project menus and costs vary. One-project menus contribute 10,612 approval records; the claim does not imply that every short ballot could have been longer.

**Cumulative.** All 852,134 retained records have valid positive point totals. On 608,561 (71.4161%), all positive points are attached to a single distinct project. This is not the fraction assigning a complete allowance to one project. City totals are 197,271/243,804 in Częstochowa, 358,912/528,133 in Katowice, 51,918/78,703 in Gdańsk and 460/1,494 in Toulouse. The chart labels the included editions and different point constraints.

Gdańsk allows voters to distribute their district points across districts; the library divides these choices into separate district files. Toulouse allows seven points in total but no more than three for one project. Consequently, a global total of allegedly “unused” points would be misleading. `under_point_cap` and `gap_to_file_point_caps` in the audit are **file-level diagnostics**, not unspent allowances per person. They are deliberately not used as a headline finding. The draft links the [Gdańsk voting explanation](https://www.gdansk.pl/wiadomosci/331-pomyslow-na-Budzet-Obywatelski-2027-Od-poniedzialku-glosujemy%2Ca%2C317905) and [Toulouse council record](https://deliberations.toulouse.fr/data/archive/20191210_DELIBERATION_19-0648.pdf#page=3).

**Ordinal.** All 825,430 records used for the winner comparison have complete project outcomes and unrepeated rankings. These come from Kraków and Ruda Śląska, with Kraków contributing 788,420. A first-choice winner occurs on 385,555 records (46.7096%). On 221,019 (26.7762%) the first choice loses but a later-ranked project is selected: the first winning position is second on 142,120 records, third on 77,891 and fourth on 1,008. No ranked project is selected on 218,856 (26.5142%). These are matches to the recorded outcome, not a counterfactual recount or a measurement of how decisive the ballot was. Most recorded ordinal ballots are from Kraków, so the result should not be generalised to every ranking system.

**Single choice.** Among 3,373,006 records with complete project outcomes, 1,752,037 (51.9429%) select a marked winner and 1,620,969 (48.0571%) do not. This says nothing about whether a person benefits from other projects. Different budgets, menus and participants prevent interpreting the comparison with ordinal or approval results as an effect of the format. Separately, 99 single-choice files offer exactly one project and contain 43,936 records. These contests may still require an approval threshold; the draft does not claim that voting was unnecessary.

## Verification

The collector checks actual vote rows against `META.num_votes`, actual project rows against `META.num_projects`, unique project IDs within each file, distinct instance identities, the accounting of included/excluded rows, and that each file's modification time is unchanged during its scan. It records malformed rows, invalid points, repeated voter IDs and unknown project references as issues. Apart from the documented repeated project indications, none of those issues were found in this snapshot. No retained ballot is empty or above a declared length or point cap.

A separate scan of metadata and project sections independently reproduced all four headline totals. Additional publication checks compare the aggregate denominators, the prose and figure labels, image paths, and the site's Markdown rendering. The user subsequently moved the article out of `drafts/`; the money section is added to that current file.
