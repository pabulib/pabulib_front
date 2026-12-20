---
title: Why we built Pabulib Checker
slug: how-pabulib-checker-validates-pb-data
author: Ignacy Janiszewski
date: 2026-12-18
tags: technical
summary: Twelve voters who each voted in two Warsaw districts, two projects funded by a software company, and five older files we still cannot fully explain. How problems with voting data shaped Pabulib Checker.
---

Hello, my dear Pabulistas!

In Warsaw's 2024 PB, voters could choose projects in only one district. Yet in the data, we found twelve people who had voted in two. In another edition, a project had 223 votes in the official results and 222 in the ballots.

Warsaw is one of my favourite cities to get data from: a PB budget of over €25 million, tens of thousands of voters and lots of projects to study. Its PB team is also very responsive, and together we've investigated inconsistencies in the 2024, 2026 and 2027 editions. Even with that much money involved, mistakes happen. Sometimes it's a typo in a spreadsheet, sometimes a bug in the voting software, and sometimes the mistake is ours.

That's why we built Pabulib Checker to catch discrepancies like these before the data is used for research.

## At first, getting the data was enough

In the early days of Pabulib, the hardest part was getting hold of voting data. We would write to cities and receive individual ballot data in an Excel or CSV file (occasionally a PDF). We collected project details and official results from city websites and combined them with the ballot data in our [.pb format](/format).

At first, we didn't check whether those results agreed with the individual ballots. We now know from experience that almost every dataset we receive contains inconsistencies.

By July 2023 we had written scripts to run a few basic checks on the files we were collecting.

- Count the voters, votes and projects, and compare them with the declared totals.
- Recalculate project scores in elections where voters could give points.
- Check whether voters stayed within the maximum number of choices.
- Add up the costs of the winning projects and compare them with the budget.

You can still see [one of our original scripts from 2023](https://github.com/pabulib/pabulib_process_data/blob/bac121bd68f55e0fad7b976f3247781be39da0d7/src/run_output_checks.py).

## What we found in the data

### Three surprises from Warsaw

In the 2024 edition, voters were supposed to choose projects in one district. A software error let those twelve people vote in two. One picked five projects in Ochota and one in Mokotów.

![An original Warsaw 2024 ballot with five Ochota projects and one Mokotów project, which was separated into two district records using a specially marked voter ID.](/static/images/blog/checker-warsaw-ballot-split.png)

The city had counted all these votes, so we kept them in the appropriate district files. We marked the voter IDs to show when two district records came from the same person. [Ochota file](/preview/Poland_Warszawa_2024_Ochota.pb) · [Mokotów file](/preview/Poland_Warszawa_2024_Mokotow.pb).

In Wierzbno–Ksawerów in 2026, a tree-planting project had 223 votes in the official results, but only 222 in the ballot data. The city couldn't explain the difference. Since it was just one vote and didn't change the winners, we kept 222 and added a note in the file. [Wierzbno–Ksawerów file](/preview/Poland_Warszawa_2026_Wierzbno_Ksawerow.pb).

In the 2027 edition (voted on in June 2026), some ballots listed the same project more than once. One contained `1351,1728,1351,654,1351` – project 1351 appeared three times! Across the election, we found **60 extra approvals on 59 ballots**. The city confirmed that repeated clicks during browser or connection problems could save a choice more than once. We marked the extra approvals so researchers can reproduce the official totals or count distinct choices per voter. [Gocław file](/preview/Poland_Warszawa_2027_Goclaw.pb).

The winning projects in all three Warsaw editions were unaffected.

### When a software company had to fund projects

During Gdynia's 2020 election, a bug in the online voting system allowed ballots that should have been rejected. After a recount, some projects initially declared winners had lost their places on the list. The city decided to implement both sets of winners, and the software provider, Asseco Data Systems, paid for two additional projects (PLN 19,200 in total). [City's announcement](https://www.gdynia.pl/mieszkaniec/budzet-obywatelski-2020,8330/dwa-dodatkowe-projekty-bo-2020,551822), [report on the recount](https://bo.gdynia.pl/wp-content/uploads/2021/05/Raport-podsumowujacy-BO-2020_aktualizacja.docx.pdf#page=22) and [updated results](https://bo.gdynia.pl/wp-content/uploads/2021/05/2020-09-16-Zaktualizowane-wyniki-glosowania-BO2020.pdf).

In Babie Doły, the funded small projects cost PLN 7,175 more than their original budget. We mark the extra project as `selected=2` because it was funded outside that budget. [Babie Doły 2020 file](/preview/Poland_Gdynia_2020_Babie_Doly__small.pb).

### A few more things we didn't expect

**Kraków, 2023 – a project costing PLN 325,000 was entered as PLN 325.** It received 71 votes and was withdrawn after voting ended. We kept those choices and recorded an artificial cost of PLN 999,999,999, with an explanation in the comments, to keep allocation simulations from selecting the withdrawn project. [Nowa Huta file](/preview/Poland_Krakow_2023_Nowa_Huta.pb).

**Częstochowa, 2024 – a free project recorded as costing PLN 1.** A small change to the timing of traffic lights had a cost of zero in the source data. We use a symbolic PLN 1 in our file to avoid problems when software processes projects with no cost. The comment explains the substitution. [Częstochówka–Parkitka file](/preview/Poland_Czestochowa_2024_Czestochowka_-_Parkitka.pb).

**Wrocław, 2023 – a dog park changed voting categories after collecting 141 votes.** “Pupilodrom” was mistakenly listed as a citywide project before being moved to the local pool. That made some ballots look as if voters had chosen two local projects, although they were allowed only one. We split and marked the affected records to preserve the city's vote totals. [Wrocław file](/preview/Poland_Wroclaw_2023_local.pb).

**Rzeszów, 2026 – 94 people voted for a missing project.** A proposal to preserve a stadium floodlight appeared on the ballots but was absent from the city’s project results table. We recovered its title and cost from the original voting list. [Election file](/preview/Poland_Rzeszow_2026_GENERALA_GROTA_ROWECKIEGO.pb).

**Budapest, 2025 – some votes could no longer be traced to voters.** The city reported 137,786 online project selections, but the available ballots accounted for 137,750. The accounts associated with the remaining 36 selections had been deleted. Our file uses the total from the available ballots and explains the gap in the comments. The official winners also reflect paper ballots, which are missing from the individual voting data. [Budapest file](/preview/Hungary_Budapest_2025.pb).

More cases and explanations are on the [dataset comments page](/details).

## What Checker checks today

In December 2024 we made Checker a standalone project, and in April 2026 we [introduced it on the website](/blog/gdynia-checker-format-updates).

| What we check | Examples |
| --- | --- |
| File structure | Does the file contain the required fields in the expected format? Are the dates, costs and IDs valid? |
| Project totals | Do the votes and scores in the project table match the individual ballots? |
| Ballots | Does every referenced project exist? Has anyone exceeded the voting limit, assigned too many points or approved the same project twice? |
| Election outcome | Does the spending fit the budget? Can we reproduce the winning projects using the declared rule, for example greedy or the Method of Equal Shares? |

Here's what the report looks like if the project table says six people approved a project but the ballots contain only five approvals.

![The actual Upload & Check interface, showing an error for a demonstration file. The project table reports six votes and the ballots contain five.](/static/images/blog/checker-report.jpg)

In [Upload & Check](/upload), a file with errors cannot be submitted. With warnings, we can still accept it after reviewing the explanation.

You can see the validation status on each dataset card and open the detailed report from the file preview.

![Two Pabulib dataset cards showing the green Valid label for Warsaw 2023 and the orange Warning label for Amsterdam Centrum 2020.](/static/images/blog/checker-dataset-status-labels.png)

### When a flagged result has an explanation

Take [Amsterdam Centrum 2020](/preview/Netherlands_Amsterdam_2020_Centrum.pb). The election had spending limits for individual neighbourhoods and a custom allocation rule. Ordinary greedy would select different projects, and some money was left over. Checker reports two warnings, for the custom rule and unused budget; the file's comments explain both.

![The Checker report for Amsterdam Centrum 2020, showing zero errors and two warnings about unused budget and the custom greedy rule.](/static/images/blog/checker-amsterdam-warnings.png)

In Bielsko-Biała's 2027 edition, the Leszczyny dog park received 148 votes, but a workshop project with 143 was selected instead. The dog park conflicted with a citywide pumptrack on the same site. That project had 1,119 votes and was selected for funding. Checker flags a possible mismatch with ordinary greedy; the file's comment explains the exclusion. [Leszczyny file](/preview/Poland_Bielsko-Biala_2027_Leszczyny.pb).

## Where we are today

As of December 2026, we've checked all 2,338 files in the library. **2,215 passed without errors or warnings, 118 had warnings, and five had errors.**

![The Pabulib admin Checker dashboard showing all 2,338 files checked, with 2,215 correct, 118 warnings, five errors and zero failed checks.](/static/images/blog/checker-admin-overview.png)

### Why do five files still have errors?

In February 2026, I sent Warsaw 19 cases in which we couldn't reproduce the winners. By the end of March, we had explained 14 by checking historical results and the rules for each edition. The remaining five are still unresolved.

All five are older Warsaw datasets: three from 2018 ([Las](/preview/Poland_Warszawa_2018_Las.pb), [Wawrzyszew](/preview/Poland_Warszawa_2018_Wawrzyszew.pb) and [Ursynów Wysoki-Południowy](/preview/Poland_Warszawa_2018_Ursynow_Wysoki_Poludniowy.pb)), and two from 2020 ([Białołęka](/preview/Poland_Warszawa_2020_Bialoleka.pb) and [Targówek](/preview/Poland_Warszawa_2020_Targowek.pb)). In each case the reported winners differ from the allocation we reconstruct from the project totals, budget and declared voting rule. For 2018 this is greedy with a minimum vote threshold, and for 2020 it is ordinary greedy.

![The five remaining Warsaw datasets flagged by Checker, with project IDs showing exactly where the recorded winners differ from the reconstructed results.](/static/images/blog/checker-warsaw-remaining-errors.png)

For example, in [Las, Wawer, 2018](/preview/Poland_Warszawa_2018_Las.pb), a project offering social media training to older residents cost PLN 5,000 and had 93 votes. The official allocation left PLN 6,864 unspent, and the minimum support required was 39 votes. Why wasn't the project funded?

We've followed up with Warsaw's PB team about these five cases, including Las. They've asked for patience, but we have not yet received an explanation. We keep the original outcomes and document the discrepancies so researchers can decide how to use the data.

### Why we keep older versions

When we correct a file, someone may already have used it in a study. We track corrections [on GitHub](https://github.com/pabulib/pabulib_files), and our new [dataset version history](/blog/rule-comparison-versioning-newsletter) lets researchers download the exact version they used directly from the file preview. [Warsaw 2023](/preview/Poland_Warszawa_2023.pb), for example, has three versions. The preview page shows when each was current and offers all three for download.

![The version history of the Warsaw 2023 citywide dataset, showing three downloadable versions and their dates.](/static/images/blog/checker-dataset-version-history.png)

If you have voting data we can check, or an unusual case from your own city's PB, [please get in touch](mailto:pabulib@uj.edu.pl). And if you'd like to look at the Checker code, [it's on GitHub](https://github.com/pabulib/checker).

What else do you think we should be checking? :)
