---
title: Why we built Pabulib Checker
slug: how-pabulib-checker-validates-pb-data
author: Ignacy Janiszewski
date: 2026-12-18
tags: technical
summary: Twelve voters in two Warsaw districts, two projects funded by a software company, and five older files we still cannot fully explain. How actual problems with voting data shaped Pabulib Checker.
---

Hi!

These days, I can usually spot inconsistencies in a new participatory budgeting (PB) dataset within a couple of hours. After years of developing Pabulib Checker, we have a tool that catches basic problems automatically. A few years ago, we might have missed them altogether!

Errors crop up in cities of all sizes, whatever their PB budget. Warsaw is actually one of my favourite cities to get data from. It has a big budget (well over €25 million in the latest edition), tens of thousands of voters every year, an interesting three-tier voting system and a very responsive PB team. Together we've investigated inconsistencies in three recent editions (2024, 2026 and 2027). Sometimes it's a typo in a spreadsheet, sometimes a bug in the voting software, and sometimes the mistake is ours.

Most of the discrepancies we encounter are small enough to leave the winning projects unchanged. Occasionally they change which projects get funded, with some rather unexpected consequences.

## At first, getting the data was enough

In the early days of Pabulib, the hardest part was actually getting hold of voting data. We would write to the cities, receive an Excel or CSV file (occasionally a PDF), and convert it into our [.pb format](/format). If the city had published the official results, we could usually copy those into the `PROJECTS` section and move on.

Imagine using one of those files for a research project. If you count the individual ballots, will you get the same vote totals as the city published? Will the winning projects fit into the budget? We quickly realised that we couldn't simply assume so.

By July 2023 we had written scripts to run a few basic checks on the files we were collecting.

- Count the voters, votes and projects, and compare them with the declared totals.
- Recalculate project scores in elections where voters could give points.
- Check whether voters stayed within the maximum number of choices.
- Add up the costs of the winning projects and compare them with the budget.

You can still see [one of our original scripts from 2023](https://github.com/pabulib/pabulib_process_data/blob/bac121bd68f55e0fad7b976f3247781be39da0d7/src/run_output_checks.py).

## Three surprises from Warsaw

When we received Warsaw's 2024 voting data, our checks revealed twelve problematic ballots. Each resident could vote for projects in one district, and a software error allowed twelve people to vote in two. One person, for example, picked five projects in Ochota and one in Mokotów.

![An original Warsaw 2024 ballot with five Ochota projects and one Mokotów project, which was separated into two district records using a specially marked voter ID.](/static/images/blog/checker-warsaw-ballot-split.png)

The city had counted all these votes, so we retained them in the appropriate district files. We marked the affected voter IDs so that researchers studying participation can still recognise that the two records belong to the same person. [Ochota file](/preview/Poland_Warszawa_2024_Ochota.pb) · [Mokotów file](/preview/Poland_Warszawa_2024_Mokotow.pb).

We found another discrepancy when processing the 2026 edition: a tree-planting project had 223 votes in the official results and just 222 in the ballots. The city couldn't account for that single vote. We kept the 222 that could be traced to individual ballots and documented the difference. [Wierzbno–Ksawerów file](/preview/Poland_Warszawa_2026_Wierzbno_Ksawerow.pb).

And in the 2027 edition, we found something new. The same project sometimes appeared several times on one ballot. One ballot, for example, contained `1351,1728,1351,654,1351` – project 1351 had been approved three times! Altogether, we found **60 extra approvals on 59 ballots**. The city's investigation revealed that repeated clicks during browser or connection problems could save a choice more than once. We marked the extra approvals so anyone working with the data can reproduce the official totals or count distinct choices per voter. [Gocław file](/preview/Poland_Warszawa_2027_Goclaw.pb).

Recounting these three Warsaw elections showed that their winning projects were unaffected. A software error can also change the outcome, as we saw in Gdynia.

## When a software company had to fund projects

During Gdynia's 2020 election, a bug in the online voting system allowed ballots that should have been rejected. After a recount, some projects initially declared winners had lost their places on the list. The city decided to implement both sets of winners, and the software provider, Asseco Data Systems, paid for two additional projects (PLN 19,200 in total). [City's announcement](https://www.gdynia.pl/mieszkaniec/budzet-obywatelski-2020,8330/dwa-dodatkowe-projekty-bo-2020,551822), [report on the recount](https://bo.gdynia.pl/wp-content/uploads/2021/05/Raport-podsumowujacy-BO-2020_aktualizacja.docx.pdf#page=22) and [updated results](https://bo.gdynia.pl/wp-content/uploads/2021/05/2020-09-16-Zaktualizowane-wyniki-glosowania-BO2020.pdf).

In Babie Doły, the total cost of the funded projects ended up PLN 7,175 above the original PB budget. We mark the extra project as `selected=2` so that researchers can account for its funding correctly. [Babie Doły 2020 file](/preview/Poland_Gdynia_2020_Babie_Doly__small.pb).

## A few more things we didn't expect

**Kraków, 2023 – a project costing PLN 325,000 was entered as PLN 325.** The project had already received 71 votes when it was withdrawn after voting. We retained those choices and gave the project a deliberately unaffordable cost, documented in the file, so an allocation simulation cannot accidentally select the withdrawn proposal. [Nowa Huta file](/preview/Poland_Krakow_2023_Nowa_Huta.pb).

**Rzeszów, 2026 – 94 people voted for a missing project.** A proposal to preserve a stadium floodlight appeared on the ballots but was absent from the city’s project results table. We recovered its title and cost from the original voting list so that all 94 choices could be included in the dataset. [Election file](/preview/Poland_Rzeszow_2026_GENERALA_GROTA_ROWECKIEGO.pb).

**Budapest, 2025 – some votes could no longer be traced to voters.** The city reported 137,786 online project selections. From the available individual ballots, we could reconstruct 137,750 of them. The accounts associated with the remaining 36 selections had been deleted. We use 137,750 as the total of the online votes in our file and explain the gap in the comments. The official winners also reflect paper ballots, which are missing from the individual voting data. [Budapest file](/preview/Hungary_Budapest_2025.pb).

You can find many more cases on the [dataset comments page](/details). We try to document how each unusual case was handled so the next researcher has the information they need.

## What Checker checks today

In December 2024 we made Checker a standalone project, and in April 2026 we [introduced it on the website](/blog/gdynia-checker-format-updates). Today it checks the file format, individual ballots, project totals and the consistency of the reported outcome.

| What we check | Examples |
| --- | --- |
| File structure | Does the file contain the required fields in the expected format? Are the dates, costs and IDs valid? |
| Project totals | Do the votes and scores in the project table match the individual ballots? |
| Ballots | Does every referenced project exist? Has anyone exceeded the voting limit, assigned too many points or approved the same project twice? |
| Election outcome | Does the spending fit the budget? Can we reproduce the winning projects using the declared rule, for example greedy or the Method of Equal Shares? |

Here's what the report looks like if the project table says six people approved a project but the ballots contain only five approvals.

![The actual Upload & Check interface, showing an error for a demonstration file. The project table reports six votes and the ballots contain five.](/static/images/blog/checker-report.jpg)

In [Upload & Check](/upload), a file with errors cannot be submitted. With warnings, we can still accept it after reviewing the explanation. Some elections have additional rules or exceptional circumstances that need to be documented.

Take [Amsterdam Centrum 2020](/preview/Netherlands_Amsterdam_2020_Centrum.pb). The election had spending limits for individual neighbourhoods and a custom allocation rule. Ordinary greedy would select different projects, and some money was left over. Checker reports two warnings, giving anyone analysing the file a reason to read the description of the local rules.

![The Checker report for Amsterdam Centrum 2020, showing zero errors and two warnings about unused budget and the custom greedy rule.](/static/images/blog/checker-amsterdam-warnings.png)

## Where we are today

We've now checked all 2,338 files in the library. **2,215 passed without errors or warnings, 118 had warnings, and five had errors.**

![The Pabulib admin Checker dashboard showing all 2,338 files checked, with 2,215 correct, 118 warnings, five errors and zero failed checks.](/static/images/blog/checker-admin-overview.png)

When we first went back through the older datasets, there were many more cases to investigate. In February 2026, I sent Warsaw a list of 19 cases in which we couldn't reproduce the winners. By the end of March we had managed to explain 14 of them by working through historical results and the rules that applied in different editions.

You can see the validation status on each dataset card and open the detailed report from the file preview.

![Two Pabulib dataset cards showing the green Valid label for Warsaw 2023 and the orange Warning label for Amsterdam Centrum 2020.](/static/images/blog/checker-dataset-status-labels.png)

### Why do five files still have errors?

All five are historical Warsaw datasets from the years before we routinely checked the files. Three are from 2018 ([Las](/preview/Poland_Warszawa_2018_Las.pb), [Wawrzyszew](/preview/Poland_Warszawa_2018_Wawrzyszew.pb) and [Ursynów Wysoki-Południowy](/preview/Poland_Warszawa_2018_Ursynow_Wysoki_Poludniowy.pb)) and two from 2020 ([Białołęka](/preview/Poland_Warszawa_2020_Bialoleka.pb) and [Targówek](/preview/Poland_Warszawa_2020_Targowek.pb)). In each case the reported winners differ from the allocation we reconstruct from the project totals, budget and declared voting rule. For 2018 this is greedy with a minimum vote threshold, and for 2020 it is ordinary greedy. The reason for the differences is still unclear.

![The five remaining Warsaw datasets flagged by Checker, with project IDs showing exactly where the recorded winners differ from the reconstructed results.](/static/images/blog/checker-warsaw-remaining-errors.png)

For example, in [Las, Wawer, 2018](/preview/Poland_Warszawa_2018_Las.pb), a project offering social media training to older residents cost PLN 5,000 and had 93 votes. The official allocation left PLN 6,864 unspent, and the minimum support required was 39 votes. Why wasn't the project funded?

Some of the cases we've already resolved were similar. In Warsaw's 2024 citywide election, a proposal to install defibrillators lost funding because it would have conflicted with a winning district proposal for the same schools. The city explained that the regulations gave the district project priority. We documented this and recorded the rule as `greedy-exclusive`. [Citywide dataset](/preview/Poland_Warszawa_2024.pb).

We've emailed Warsaw's PB team about all five cases. The team has asked for patience. Investigating results from several years ago under different regulations takes considerable time, especially when they're also preparing the next PB edition. For now, these five cases remain unresolved.

We keep the original outcomes and make the unresolved discrepancies visible, so researchers can decide how to use the data. As we resolve cases, we document what we've learnt and track corrections in [the file history](https://github.com/pabulib/pabulib_files).

## Why we keep older versions

Checking the entire library also led us to correct many files that researchers had already downloaded. If someone used one of those files in a study, they should be able to download that exact version again. That's one of the reasons we [introduced dataset version history](/blog/rule-comparison-versioning-newsletter).

Take [Warsaw 2023](/preview/Poland_Warszawa_2023.pb), which now has three versions. From the preview page, you can see when each version was current and download any of them to reproduce an earlier analysis.

![The version history of the Warsaw 2023 citywide dataset, showing three downloadable versions and their dates.](/static/images/blog/checker-dataset-version-history.png)

If you have voting data we can check, or an unusual case from your own city's PB, [please get in touch](mailto:pabulib@uj.edu.pl). And if you'd like to look at the Checker code, [it's on GitHub](https://github.com/pabulib/checker).

What else do you think we should be checking? :)
