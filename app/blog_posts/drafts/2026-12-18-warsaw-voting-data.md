---
title: How Warsaw votes – what 190,916 ballots tell us
slug: warsaw-voting-data
author: Ignacy Janiszewski
date: 2026-12-18
tags: insights
summary: Why do 86% of Warsaw's 2026 citywide voters use all five choices, while most voters in Wieliczka select just one or two? Let's look at ballot lengths, participation and winning projects.
---

In Warsaw's 2026 participatory budget, **53,189 out of 61,668 citywide voters picked exactly five projects**. Five was the maximum. In Wieliczka, where voters could pick as many projects as they wanted, more than half of them selected just one.

We've been collecting individual, anonymous ballots at Pabulib for years, so we can actually look at how people fill them in. Warsaw is particularly interesting because it recently changed its rules. We have data from before the reform, from the first edition under the new rules, and from the next one.

This is the first of two posts. We'll use the data to look at voting behaviour here. In the [second post](/blog/same-ballots-different-winners), we'll count some of these same elections using different rules and see which projects would have won.

## More money, fewer people

Warsaw names its participatory budget (PB) after the year in which the winning projects are to be funded. The 2026 edition, for example, was voted on in June 2025.

Between the 2021 and 2027 editions, the available PB budget grew from PLN 83.1 million to PLN 137.9 million. Over the same period, the number of distinct original voter IDs in our datasets fell from 108,376 to 54,923. That's almost half.

![Two line charts of Warsaw's available participatory budget and distinct voter IDs by edition from 2020 to 2027. The budget rises from PLN 83 million to 138 million while participation falls to about 55,000.](/static/images/blog/warsaw-pb-participation-budget.png)

In 2026 the city introduced a third tier of funding for local projects. There used to be 19 separate competitions (one citywide and 18 district ballots). There are now 75 in Pabulib, including 56 local areas. The idea is to reserve more of the money for projects closer to people's neighbourhoods. The [city's description of the reform](https://warszawa19115.pl/pl/-/bud%C5%BCet-obywatelski-na-2026-r.) explains the new tiers and how residents can vote.

## Four ways to fill in a PB ballot

Imagine there are three projects to choose from – a park, a library and a playground. Depending on the city, your ballot might look like this.

| Voting format | Your ballot | Example from Pabulib |
| --- | --- | --- |
| Single choice (`choose-1`) | Park only | [Wrocław 2022](/preview/Poland_Wroclaw_2022.pb) |
| Approval (`approval`) | ✓ Park, ✓ Library | [Warsaw 2026](/preview/Poland_Warszawa_2026.pb) |
| Ranking (`ordinal`) | 1. Park, 2. Library, 3. Playground | [Kraków 2024](/preview/Poland_Krakow_2024.pb) |
| Points (`cumulative`) | Park 6, Library 3, Playground 1 | [Częstochowa 2025](/preview/Poland_Czestochowa_2025.pb) |

Kraków awarded 3, 2 and 1 points to the projects ranked first, second and third. In Częstochowa, voters could divide their ten points themselves. Both formats let you express how much priority to give to different projects.

Pabulib calls this the `vote_type`. The city also needs a `rule` to decide which projects to fund once the ballots are in. For example, Kraków combined ordinal ballots with the greedy rule, using the projects' total points. We'll look at how those allocation rules work in [part two](/blog/same-ballots-different-winners).

## Give people five choices and they'll usually use five

Approval voting is what Warsaw uses. Put a tick next to each project you support and each receives one vote. A resident could previously tick as many as ten citywide projects and fifteen district projects. Since the reform, the cap is five at each of the three tiers.

Here are the distributions for Warsaw and two cities with quite different ballot designs.

![Four histograms of approval ballot length. Warsaw 2025 peaks at 10 choices (69.7%), Warsaw 2026 at five (86.3%), Wieliczka at one (50.5%), and Świecie at three (93.3%).](/static/images/blog/warsaw-pb-ballot-lengths.png)

| Election | Ballots | Voting limit | Most common choice | Mean length |
| --- | ---: | --- | ---: | ---: |
| [Warsaw citywide 2025](/preview/Poland_Warszawa_2025.pb) | 67,615 | Max. 10 | 10 (69.7%) | 8.55 |
| [Warsaw citywide 2026](/preview/Poland_Warszawa_2026.pb) | 61,668 | Max. 5 | 5 (86.3%) | 4.66 |
| [Warsaw citywide 2027](/preview/Poland_Warszawa_2027.pb) | 44,561 | Max. 5 | 5 (80.6%) | 4.51 |
| [Wieliczka Green Budget 2023](/preview/Poland_Wieliczka_2023_Green_Budget.pb) | 6,586 | No max. | 1 (50.5%) | 2.54 |
| [Assen 2024](/preview/Netherlands_Assen_2024.pb) | 84 | Min. 2 | 2 (39.3%) | 3.39 |
| [Świecie 2024](/preview/Poland_Swiecie_2024_.pb) | 2,553 | Min. 3 | 3 (93.3%) | 3.12 |

In Wieliczka, 4,784 people (72.6%) selected either one or two projects. At the other extreme, **eight people approved all 64 projects**. If the interface lets you, apparently someone will!

Świecie's results are especially interesting. After the experience in Wieliczka, the town introduced a minimum of three approvals. In our file, 2,382 of the 2,553 ballots have exactly three choices. (There are also two recorded one-choice ballots, which we include in these statistics.) You can read about the policy in the [Świecie election report](https://equalshares.net/elections/swiecie-2024/).

There's another nice comparison within Assen itself. In its [2025 edition](/preview/Netherlands_Assen_2025.pb), the minimum was reduced from two choices to one. The most common ballot length was then one (38.6% of 332 ballots). It's a small youth PB and the two editions had different project lists. Still, worth having a look.

The peaks at voting limits suggest that the instructions on the ballot matter. They could affect how people interpret their choices, how much effort they put into picking projects or how strategically they vote. Different years and cities also have different participants and project lists, so these distributions alone cannot tell us how a particular person would vote under a different limit.

And sometimes you simply have very little to choose from. In Warsaw's [Sielce local area](/preview/Poland_Warszawa_2026_Sielce.pb) in 2026, the only project on the ballot was a proposal to support lilacs and plant 30 magnolias. It cost PLN 171,000 and all 259 ballots approved it. That was enough to clear the local 30-vote threshold and secure funding.

## What about diluting your vote?

Say you really want a new playground in your neighbourhood. Should you also vote for four other projects you like?

With approval voting, the playground gets one approval in both cases. Adding four more choices increases support for four possible competitors for the same money. If one of those competitors wins, it might take money that would otherwise have gone to the playground. A voter can therefore have a reason to cast a very short approval ballot, even when additional approvals are free.

Some cities let voters distribute a fixed number of points. This is called **cumulative voting**. Here, giving points to another project directly reduces how many points you have left to give to your favourite.

Take the 2025 citywide PB in [Częstochowa](/preview/Poland_Czestochowa_2025.pb). Voters had ten points to distribute among 44 projects.

- 25,662 of 30,375 ballots (84.5%) gave points to only one project.
- 25,425 ballots gave all ten points to a single project.
- 26 ballots distributed their points across ten different projects.

In [Katowice 2024](/preview/Poland_Katowice_2024.pb), with three points available on the citywide ballot, 66.2% of the 33,695 ballots selected just one project. So even when there's a way to express how strongly you like multiple projects, many voters choose to concentrate their support.

## How counting ballots can be misleading

The Warsaw reform gives us a good lesson in interpreting PB statistics. A person can currently vote at the citywide, district and local levels. We store these competitions in separate `.pb` files. One person may therefore produce three ballot records and up to 15 individual project approvals.

| Warsaw edition | Distinct voters | Ballot records | Project approvals |
| --- | ---: | ---: | ---: |
| 2025 | 75,021 | 141,919 | 1,368,014 |
| 2026 | 72,524 | 190,916 | 844,998 |
| 2027 | 54,923 | 140,721 | 602,036 |

![Two bar charts comparing distinct voter IDs, ballot records and individual project approvals from 2025 to 2027. Ballot records rise in 2026 while approvals drop.](/static/images/blog/warsaw-pb-voters-ballots-approvals.png)

Between 2025 and 2026, the total number of ballot records went **up 34.5%**, while the number of people went down 3.3% and the total number of individual project approvals went down 38.2%. In the same period the mean number of projects approved per person fell from 18.24 to 11.65. This makes sense given the reduction in the maximum number of choices across all tiers from 25 to 15.

Of the 72,524 participants we see in the 2026 files, 54,238 (74.8%) voted at all three levels, 9,916 at two levels and 8,370 at just one. Nearly half of all participants (35,839) marked 15 projects across the three ballots.

A few more statistics, counting each voter ID once in this edition:

- 46,156 were recorded as women (63.6%) and 26,368 as men (36.4%).
- About 60% were aged 30–49.
- Only 416 voted on paper (0.57%). Count the individual level-specific ballots and you get 852 paper records.

## How many voters got at least one project?

Warsaw's 2026 PB had 1,373 projects on the ballots and selected 551. The chance of a project winning and the chance of a voter getting something they wanted depend quite a bit on the tier.

| Level | Projects funded | Approvals of winning projects | Ballots with ≥1 winner |
| --- | ---: | ---: | ---: |
| Citywide | 17 / 83 (20.5%) | 49.4% | 91.3% |
| District | 156 / 424 (36.8%) | 60.5% | 94.8% |
| Local | 378 / 866 (43.6%) | 55.5% | 89.8% |

![A three-panel horizontal bar chart comparing the share of projects funded, approvals given to winning projects, and ballots with at least one approved winner at Warsaw's citywide, district and local levels.](/static/images/blog/warsaw-pb-outcome-by-level.png)

Almost 51% of all citywide approvals went to projects that lost. Yet 91.3% of citywide voters selected at least one eventual winner. Both figures can be true because most voters had ticked five projects.

What happened to the remaining 5,360 citywide ballots? We can break them down by how many projects they approved.

![Bar chart showing the share of Warsaw 2026 citywide ballots with no approved winner. The share falls from 55.0% among one-choice ballots to 5.4% among five-choice ballots.](/static/images/blog/warsaw-pb-zero-winners-by-length.png)

1,348 of the 2,450 voters who approved one project saw it lose. Among the 53,189 voters who approved five projects, 2,853 saw all five lose. In total, across all three tiers, **3,493 people (4.8%)** had none of the projects they approved selected in the 2026 edition.

Of course, voters with more approvals may also favour more popular projects. The difference in the chart is an association, and there is no guarantee that ticking an extra project would have changed any particular ballot's outcome.

Which brings us to the next question. Given the same ballots, could another way of allocating the money give some of those 3,493 people a winning project? Let's find out in [part two](/blog/same-ballots-different-winners).

## About the data

All charts and tables are our own calculations from [Pabulib's public .pb files](https://github.com/pabulib/pabulib_files/tree/433d5522e8c20f554695f7b18e8567405fcac4b5/pb_files). The Warsaw series uses editions 2020–2027 and includes every available citywide, district and local file for each edition. We count ballots at each voting level, distinct project choices on those ballots and distinct original anonymized card IDs across the files of the **same Warsaw edition**. In the 2024 files we map the special IDs assigned to split district ballots back to their original card IDs when counting participants. For 2027 we exclude the 60 synthetic rows representing repeated local indications from the number of participants, ballots and distinct approvals. The public files preserve all 602,096 indications from the official tally. Our behaviour statistics count 602,036 distinct approvals. People with no recorded project selections need not appear in these files. We count projects with `selected=1` as winners. Figures are rounded. The city reports participation of over 73,000 people in 2026, while our count is 72,524 distinct card IDs with a recorded choice.

The city's [2026 information page](https://warszawa19115.pl/pl/-/bud%C5%BCet-obywatelski-na-2026-r.) lists 338 local winners, which would add up to 511 across the three tiers. In the actual files we count 378 local winners, consistent with the total of 551 and the [city's July 2025 press material](https://www.fakt.pl/wydarzenia/polska/warszawa/jak-zaglosowalismy-w-budzecie-obywatelskim/sjyczyn).

This post revisits my [2026 Warsaw report on Medium](https://ijaniszewski.medium.com/bud%C5%BCet-obywatelski-w-liczbach-warszawa-2026-860e55db3c4c) and its [analysis notebook](https://github.com/pabulib/pabulib_process_data/blob/73631c1e0d3cf2e7e331c6a9880cc71c75a92200/src/analytics/wwa_2026_statistics.ipynb), using the newer file snapshot and including the 2027 edition. Earlier citywide reports are available for [2023](https://ijaniszewski.com/pabulib/2023_warszawa_summary) and [2025](https://ijaniszewski.com/pabulib/2025_warszawa_summary).

Have you noticed a strange pattern in your city's ballots? [Find its data in Pabulib](/) or [get in touch](mailto:pabulib@uj.edu.pl).
