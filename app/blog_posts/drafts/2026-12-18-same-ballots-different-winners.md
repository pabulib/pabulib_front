---
title: Same ballots, different winners – how PB rules matter
slug: same-ballots-different-winners
author: Ignacy Janiszewski
date: 2026-12-18
tags: insights
summary: What happens when we count the same participatory budget with a different rule? A PLN 500,000 thought experiment, real Warsaw results and an election that already used Equal Shares.
---

[EDITORIAL NOTE: Add links to the previous post before publication.]

In the first post, we looked at Warsaw's PB ballots and saw that most voters use as many choices as they're allowed. In 2027, 35.7% of the individual citywide approvals went to projects that eventually lost. What can we do about that?

Imagine that tomorrow your city announces a new method of counting its participatory budget (PB). You would still tick the same boxes on the ballot and the city would still have the same amount of money to spend. Could this produce a very different result?

It certainly could. In Warsaw's Bielany district, with PLN 5.5 million on the table and exactly the same 4,915 ballots, we can get anywhere from **14 to 60 winning projects** using different rules available in Pabustats.

There are two decisions a city makes about its PB. The **ballot format** determines how people express their preferences, as we saw with approval, ordinal and cumulative ballots, and limits on the number of choices, in the first post. The **allocation rule** determines which projects win using those ballots and the project costs. Here we'll keep Warsaw's approval ballots and try different allocation rules.

## How cities usually decide which projects win

The standard method, often called **greedy**, ranks projects by their total support (votes for approval ballots, points in a points-based system) and goes down the list. Any project that fits in the remaining budget is funded. If a project is too expensive at that point, the city skips it and looks for the next one. This is simple enough to do in a spreadsheet.

Here's an imaginary PLN 100,000 budget, with three proposals and three groups of voters.

| Project | Cost (PLN) | Approvals |
| --- | ---: | ---: |
| Renovate a square | 100,000 | 150 |
| Plant trees | 50,000 | 100 |
| Outdoor gym | 50,000 | 100 |

Under ordinary greedy, the square renovation takes the entire budget. Another rule, called **greedy by score per cost**, compares the number of approvals per złoty spent at each step. The square has 1.5 approvals per PLN 1,000, and each smaller project has 2.0. The trees and the gym can both be funded and receive 200 approvals in total, versus 150 for the square.

In real elections, the same voter may back several of these choices. From the project totals alone, we cannot tell whether the 200 approvals belong to 100 people, 200 people, or some number in between. That's one reason the individual ballots we store in Pabulib are so valuable.

### Two votes can make a difference

Warsaw also added minimum support thresholds in its 2026 edition. A project needs at least 3,000 approvals on the citywide ballot, 150 at the district level or 30 in a local area.

In [Bemowo's 2026 district PB](/preview/Poland_Warszawa_2026_Bemowo.pb), a series of beach volleyball tournaments received 148 votes. It would have cost PLN 10,000, and the district had PLN 13,081 left after funding its 13 winners. Two more votes would have made it eligible and there was enough money left for it.

This is a small example of how a city's rules can determine its outcomes, even after the votes have been counted. A change to the threshold as well as a change to the counting method can affect the result.

## The 51% problem

Let's take an intentionally extreme example from [my original explanation of Pabulib](https://ijaniszewski.com/pabulib). Our imaginary city has two neighbourhoods, 1,000 voters and one combined PB pot of PLN 500,000. A is home to 510 voters and B to 490. Each neighbourhood proposes three projects costing PLN 300,000, PLN 150,000 and PLN 50,000. Every voter supports all three projects in their own neighbourhood.

Because A has 510 approvals per project and B has 490, ordinary greedy funds A's three projects and spends the entire PLN 500,000 there. Nearly half the participants backed no winning project.

![Illustration comparing shares of voters with how the budget is spent under greedy and the Method of Equal Shares. Greedy gives PLN 500,000 to neighbourhood A, while basic MES gives PLN 200,000 to each neighbourhood and leaves PLN 100,000 unspent.](/static/images/blog/pb-rules-majority-example.png)

In a real city, many projects attract support across neighbourhood boundaries. The example is deliberately simplified to illustrate the problem of overlapping support: the same majority of voters can prevail repeatedly in the project ranking.

## What if we gave each voter a piece of the budget?

The **Method of Equal Shares (MES)** is a voting rule developed by researchers in computational social choice. Its idea for approval ballots is quite intuitive. Start by dividing the money equally among the people who voted. These are accounting shares for the election. The municipality pays for and delivers the projects.

In our fictional city, everyone starts with PLN 500. Then:

1. For a project to be affordable, its supporters must have enough money between them to cover its cost.
2. For each affordable project, calculate the smallest contribution per supporter that would cover its cost. A voter who has less than this amount left contributes their remaining share.
3. Fund the project with the lowest such contribution, deduct the payments from its supporters' balances and repeat.

For this example, the PLN 300,000 projects are too expensive from the very beginning. The residents of A collectively have PLN 255,000, and the residents of B PLN 245,000. The PLN 50,000 projects can be bought for roughly PLN 98 per voter in A and PLN 102 per voter in B, so both get funded. Each group can then pay for its PLN 150,000 project.

Both neighbourhoods get two projects. The method has spent PLN 400,000, and at that point neither of the remaining projects can fit even within the PLN 100,000 left in the entire pot.

### What happens to the remaining money?

Basic MES can finish with an unspent balance because it requires projects to be funded from the remaining virtual money of the people who approved them. There are several ways to complete the allocation.

- **MES + greedy completion** runs MES first, then goes through the remaining projects by vote count to fund any that fit the actual leftover budget.
- **MES + Add1** increases the virtual per-person budget and reruns the calculation within the actual public spending limit. In Pabustats we use increments equal to 1% of the initial per-person share. The outcome may still leave some money unspent.
- A **comparison step** can also compare the popularity of the MES allocation and the ordinary greedy allocation to decide which one to adopt.

These details have real consequences. The name of a rule, its completion method, thresholds and tie-breaking rules are all useful parts of a PB dataset. The [official MES explanation](https://equalshares.net/explanation/) and [guide to completion methods](https://equalshares.net/implementation/completion/) go through the algorithms in more detail.

## Let's try it on an actual Warsaw election

We don't have to rely on extreme examples. In the [2025 edition in Bielany](/preview/Poland_Warszawa_2025_Bielany.pb), 4,915 voters chose among 104 proposals competing for PLN 5,500,692. The city used ordinary greedy and funded 14 projects.

We can reproduce other allocations using the original ballots. Here are four results using [Pabustats](/pabustats/) and its Pabutools-based rule engine.

| Rule | Projects funded | Budget spent (PLN) | Voters with ≥1 winner |
| --- | ---: | ---: | ---: |
| Official (greedy) | 14 | 5,499,910 | 85.78% |
| [Greedy by score/cost](/preview/Poland_Warszawa_2025_Bielany.pb?rule=greedy-cost-ratio#comparison) | 60 | 5,451,190 | 91.86% |
| [MES + greedy completion](/preview/Poland_Warszawa_2025_Bielany.pb?rule=equalshares%2Fgreedy#comparison) | 52 | 5,497,330 | 91.88% |
| [MES + Add1](/preview/Poland_Warszawa_2025_Bielany.pb?rule=equalshares%2Fadd1#comparison) | 58 | 5,318,690 | 91.84% |

Compare the official result with MES + greedy completion. Both spend virtually all the PLN 5.5 million. With MES + greedy, the number of voters who supported none of the funded projects falls from 699 to 399. There are 332 voters who gain at least one winning project and 32 who lose their last winning project. The average number of approved winners per ballot goes from 3.34 to 6.12.

![Histogram of the number of successful project choices per voter in Bielany 2025. The official result peaks at four choices, MES with greedy completion peaks at eight, and the zero-winner group shrinks from 699 to 399 voters.](/static/images/blog/pb-rules-bielany-winning-choices.png)

What changes on the actual winners' list? Ten of the original 14 projects stay, four drop out and 42 previously losing projects are added. Here are a few of the latter, with abbreviated English names.

| Project | Approvals | Cost (PLN) |
| --- | ---: | ---: |
| New books for Bielany libraries | 944 | 299,000 |
| Bird murals and nesting boxes at schools | 925 | 159,900 |
| Self-defence course for women | 631 | 15,000 |
| Author visits and workshops at local libraries | 299 | 14,000 |
| Theatre performances and carnival balls at libraries | 293 | 27,000 |
| A series of Warsaw talks at the library | 108 | 6,000 |

Substantial projects that would lose funding in this simulation include the renovation of the bicycle path and pavement on Conrada Street (PLN 970,000, 1,436 approvals), a plan to remove concrete and add greenery (PLN 750,000, 1,430 approvals), a public toilet (PLN 800,000, 1,175 approvals) and a roadside tree care project (PLN 500,000, 1,030 approvals).

The difference matters. A city may consider a large infrastructure proposal particularly valuable. Counting how many projects each voter got says little about their actual sizes or how much the voter cares about each. And the score-per-cost rule funds even more projects in this election. A useful comparison should look at several measures, including overall support, distribution of funded choices, project costs, the budget left over and which specific proposals win.

Try the [Bielany comparison yourself](/preview/Poland_Warszawa_2025_Bielany.pb?rule=equalshares%2Fgreedy#comparison). The project names in the tool are the original Polish titles.

## What if we run the same simulation in every district?

Bielany is a striking case, so let's look beyond it. We ran MES + greedy completion on all 18 district datasets of Warsaw's 2025 edition, using each district's original budget and ballots. Across 74,304 district ballots, the share with at least one approved winner increases from 88.78% to 93.52%. In the alternative allocation, 4,152 voters gain representation and 634 lose it, a net gain of 3,518 voters. The total number of winning district projects goes from 273 to 657, with spending falling slightly from PLN 73.95 million to PLN 73.59 million.

![Horizontal bar chart showing the change in representation under simulated MES with greedy completion in all 18 Warsaw districts in 2025. Wawer gains 10.21 percentage points, 16 other districts gain, and Wilanów loses 0.36 percentage points.](/static/images/blog/pb-rules-warsaw-districts-coverage.png)

[Wawer](/preview/Poland_Warszawa_2025_Wawer.pb?rule=equalshares%2Fgreedy#comparison) has the biggest improvement in this measure, from 86.03% to 96.24% of voters with at least one winning choice. [Wilanów](/preview/Poland_Warszawa_2025_Wilanow.pb?rule=equalshares%2Fgreedy#comparison) goes the other way, from 99.14% to 98.78%. There, eight voters gain representation and thirteen lose it, even though the number of funded projects increases from ten to thirteen. The citywide ballot is a separate election and is excluded from these district comparisons.

## A municipality that has already switched

In 2023 Wieliczka used MES with Add1 and the comparison step for its [Green Million budget](/preview/Poland_Wieliczka_2023_Green_Budget.pb). There were 64 projects, 6,586 voters and PLN 1 million to spend. The official result funded 30 projects costing PLN 995,079.

We can reverse the experiment. Keep these actual ballots and run [ordinary greedy](/preview/Poland_Wieliczka_2023_Green_Budget.pb?rule=greedy#comparison) instead.

![Two bar charts comparing the actual MES outcome in Wieliczka with simulated greedy. MES funded 30 projects versus 23, and 17.8% of voters had no approved winner versus 27.6% under greedy.](/static/images/blog/pb-rules-wieliczka-results.png)

Compared with greedy, the actual MES result had 648 fewer voters whose entire ballot would have lost. Specifically, 986 people got at least one winner through the official rule who would have got none with greedy. Conversely, 338 people would have got at least one winning project under greedy but had none in the official result.

The numbers alone also miss something interesting about the geography. For example, the actual MES winners included a PLN 51,732 improvement to the bus turnaround area in Byszyce (229 votes) that ordinary greedy would have left unfunded. The published [Wieliczka election report](https://equalshares.net/elections/zielony-milion/) includes maps showing how the two methods would have distributed funded projects across the municipality. It also explains why individual projects won or lost, taking account of the other proposals supported by the same voters.

Wieliczka was an early real-world deployment. [Świecie](https://equalshares.net/elections/swiecie-2024/) adopted a version of MES for its 2024 PB, introducing a ballot minimum of three choices and an eligibility condition related to project cost. These experiments matter because we can examine both the voting behaviour and the outcome after a municipality chooses different rules.

## Why we collect the ballots

Whenever we receive a spreadsheet or other export from a PB organizer, we convert the results and anonymous ballots into the [Pabulib format](/format), check them with our [open-source Checker](https://github.com/pabulib/checker) and publish the files with budget metadata and the recorded allocation rule. The data are then available to anyone who wants to recount a real election. The [processing scripts](https://github.com/pabulib/pabulib_process_data) and [file history](https://github.com/pabulib/pabulib_files) are public too.

For an organizer considering a different rule, the previous edition offers a good starting point. On the exact same ballots, what would the change do to a large park or a small workshop? How many voters would gain or lose representation? How much money would be left, and where would funded projects be located? Pabulib makes these questions empirically answerable.

The exercise is a counterfactual. If a municipality actually changes its rules, proposals and voting behaviour may change too, just as we saw with ballot limits in part one. Simulations help quantify the direct effects of the allocation procedure and give organizers something concrete to discuss with residents.

Try an election that you know in [Pabustats](/pabustats/). We'd love to hear which projects you expected to win and what the alternative calculation tells you. If you'd like to work on the methods themselves, there's also [Pabutools](https://github.com/COMSOC-Community/pabutools) and the [research paper on proportional participatory budgeting](https://arxiv.org/abs/2008.13276).

Cheers!

## About the calculations

The fictional examples are illustrative. The Warsaw district and Wieliczka results were calculated from the public [Pabulib file snapshot](https://github.com/pabulib/pabulib_files/tree/433d5522e8c20f554695f7b18e8567405fcac4b5/pb_files) with Pabustats' rule comparison engine (`pabutools==1.2.3`, score utilities for MES). Official selected projects and project costs come from the files. A represented voter is a ballot with at least one approved project in the selected set. The Warsaw district sources are from before the introduction of the new support thresholds, so there's no threshold to remove in the alternative calculations. In other cities and editions, the alternative rules in Pabustats may omit special municipal eligibility constraints. Take those into account when interpreting the differences.
