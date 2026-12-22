# GameLens football hypotheses

**Research checkpoint · December 19, 2026**

Start with a football question, identify what GameLens can observe before kickoff, and specify what would count as support after the game. Use outcomes from earlier games to build each pregame input. Treat team execution as an observable proxy that combines coaching, personnel, and opponent effects. Evaluating a specific coaching decision requires play and situation context.

This builds on the existing [matchup collision families](./learning_lite/GameLens_Matchup_Lens_Product_Data_and_Implementation_Spec.md#172-recommended-initial-collision-families), [feature worker](../agg/gamelens_training/update_claim_training_features.py), and [Learning Lite evaluation design](./learning_lite/GameLens_Learning_Lite_Architecture.md#8-algorithm-runway-without-premature-modeling).

## Hypotheses to test

| Football question | Pregame evidence and postgame check | Data needed |
| --- | --- | --- |
| **Finish drives against red-zone resistance.** Does the opponent's defensive history sharpen the offense's red-zone forecast? | Combine the offense's prior TDs per trip with the opponent's prior TDs allowed per trip. Compare with offense-only and offense blended with the league average. Grade touchdowns per red-zone trip. | Existing Tank01-derived Facts. First exploratory replay below. |
| **Protect the passer against a disruptive front.** Does the opposing pass rush change our expectation of how often the offense takes sacks? | Compare the offense's sack rate with the opponent's sack rate and the matchup combination. Use pass attempts plus sacks as the dropback proxy. Grade sack frequency and keep the opportunity count visible. | Existing Tank01-derived Facts. Verify defensive numerator and opportunity coverage before replay. |
| **Stay out of third-and-long.** Which offenses create manageable third downs, and does that carry into the next matchup? | Compare early-down outcomes and the distribution of third-down distances. Grade third-and-long frequency and conversion conditional on distance. | Play-level down, yards to go, and possession. Team-level third-down percentages can support the conversion question. |
| **Adjust after halftime.** Does an offense respond when an opponent takes away what worked early? | Compare opening possessions of the second half with the first half in similar score and time states. Test changes in play mix and efficiency across several games. | Play or drive sequence, clock, score state, and play type. |
| **Use fourth downs well.** Where do teams consistently choose to go, punt, or kick? | Compare all decision opportunities in similar score, field position, time, and distance situations, counting attempts and alternatives. Evaluate the decision and the eventual conversion as separate outcomes. | A play-level record of fourth-down opportunities and choices. Aggregate attempts and conversions describe execution on selected attempts. |

## Five more coaching hypotheses

| Football question | Pregame evidence and postgame check | Data needed |
| --- | --- | --- |
| **Make the opponent one-dimensional.** Can a defense take away an offense's efficient ground game? | Compare the offense's prior rushing yards per attempt with the defense's prior yards allowed per opponent rush. Forecast rushing efficiency from offense history alone, then add the opposing defense and compare both with a league-average blend. Grade yards per attempt and report carries. | Existing Tank01-derived rushing yards and attempts for both teams. Play-level score state would separate competitive situations from clock-killing runs. |
| **Play clean football.** Does a team's history of costly penalties carry into the next game? | Use prior accepted penalties and penalty yards per game. Compare the team's prior rate with the league baseline, then grade accepted penalties and yards separately. Check whether the effect persists across home and away games. | Existing Tank01-derived penalty counts and yards. Identifying drive-killing penalties requires play-level penalty and down context. |
| **Limit the damage after a giveaway.** How often does a defense keep a short field from turning into points? | Track points allowed on the first opponent possession after a giveaway. Compare with league results from similar starting field position, score, and time. Grade the ensuing drive and record turnover-return touchdowns separately. | Turnover events, possession boundaries, drive start, score, and clock. |
| **Close out a one-score lead.** Can the offense keep possession when the other team needs the ball back? | Identify possessions starting up one to eight points in the final five minutes. Use prior possessions in comparable states to estimate the chance of running out the clock. Grade first downs, time removed, and whether the opponent got another meaningful possession. | Drive or play sequence, clock, timeouts, score, and possession. Separate kneel-only possessions from drives that need first downs. |
| **Win field position on punt exchanges.** Does the punt unit consistently leave the opponent with a longer field? | Use prior opponent starting field position after punts, grouped by where the punt originated. Grade the next opponent drive's starting yard line against a league baseline for similar punt locations. Record touchbacks, penalties, and returns to explain the difference. | Punt origin, drive start, and outcomes such as return, touchback, or penalty. |

## First replay · Red-zone finishing and resistance

A read-only query used `Analytics.game_team_metric_facts_2026` for 2026 regular-season Weeks 6–14. For every test week it used TDs and trips from earlier weeks and game dates before that week's opening date. Each offense and opponent defense needed at least 10 prior trips. The team estimates receive the equivalent of 12 trips at the prior league rate for smoothing. Both blends use the same 50/50 weight. The test conditions on a red-zone trip occurring.

| Forecast | Brier score ↓ |
| --- | ---: |
| Prior league average | 0.246495 |
| Offense history | 0.246009 |
| Offense and league-average blend | 0.244951 |
| Offense and actual opponent-defense blend | 0.244734 |

The replay covered 129 games, 251 team-game observations, and 826 trips. The opponent blend improved on offense alone in five of nine weeks and on the league blend in three of nine. Its overall gain over the league blend was 0.000217. Keep this as a candidate for later-week or cross-season confirmation. This replay uses current historical Facts as a reconstruction of earlier inputs. An observed-snapshot replay is needed to measure whether the idea improves the selection of actual GameLens claims. [BigQuery query and results](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_AZ5BJQ3G-VxZtV-fgT8rhM0WazAN?project=nfl-stream-406420)

## Next experiment

Check coverage for protection versus disruption and repeat the offense-only, league-blend, and opponent-blend comparison. If a football signal holds up on later weeks, test whether it improves GameLens headline selection on the same observed pregame claims and with the same headline count. Record the coverage, comparison, and winning and losing weeks before considering it for the feature set.
