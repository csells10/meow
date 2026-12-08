-- Supply @away, @home, @game_date and @season. Scores, raw stats, and facts are
-- counted independently so a join cannot multiply records and mask a missing side.
SELECT s.gameID, s.gameStatus, s.gameWeek,
  FORMAT_TIMESTAMP('%F %T %Z', SAFE_CAST(s.gameTime_epoch AS TIMESTAMP), 'America/New_York') AS kickoff_et,
  (SELECT COUNT(DISTINCT team_type) FROM `nfl-stream-406420.Scores.scores`
   WHERE gameID=s.gameID AND ((team_type='away' AND awayPts IS NOT NULL)
       OR (team_type='home' AND homePts IS NOT NULL))) AS scored_sides,
  (SELECT COUNT(DISTINCT m.team_abv) FROM `nfl-stream-406420.Analytics.game_metrics_flat` m
   WHERE m.gameID=s.gameID AND m.team_abv IN (s.away, s.home)
     AND SAFE_CAST(m.value AS FLOAT64) IS NOT NULL) AS raw_stat_sides,
  (SELECT COUNT(DISTINCT team_type) FROM `nfl-stream-406420.Analytics.game_team_metric_facts_*`
   WHERE _TABLE_SUFFIX=@season AND game_id=s.gameID AND value IS NOT NULL) AS fact_sides,
  ARRAY(SELECT AS STRUCT capture_id, captured_at, payload_sha256, model_version, ruleset_version
        FROM `nfl-stream-406420.GameLens_dev.pregame_snapshots`
        WHERE game_id=s.gameID AND capture_status='captured' AND captured_at<scheduled_kickoff
        ORDER BY captured_at) AS pregame_snapshots
FROM `nfl-stream-406420.League.schedule` s
WHERE s.away=@away AND s.home=@home AND DATE(s.gameDate)=@game_date AND CAST(s.season AS STRING)=@season
