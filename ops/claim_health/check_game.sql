-- Supply @away, @home, @game_date and @season.
-- Aggregate each source by game before joining the results to the schedule.
WITH scheduled AS (
  SELECT gameID, gameStatus, gameWeek, gameTime_epoch
  FROM `nfl-stream-406420.League.schedule`
  WHERE away = @away AND home = @home
    AND DATE(gameDate) = @game_date AND CAST(season AS STRING) = @season
),
game_ids AS (
  SELECT DISTINCT gameID FROM scheduled
),
scores AS (
  SELECT s.gameID, COUNT(DISTINCT s.team_type) AS scored_sides
  FROM `nfl-stream-406420.Scores.scores` AS s
  JOIN game_ids AS g ON g.gameID = s.gameID
  WHERE (s.team_type = 'away' AND s.awayPts IS NOT NULL)
     OR (s.team_type = 'home' AND s.homePts IS NOT NULL)
  GROUP BY s.gameID
),
raw_stats AS (
  SELECT m.gameID, COUNT(DISTINCT m.team_abv) AS raw_stat_sides
  FROM `nfl-stream-406420.Analytics.game_metrics_flat` AS m
  JOIN game_ids AS g ON g.gameID = m.gameID
  WHERE m.team_abv IN (@away, @home) AND SAFE_CAST(m.value AS FLOAT64) IS NOT NULL
  GROUP BY m.gameID
),
facts AS (
  SELECT f.game_id, COUNT(DISTINCT f.team_type) AS fact_sides
  FROM `nfl-stream-406420.Analytics.game_team_metric_facts_*` AS f
  JOIN game_ids AS g ON g.gameID = f.game_id
  WHERE _TABLE_SUFFIX = @season AND f.value IS NOT NULL
  GROUP BY f.game_id
),
snapshots AS (
  SELECT p.game_id,
    ARRAY_AGG(STRUCT(p.capture_id, p.captured_at, p.payload_sha256, p.model_version, p.ruleset_version)
              ORDER BY p.captured_at, p.capture_id) AS pregame_snapshots
  FROM `nfl-stream-406420.GameLens_dev.pregame_snapshots` AS p
  JOIN game_ids AS g ON g.gameID = p.game_id
  WHERE p.capture_status = 'captured' AND p.captured_at < p.scheduled_kickoff
  GROUP BY p.game_id
)
SELECT g.gameID, g.gameStatus, g.gameWeek,
  FORMAT_TIMESTAMP('%F %T %Z', SAFE_CAST(g.gameTime_epoch AS TIMESTAMP), 'America/New_York') AS kickoff_et,
  COALESCE(s.scored_sides, 0) AS scored_sides,
  COALESCE(m.raw_stat_sides, 0) AS raw_stat_sides,
  COALESCE(f.fact_sides, 0) AS fact_sides,
  IFNULL(p.pregame_snapshots, []) AS pregame_snapshots
FROM scheduled AS g
LEFT JOIN scores AS s ON s.gameID = g.gameID
LEFT JOIN raw_stats AS m ON m.gameID = g.gameID
LEFT JOIN facts AS f ON f.game_id = g.gameID
LEFT JOIN snapshots AS p ON p.game_id = g.gameID
