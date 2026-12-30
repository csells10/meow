-- Read only. CP2 fixture selection against the isolated serving datasets.
WITH finals AS (
  SELECT DISTINCT gameID, gameDate, season, away, home,
    LEAST(teamIDAway, teamIDHome) AS team_low,
    GREATEST(teamIDAway, teamIDHome) AS team_high
  FROM `nfl-stream-406420.League_dev.schedule`
  WHERE seasonType IN ('Regular Season', 'Postseason')
    AND gameStatus IN ('Final', 'Final/OT')
    AND teamIDAway IS NOT NULL AND teamIDHome IS NOT NULL
),
scores AS (
  SELECT gameID,
    MAX(IF(team_type = 'away', SAFE_CAST(awayPts AS INT64), NULL)) AS away_score,
    MAX(IF(team_type = 'home', SAFE_CAST(homePts AS INT64), NULL)) AS home_score,
    COUNT(DISTINCT IF(team_type = 'away', SAFE_CAST(awayPts AS INT64), NULL)) AS away_versions,
    COUNT(DISTINCT IF(team_type = 'home', SAFE_CAST(homePts AS INT64), NULL)) AS home_versions
  FROM `nfl-stream-406420.Scores_dev.scores`
  GROUP BY gameID
),
latest AS (
  SELECT t.gameID AS current_game_id, t.gameDate AS current_date,
    p.gameID AS previous_game_id, p.gameDate AS previous_date,
    p.away AS previous_away, p.home AS previous_home
  FROM finals t
  LEFT JOIN finals p
    ON p.team_low = t.team_low AND p.team_high = t.team_high
    AND p.gameDate < t.gameDate AND p.gameID <> t.gameID
  WHERE SUBSTR(CAST(t.season AS STRING), 1, 4) = '2025'
    AND t.gameDate >= DATE '2025-10-01'
  QUALIFY p.gameDate IS NULL
    OR p.gameDate = MAX(p.gameDate) OVER (PARTITION BY t.gameID)
),
fixtures AS (
  SELECT l.*,
    IF(l.current_game_id = '20251207_NO@TB', 'positive', 'null') AS control,
    s.away_score AS previous_away_score,
    s.home_score AS previous_home_score,
    s.away_versions AS previous_away_versions,
    s.home_versions AS previous_home_versions,
    COUNT(*) OVER (PARTITION BY l.current_game_id) AS latest_row_count
  FROM latest l
  JOIN scores c ON c.gameID = l.current_game_id
    AND c.away_versions = 1 AND c.home_versions = 1
  LEFT JOIN scores s ON s.gameID = l.previous_game_id
  WHERE l.current_game_id = '20251207_NO@TB'
    OR l.previous_game_id IS NULL
)
SELECT *
FROM fixtures
QUALIFY control = 'positive'
  OR ROW_NUMBER() OVER (PARTITION BY control ORDER BY current_date, current_game_id) <= 5
ORDER BY control DESC, current_date, current_game_id;
