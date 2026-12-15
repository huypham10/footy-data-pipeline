-- Gold schema (DuckDB). Tables are created in dependency order; primary keys, foreign keys
-- and CHECK constraints are enforced on insert, so a load that violates them fails.

CREATE TABLE dim_source (
    source_id           VARCHAR PRIMARY KEY,
    kind                VARCHAR NOT NULL,        -- matches | point_deductions
    format              VARCHAR NOT NULL,
    file_name           VARCHAR NOT NULL,
    sha256              VARCHAR NOT NULL,
    rows_read           INTEGER NOT NULL,
    blank_rows_skipped  INTEGER NOT NULL
);

CREATE TABLE dim_season (
    season_id           INTEGER PRIMARY KEY,     -- calendar year the season ends
    label               VARCHAR NOT NULL,        -- e.g. 2024/25
    start_date          DATE NOT NULL,           -- first fixture
    end_date            DATE NOT NULL,           -- last fixture listed (played or scheduled)
    last_played_date    DATE,                    -- last match played; NULL if none yet
    n_teams             INTEGER NOT NULL,
    n_matchdays         INTEGER NOT NULL,        -- matches per team = 2 * (n_teams - 1)
    n_matches           INTEGER NOT NULL,        -- fixtures listed, played or scheduled
    n_matches_played    INTEGER NOT NULL,
    n_relegated         INTEGER,                 -- NULL while the latest season is in progress
    relegation_basis    VARCHAR NOT NULL CHECK (relegation_basis IN ('membership', 'rule', 'unknown')),
    is_complete         BOOLEAN NOT NULL,        -- n_matches_played = n_teams * (n_teams - 1)
    CHECK ((n_relegated IS NULL) = (relegation_basis = 'unknown')),
    CHECK (is_complete OR relegation_basis = 'unknown' OR relegation_basis = 'membership')
);

CREATE TABLE dim_team (
    team_id             INTEGER PRIMARY KEY,
    canonical_name      VARCHAR NOT NULL,
    first_season_id     INTEGER REFERENCES dim_season (season_id),   -- NULL only for a name kept in the
    last_season_id      INTEGER REFERENCES dim_season (season_id),   -- alias file that no longer appears in the data
    n_seasons           INTEGER NOT NULL
);

CREATE TABLE map_team_alias (
    raw_name            VARCHAR PRIMARY KEY,
    team_id             INTEGER NOT NULL REFERENCES dim_team (team_id),
    match_method        VARCHAR NOT NULL,        -- seed | normalized | generic_words | abbreviation | linked | manual
    matched_to          VARCHAR
);

CREATE TABLE fact_match (
    match_id            BIGINT PRIMARY KEY,      -- yyyymmdd * 10^6 + home_team_id * 10^3 + away_team_id
    season_id           INTEGER NOT NULL REFERENCES dim_season (season_id),
    match_date          DATE NOT NULL,
    kickoff_time        VARCHAR,
    scheduled_round     INTEGER NOT NULL,        -- round as scheduled; not the order played
    home_team_id        INTEGER NOT NULL REFERENCES dim_team (team_id),
    away_team_id        INTEGER NOT NULL REFERENCES dim_team (team_id),
    status              VARCHAR NOT NULL CHECK (status IN ('played', 'scheduled')),
    home_goals          INTEGER CHECK (home_goals >= 0),           -- NULL when scheduled
    away_goals          INTEGER CHECK (away_goals >= 0),
    result              VARCHAR CHECK (result IN ('H', 'D', 'A')),
    attendance          INTEGER,
    venue               VARCHAR,
    referee             VARCHAR,
    notes               VARCHAR,
    source_id           VARCHAR NOT NULL REFERENCES dim_source (source_id),
    source_row          INTEGER NOT NULL,
    CHECK (home_team_id <> away_team_id),
    CHECK ((status = 'played') = (home_goals IS NOT NULL AND away_goals IS NOT NULL AND result IS NOT NULL)),
    CHECK (status = 'played' OR (home_goals IS NULL AND away_goals IS NULL AND result IS NULL))
);

CREATE TABLE fact_team_match (
    match_id            BIGINT NOT NULL REFERENCES fact_match (match_id),
    team_id             INTEGER NOT NULL REFERENCES dim_team (team_id),
    season_id           INTEGER NOT NULL REFERENCES dim_season (season_id),
    opponent_team_id    INTEGER NOT NULL REFERENCES dim_team (team_id),
    is_home             BOOLEAN NOT NULL,
    match_date          DATE NOT NULL,
    team_match_number   INTEGER NOT NULL,        -- 1..n_matchdays, by date: the analysis time axis
    goals_for           INTEGER NOT NULL,
    goals_against       INTEGER NOT NULL,
    result              VARCHAR NOT NULL CHECK (result IN ('W', 'D', 'L')),
    points              INTEGER NOT NULL,        -- on-pitch points from this match
    PRIMARY KEY (match_id, team_id),
    UNIQUE (season_id, team_id, team_match_number)
);

CREATE TABLE fact_team_season (
    season_id           INTEGER NOT NULL REFERENCES dim_season (season_id),
    team_id             INTEGER NOT NULL REFERENCES dim_team (team_id),
    was_promoted        BOOLEAN,                 -- not in previous season; NULL for the first season in the data
    was_relegated       BOOLEAN,                 -- not in next season (or bottom-N by rule for the latest season);
                                                 -- NULL (censored) while the latest season is in progress
    relegation_basis    VARCHAR NOT NULL CHECK (relegation_basis IN ('membership', 'rule', 'unknown')),
    points_adjustment   INTEGER NOT NULL,        -- total deductions this season (negative)
    PRIMARY KEY (season_id, team_id)
);

CREATE TABLE fact_points_adjustment (
    adjustment_id               INTEGER PRIMARY KEY,
    season_id                   INTEGER NOT NULL,
    team_id                     INTEGER NOT NULL,
    points                      INTEGER NOT NULL,      -- signed: a deduction is negative
    effective_date              DATE NOT NULL,         -- month-only dates use the configured default day
    date_precision              VARCHAR NOT NULL CHECK (date_precision IN ('day', 'month')),
    applied_match_id            BIGINT REFERENCES fact_match (match_id),  -- team's first match after effective_date
    applied_team_match_number   INTEGER,               -- NULL: no match left, applies to final standing only
    source_id                   VARCHAR NOT NULL REFERENCES dim_source (source_id),
    source_row                  INTEGER NOT NULL,
    FOREIGN KEY (season_id, team_id) REFERENCES fact_team_season (season_id, team_id)
);

CREATE TABLE fact_final_standing (
    season_id           INTEGER NOT NULL,
    team_id             INTEGER NOT NULL,
    position            INTEGER NOT NULL,        -- official: points include adjustments
    position_onpitch    INTEGER NOT NULL,        -- ignoring adjustments, for comparison
    played              INTEGER NOT NULL,
    won                 INTEGER NOT NULL,
    drawn               INTEGER NOT NULL,
    lost                INTEGER NOT NULL,
    goals_for           INTEGER NOT NULL,
    goals_against       INTEGER NOT NULL,
    goal_difference     INTEGER NOT NULL,
    points_onpitch      INTEGER NOT NULL,
    points_adjustment   INTEGER NOT NULL,
    points              INTEGER NOT NULL,
    tiebreak_used       VARCHAR,                 -- criterion that separated the team; NULL if shared_position
    shared_position     BOOLEAN NOT NULL,
    in_relegation_zone  BOOLEAN NOT NULL,        -- position > n_teams - n_relegated (fallback while in progress)
    was_relegated       BOOLEAN,                 -- actual outcome (see fact_team_season); NULL while in progress
    PRIMARY KEY (season_id, team_id),
    FOREIGN KEY (season_id, team_id) REFERENCES fact_team_season (season_id, team_id),
    CHECK (points = points_onpitch + points_adjustment),
    CHECK (played = won + drawn + lost),
    CHECK (goal_difference = goals_for - goals_against)
);

COMMENT ON TABLE dim_season IS 'One row per season. n_relegated comes from which teams are missing next season; for the latest season it is the configured fallback (relegation_basis = rule), or NULL while that season is in progress (relegation_basis = unknown).';
COMMENT ON TABLE dim_team IS 'One row per club, across all name variants (see map_team_alias).';
COMMENT ON TABLE map_team_alias IS 'Every raw team name in the sources and the club it belongs to. Generated by the pipeline; also kept in config/team_aliases.csv.';
COMMENT ON TABLE fact_match IS 'One row per fixture. Only the latest season may have scheduled (unplayed) fixtures, with no goals or result.';
COMMENT ON TABLE fact_team_match IS 'Two rows per played match, one per team. team_match_number orders a team''s matches by date.';
COMMENT ON TABLE fact_team_season IS 'One row per team per season: promotion, relegation outcome, total points adjustment.';
COMMENT ON TABLE fact_points_adjustment IS 'One row per point deduction, with the match from which it counts.';
COMMENT ON TABLE fact_final_standing IS 'Final league table per season, ranked with the configured tie-breakers. For a season in progress (dim_season.is_complete = false), the table as it stands after the matches played.';
