-- =============================================================================
-- Football League Management System — Star Schema DDL
-- Target:   PostgreSQL 14+
-- Strategy: Slowly Changing Dimension Type 1 (overwrite) for all dimensions.
--           Extend to SCD Type 2 by adding valid_from/valid_to columns if you
--           need full historical tracking of player transfers or team renames.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 0. Setup: dedicated schema + extensions
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS football_dw;
SET search_path TO football_dw;

-- UUID primary keys for dimension tables (globally unique across source systems)
CREATE EXTENSION IF NOT EXISTS "pgcrypto";


-- ---------------------------------------------------------------------------
-- 1. Dim_Time  — pre-populated calendar grain (one row per day)
--    Pre-populate via a generate_series INSERT (see bottom of this file).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS Dim_Time (
    time_key        SERIAL        PRIMARY KEY,          -- surrogate key
    full_date       DATE          NOT NULL UNIQUE,      -- e.g. 2024-03-15
    day_of_week     SMALLINT      NOT NULL,             -- 0=Sunday … 6=Saturday
    day_name        VARCHAR(10)   NOT NULL,             -- 'Monday'
    day_of_month    SMALLINT      NOT NULL,             -- 1–31
    week_of_year    SMALLINT      NOT NULL,             -- ISO week 1–53
    month_num       SMALLINT      NOT NULL,             -- 1–12
    month_name      VARCHAR(10)   NOT NULL,             -- 'March'
    quarter         SMALLINT      NOT NULL,             -- 1–4
    season_year     SMALLINT      NOT NULL,             -- e.g. 2024 (Aug–May season)
    is_weekend      BOOLEAN       NOT NULL DEFAULT FALSE,
    is_holiday      BOOLEAN       NOT NULL DEFAULT FALSE
);

COMMENT ON TABLE Dim_Time IS
    'Pre-exploded calendar dimension; join on full_date from fact tables.';


-- ---------------------------------------------------------------------------
-- 2. Dim_Team  — one row per club (SCD Type 1)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS Dim_Team (
    team_key        SERIAL        PRIMARY KEY,
    team_id         VARCHAR(10)   NOT NULL UNIQUE,      -- business key, e.g. 'MCI'
    team_name       VARCHAR(100)  NOT NULL,             -- 'Manchester City FC'
    short_name      VARCHAR(30),                        -- 'Man City'
    city            VARCHAR(60),
    country         VARCHAR(60)   NOT NULL DEFAULT 'England',
    founded_year    SMALLINT,
    stadium_name    VARCHAR(100),
    stadium_capacity INT,
    league_tier     SMALLINT      NOT NULL DEFAULT 1,   -- 1=Premier League, 2=Championship…
    -- Metadata
    created_at      TIMESTAMP     NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP     NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE Dim_Team IS
    'Club-level dimension. team_id is the stable business key from source systems.';


-- ---------------------------------------------------------------------------
-- 3. Dim_Player  — one row per registered player (SCD Type 1)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS Dim_Player (
    player_key      SERIAL        PRIMARY KEY,
    player_id       VARCHAR(20)   NOT NULL UNIQUE,      -- e.g. 'P-001234'
    full_name       VARCHAR(150)  NOT NULL,
    date_of_birth   DATE,
    nationality     VARCHAR(60),
    position        VARCHAR(30),                        -- 'GK','CB','CM','ST' …
    current_team_key INT          REFERENCES Dim_Team(team_key),
    shirt_number    SMALLINT,
    market_value_eur NUMERIC(12,2),
    is_active       BOOLEAN       NOT NULL DEFAULT TRUE,
    -- Metadata
    created_at      TIMESTAMP     NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP     NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE Dim_Player IS
    'Player-level dimension. current_team_key reflects the latest known transfer.';


-- ---------------------------------------------------------------------------
-- 4. Dim_Match  — one row per fixture/match
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS Dim_Match (
    match_key       SERIAL        PRIMARY KEY,
    match_id        VARCHAR(20)   NOT NULL UNIQUE,      -- e.g. 'M-2024-0312'
    season          VARCHAR(10)   NOT NULL,             -- '2023-24'
    competition     VARCHAR(60)   NOT NULL DEFAULT 'Premier League',
    matchday        SMALLINT,                           -- game-week number
    home_team_key   INT           NOT NULL REFERENCES Dim_Team(team_key),
    away_team_key   INT           NOT NULL REFERENCES Dim_Team(team_key),
    match_date_key  INT           NOT NULL REFERENCES Dim_Time(time_key),
    kickoff_time    TIME,
    stadium_name    VARCHAR(100),
    attendance      INT,
    home_score      SMALLINT,
    away_score      SMALLINT,
    match_status    VARCHAR(20)   NOT NULL DEFAULT 'SCHEDULED',
                                                        -- SCHEDULED|LIVE|FT|POSTPONED
    referee_name    VARCHAR(100),
    -- Metadata
    created_at      TIMESTAMP     NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP     NOT NULL DEFAULT NOW(),
    -- Constraints
    CONSTRAINT chk_different_teams CHECK (home_team_key <> away_team_key),
    CONSTRAINT chk_score_non_negative CHECK (
        (home_score IS NULL OR home_score >= 0) AND
        (away_score IS NULL OR away_score >= 0)
    )
);

COMMENT ON TABLE Dim_Match IS
    'Match-level dimension; foreign keys to team + time dimensions.';

CREATE INDEX idx_dim_match_date   ON Dim_Match(match_date_key);
CREATE INDEX idx_dim_match_season ON Dim_Match(season);


-- ---------------------------------------------------------------------------
-- 5. Fact_Match_Events  — grain: ONE ROW PER DISCRETE MATCH EVENT
--    Examples: goal, yellow card, red card, substitution, penalty, VAR review
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS Fact_Match_Events (
    event_key           BIGSERIAL     PRIMARY KEY,      -- surrogate key
    -- Dimension foreign keys
    match_key           INT           NOT NULL REFERENCES Dim_Match(match_key),
    player_key          INT                    REFERENCES Dim_Player(player_key),
    team_key            INT           NOT NULL REFERENCES Dim_Team(team_key),
    time_key            INT           NOT NULL REFERENCES Dim_Time(time_key),
    -- Event descriptors
    event_type          VARCHAR(30)   NOT NULL,
                                                        -- GOAL|YELLOW_CARD|RED_CARD|
                                                        -- SUBSTITUTION|PENALTY|OWN_GOAL
    event_minute        SMALLINT      NOT NULL,         -- 1–90+ (incl. stoppage time)
    event_minute_extra  SMALLINT      DEFAULT 0,        -- stoppage-time minutes
    is_home_team        BOOLEAN       NOT NULL,         -- True = home side event
    -- Additive measures (all nullable — not every event has all metrics)
    goals_scored        SMALLINT      DEFAULT 0,        -- 1 for GOAL, else 0
    yellow_cards        SMALLINT      DEFAULT 0,
    red_cards           SMALLINT      DEFAULT 0,
    penalties_awarded   SMALLINT      DEFAULT 0,
    penalties_scored    SMALLINT      DEFAULT 0,
    own_goals           SMALLINT      DEFAULT 0,
    -- Substitution details (NULL unless event_type = SUBSTITUTION)
    player_off_key      INT                    REFERENCES Dim_Player(player_key),
    -- Score at time of event (useful for Fact-based reporting without joins)
    score_home_at_event SMALLINT,
    score_away_at_event SMALLINT,
    -- VAR / additional context
    var_review          BOOLEAN       NOT NULL DEFAULT FALSE,
    event_notes         TEXT,
    -- Ingestion metadata
    source_system       VARCHAR(30)   NOT NULL DEFAULT 'batch_csv',
                                                        -- 'batch_csv' | 'kafka_stream'
    ingested_at         TIMESTAMP     NOT NULL DEFAULT NOW(),
    -- Constraints
    CONSTRAINT chk_event_minute CHECK (event_minute BETWEEN 1 AND 130),
    CONSTRAINT chk_goals CHECK (goals_scored IN (0,1)),
    CONSTRAINT chk_cards CHECK (
        yellow_cards IN (0,1) AND red_cards IN (0,1)
    )
);

COMMENT ON TABLE Fact_Match_Events IS
    'Central fact table at event grain. Additive measures enable SUM aggregation.
     Non-additive metrics (e.g. possession %) belong in a separate aggregate fact.';

-- Indexes for common query patterns
CREATE INDEX idx_fact_match       ON Fact_Match_Events(match_key);
CREATE INDEX idx_fact_player      ON Fact_Match_Events(player_key);
CREATE INDEX idx_fact_team        ON Fact_Match_Events(team_key);
CREATE INDEX idx_fact_time        ON Fact_Match_Events(time_key);
CREATE INDEX idx_fact_event_type  ON Fact_Match_Events(event_type);
CREATE INDEX idx_fact_ingested_at ON Fact_Match_Events(ingested_at);


-- ---------------------------------------------------------------------------
-- 6. Aggregate view — League Table (materialized, refreshed by Airflow)
--    Reads only from the fact table + dim tables → single source of truth.
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_league_table AS
WITH team_results AS (
    -- Build one row per (team, match) with result flags
    SELECT
        t.team_key,
        t.team_name,
        m.season,
        m.match_key,
        -- Determine home or away perspective
        CASE WHEN e.is_home_team THEN m.home_score ELSE m.away_score END   AS goals_for,
        CASE WHEN e.is_home_team THEN m.away_score ELSE m.home_score END   AS goals_against,
        CASE
            WHEN m.home_score = m.away_score THEN 1 ELSE 0
        END AS is_draw,
        CASE
            WHEN (e.is_home_team AND m.home_score > m.away_score)
              OR (NOT e.is_home_team AND m.away_score > m.home_score) THEN 1
            ELSE 0
        END AS is_win,
        CASE
            WHEN (e.is_home_team AND m.home_score < m.away_score)
              OR (NOT e.is_home_team AND m.away_score < m.home_score) THEN 1
            ELSE 0
        END AS is_loss
    FROM Fact_Match_Events e
    JOIN Dim_Match   m ON e.match_key = m.match_key
    JOIN Dim_Team    t ON e.team_key  = t.team_key
    WHERE m.match_status = 'FT'     -- Only count finished matches
      AND e.event_type   = 'GOAL'   -- One canonical row per match per team
    GROUP BY t.team_key, t.team_name, m.season, m.match_key,
             e.is_home_team, m.home_score, m.away_score
)
SELECT
    season,
    team_name,
    COUNT(match_key)         AS played,
    SUM(is_win)              AS won,
    SUM(is_draw)             AS drawn,
    SUM(is_loss)             AS lost,
    SUM(goals_for)           AS goals_for,
    SUM(goals_against)       AS goals_against,
    SUM(goals_for) - SUM(goals_against)   AS goal_difference,
    SUM(is_win) * 3 + SUM(is_draw)        AS points
FROM team_results
GROUP BY season, team_key, team_name
ORDER BY points DESC, goal_difference DESC, goals_for DESC;

-- Refresh command (called by Airflow task):
-- REFRESH MATERIALIZED VIEW CONCURRENTLY football_dw.mv_league_table;

CREATE UNIQUE INDEX idx_mv_league_table ON mv_league_table(season, team_name);


-- ---------------------------------------------------------------------------
-- 7. Bootstrap Dim_Time for seasons 2020–2030
-- ---------------------------------------------------------------------------
INSERT INTO Dim_Time (
    full_date, day_of_week, day_name, day_of_month,
    week_of_year, month_num, month_name, quarter, season_year, is_weekend
)
SELECT
    d::DATE,
    EXTRACT(DOW  FROM d)::SMALLINT,
    TO_CHAR(d, 'Day'),
    EXTRACT(DAY  FROM d)::SMALLINT,
    EXTRACT(WEEK FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TO_CHAR(d, 'Month'),
    EXTRACT(QUARTER FROM d)::SMALLINT,
    -- Football season year: Aug–Dec → same year; Jan–Jul → previous year
    CASE WHEN EXTRACT(MONTH FROM d) >= 8
         THEN EXTRACT(YEAR FROM d)::SMALLINT
         ELSE (EXTRACT(YEAR FROM d) - 1)::SMALLINT
    END,
    EXTRACT(DOW FROM d) IN (0, 6)
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day') AS g(d)
ON CONFLICT (full_date) DO NOTHING;
