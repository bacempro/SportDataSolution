-- ============================================================
-- Projet 12 — POC Avantages Sportifs
-- Schema: sportdata database
-- Run idempotently — all statements use IF NOT EXISTS.
-- ============================================================

-- Main employee referential table.
-- All HR columns + commute validation fields populated by compute_commute.py (Step 2).
CREATE TABLE IF NOT EXISTS employees (
    id_salarie              INTEGER         PRIMARY KEY,
    nom                     VARCHAR(100)    NOT NULL,
    prenom                  VARCHAR(100)    NOT NULL,
    date_naissance          DATE,
    bu                      VARCHAR(100),
    date_embauche           DATE,
    salaire_brut            INTEGER,
    type_contrat            VARCHAR(20),
    nb_jours_cp             INTEGER,
    adresse_domicile        TEXT,
    moyen_deplacement       VARCHAR(100),
    -- Commute validation fields (populated by compute_commute.py)
    computed_distance_km    FLOAT,
    commute_valid           BOOLEAN,        -- TRUE: sport commute within limit | FALSE: anomaly | NULL: non-sport mode
    commute_anomaly_reason  TEXT,           -- English, numbers only — no PII
    commute_processed       BOOLEAN         DEFAULT FALSE,  -- TRUE once compute_commute.py has processed this row
    ingested_at             TIMESTAMP       DEFAULT NOW()
);

-- Sport declaration table.
-- One row per employee. NULL sport_declared = no sport declared.
CREATE TABLE IF NOT EXISTS sport_declared (
    id_salarie          INTEGER         PRIMARY KEY
                                        REFERENCES employees(id_salarie)
                                        ON DELETE CASCADE,
    sport_declared_raw  TEXT,           -- raw value from Excel (before normalization)
    sport_declared      VARCHAR(100),   -- normalized value (NULL if not declared)
    ingested_at         TIMESTAMP       DEFAULT NOW()
);

-- Strava-like activity events table.
-- One row per activity. No published column — Debezium reads INSERTs from the WAL.
-- sport_type enum enforced by Great Expectations (Step 4), not at DB level.
CREATE TABLE IF NOT EXISTS activity_events (
    id              SERIAL          PRIMARY KEY,
    id_salarie      INTEGER         NOT NULL
                                    REFERENCES employees(id_salarie)
                                    ON DELETE CASCADE,
    date_debut      TIMESTAMP       NOT NULL,
    sport_type      VARCHAR(100)    NOT NULL,
    distance_m      INTEGER,                    -- nullable: not relevant for all sport types (e.g. climbing)
    date_fin        TIMESTAMP       NOT NULL,
    commentaire     TEXT,
    created_at      TIMESTAMP       DEFAULT NOW()
);
