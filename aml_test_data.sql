-- =========================================================
-- AML Alert Triage Agent - Test Data (PostgreSQL)
-- Countries: US (low), China (moderate), Mauritius (high)
-- Clients: 2 acquirers (low risk, US), 10 issuers
--   (5 US, 2 China, 3 Mauritius | 4 low, 5 moderate, 1 high)
-- Transactions: Jan-2026 .. Jul-2026, each acquirer >= $10,000
--   per month, with a Jul-2026 spike to trigger the AML alert
--   threshold (>$10k AND >100% MoM increase).
-- =========================================================


-- ---------------------------------------------------------------------
-- SCHEMA
-- ---------------------------------------------------------------------

DROP TABLE IF EXISTS ai_alert_disposition CASCADE;
DROP TABLE IF EXISTS alert_transaction_details CASCADE;
DROP TABLE IF EXISTS alerts CASCADE;
DROP TABLE IF EXISTS all_acquirer_transaction CASCADE;
DROP TABLE IF EXISTS clients CASCADE;
DROP TABLE IF EXISTS country CASCADE;

CREATE TABLE country (
    country_code   VARCHAR(2)   PRIMARY KEY,
    country_name   VARCHAR(100) NOT NULL,
    risk_rating    VARCHAR(10)  NOT NULL CHECK (risk_rating IN ('low','moderate','high'))
);

CREATE TABLE clients (
    client_id      VARCHAR(20)  PRIMARY KEY,
    client_type    VARCHAR(10)  NOT NULL CHECK (client_type IN ('issuer','acquirer')),
    name           VARCHAR(150) NOT NULL,
    risk_rating    VARCHAR(10)  NOT NULL CHECK (risk_rating IN ('low','moderate','high')),
    country_code   VARCHAR(2)   NOT NULL REFERENCES country(country_code),
    mcc_code       VARCHAR(4)
);

CREATE TABLE all_acquirer_transaction (
    acquirer_id    VARCHAR(20) NOT NULL REFERENCES clients(client_id),
    issuer_id      VARCHAR(20) NOT NULL REFERENCES clients(client_id),
    txn_month      DATE        NOT NULL,
    txn_count      INT         NOT NULL CHECK (txn_count > 0),
    txn_amount     NUMERIC(14,2) NOT NULL CHECK (txn_amount >= 0),
    PRIMARY KEY (acquirer_id, issuer_id, txn_month)
);

CREATE TABLE alert_transaction_details (
    id             BIGSERIAL PRIMARY KEY,
    alert_id       VARCHAR(30) NOT NULL,
    issuer_id      VARCHAR(20) NOT NULL REFERENCES clients(client_id),
    transaction_id VARCHAR(40),
    amount         NUMERIC(14,2),
    txn_date       DATE
);

CREATE TABLE alerts (
    alert_id             VARCHAR(30) PRIMARY KEY,
    acquirer_id          VARCHAR(20) NOT NULL REFERENCES clients(client_id),
    alert_month          DATE        NOT NULL,
    status               VARCHAR(20) NOT NULL DEFAULT 'open',
    disposition          VARCHAR(30),
    disposition_reason   TEXT,
    ai_disposition_id    BIGINT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at            TIMESTAMPTZ,
    escalated_at         TIMESTAMPTZ
);

CREATE TABLE ai_alert_disposition (
    ai_disposition_id           BIGSERIAL PRIMARY KEY,
    alert_id                    VARCHAR(30) NOT NULL REFERENCES alerts(alert_id),
    ai_alert_disposition        JSONB NOT NULL,
    ai_recommended_disposition  VARCHAR(30),
    ai_confidence                NUMERIC(4,3),
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    reviewed_by                 VARCHAR(50),
    reviewed_at                 TIMESTAMPTZ,
    analyst_decision            VARCHAR(30),
    analyst_notes               TEXT,
    final_sar_narrative         TEXT
);

ALTER TABLE alerts
    ADD CONSTRAINT fk_alerts_ai_disposition
    FOREIGN KEY (ai_disposition_id) REFERENCES ai_alert_disposition(ai_disposition_id);


-- ---------------------------------------------------------------------
-- COUNTRY
-- ---------------------------------------------------------------------

INSERT INTO country (country_code, country_name, risk_rating) VALUES
    ('US', 'United States', 'low'),
    ('CN', 'China', 'moderate'),
    ('MU', 'Mauritius', 'high');


-- ---------------------------------------------------------------------
-- CLIENTS: 2 acquirers (jewellery merchants, low risk, US)
-- ---------------------------------------------------------------------

INSERT INTO clients (client_id, client_type, name, risk_rating, country_code, mcc_code) VALUES
    ('ACQ-1001', 'acquirer', 'Aurum Jewellers Inc', 'low', 'US', '5944'),
    ('ACQ-1002', 'acquirer', 'Golden Karat Trading LLC', 'low', 'US', '5944');


-- ---------------------------------------------------------------------
-- CLIENTS: 10 issuers (5 US, 2 China, 3 Mauritius |
--          4 low, 5 moderate, 1 high)
-- ---------------------------------------------------------------------

INSERT INTO clients (client_id, client_type, name, risk_rating, country_code, mcc_code) VALUES
    ('ISS-2001', 'issuer', 'Citibank NA', 'low', 'US', NULL),
    ('ISS-2002', 'issuer', 'JPMorgan Chase Bank', 'low', 'US', NULL),
    ('ISS-2003', 'issuer', 'Wells Fargo Bank', 'low', 'US', NULL),
    ('ISS-2004', 'issuer', 'Capital One NA', 'moderate', 'US', NULL),
    ('ISS-2005', 'issuer', 'Discover Bank', 'moderate', 'US', NULL),
    ('ISS-2006', 'issuer', 'Industrial and Commercial Bank of China', 'moderate', 'CN', NULL),
    ('ISS-2007', 'issuer', 'China Construction Bank', 'moderate', 'CN', NULL),
    ('ISS-2008', 'issuer', 'Mauritius Commercial Bank', 'low', 'MU', NULL),
    ('ISS-2009', 'issuer', 'SBM Bank Mauritius', 'moderate', 'MU', NULL),
    ('ISS-2010', 'issuer', 'AfrAsia Bank', 'high', 'MU', NULL);


-- ---------------------------------------------------------------------
-- ALL_ACQUIRER_TRANSACTION
-- Accumulated monthly totals per (acquirer, issuer).
-- Jan-26..Jun-26: steady baseline, each acquirer >= $10,000/month.
-- Jul-26: spike month -- triggers the >$10k AND >100% MoM alert.
-- ---------------------------------------------------------------------

INSERT INTO all_acquirer_transaction (acquirer_id, issuer_id, txn_month, txn_count, txn_amount) VALUES
    ('ACQ-1001', 'I', '2026-01-01', 10, 2222.00),
    ('ACQ-1001', 'I', '2026-01-01', 7, 2114.00),
    ('ACQ-1001', 'I', '2026-01-01', 13, 2501.00),
    ('ACQ-1001', 'I', '2026-01-01', 5, 1055.00),
    ('ACQ-1001', 'I', '2026-01-01', 5, 1656.00),
    ('ACQ-1001', 'I', '2026-01-01', 3, 952.00),
    ('ACQ-1001', 'I', '2026-02-01', 8, 3330.00),
    ('ACQ-1001', 'I', '2026-02-01', 12, 3055.00),
    ('ACQ-1001', 'I', '2026-02-01', 11, 2143.00),
    ('ACQ-1001', 'I', '2026-02-01', 8, 1672.00),
    ('ACQ-1001', 'I', '2026-03-01', 6, 1949.00),
    ('ACQ-1001', 'I', '2026-03-01', 7, 2770.00),
    ('ACQ-1001', 'I', '2026-03-01', 5, 1652.00),
    ('ACQ-1001', 'I', '2026-03-01', 6, 1979.00),
    ('ACQ-1001', 'I', '2026-03-01', 13, 2500.00),
    ('ACQ-1001', 'I', '2026-04-01', 7, 1796.00),
    ('ACQ-1001', 'I', '2026-04-01', 10, 2325.00),
    ('ACQ-1001', 'I', '2026-04-01', 14, 3394.00),
    ('ACQ-1001', 'I', '2026-04-01', 6, 2585.00),
    ('ACQ-1001', 'I', '2026-05-01', 7, 1323.00),
    ('ACQ-1001', 'I', '2026-05-01', 6, 2450.00),
    ('ACQ-1001', 'I', '2026-05-01', 5, 2042.00),
    ('ACQ-1001', 'I', '2026-05-01', 4, 1237.00),
    ('ACQ-1001', 'I', '2026-05-01', 7, 1417.00),
    ('ACQ-1001', 'I', '2026-05-01', 5, 2181.00),
    ('ACQ-1001', 'I', '2026-06-01', 4, 1220.00),
    ('ACQ-1001', 'I', '2026-06-01', 5, 1214.00),
    ('ACQ-1001', 'I', '2026-06-01', 6, 2363.00),
    ('ACQ-1001', 'I', '2026-06-01', 9, 1972.00),
    ('ACQ-1001', 'I', '2026-06-01', 8, 2367.00),
    ('ACQ-1001', 'I', '2026-06-01', 5, 1764.00),
    ('ACQ-1001', 'I', '2026-07-01', 12, 4075.00),
    ('ACQ-1001', 'I', '2026-07-01', 20, 6915.00),
    ('ACQ-1001', 'I', '2026-07-01', 15, 4757.00),
    ('ACQ-1001', 'I', '2026-07-01', 28, 6799.00),
    ('ACQ-1001', 'I', '2026-07-01', 19, 6290.00),
    ('ACQ-1001', 'I', '2026-07-01', 11, 2364.00),
    ('ACQ-1002', 'I', '2026-01-01', 6, 1505.00),
    ('ACQ-1002', 'I', '2026-01-01', 6, 1972.00),
    ('ACQ-1002', 'I', '2026-01-01', 4, 1338.00),
    ('ACQ-1002', 'I', '2026-01-01', 13, 2784.00),
    ('ACQ-1002', 'I', '2026-01-01', 7, 2701.00),
    ('ACQ-1002', 'I', '2026-02-01', 5, 2232.00),
    ('ACQ-1002', 'I', '2026-02-01', 11, 2153.00),
    ('ACQ-1002', 'I', '2026-02-01', 7, 2080.00),
    ('ACQ-1002', 'I', '2026-02-01', 6, 1261.00),
    ('ACQ-1002', 'I', '2026-02-01', 2, 871.00),
    ('ACQ-1002', 'I', '2026-02-01', 6, 2153.00),
    ('ACQ-1002', 'I', '2026-03-01', 6, 2075.00),
    ('ACQ-1002', 'I', '2026-03-01', 6, 2234.00),
    ('ACQ-1002', 'I', '2026-03-01', 8, 2956.00),
    ('ACQ-1002', 'I', '2026-03-01', 10, 2885.00),
    ('ACQ-1002', 'I', '2026-04-01', 6, 1210.00),
    ('ACQ-1002', 'I', '2026-04-01', 6, 1117.00),
    ('ACQ-1002', 'I', '2026-04-01', 12, 2260.00),
    ('ACQ-1002', 'I', '2026-04-01', 9, 2334.00),
    ('ACQ-1002', 'I', '2026-04-01', 4, 1088.00),
    ('ACQ-1002', 'I', '2026-04-01', 10, 2591.00),
    ('ACQ-1002', 'I', '2026-05-01', 8, 2557.00),
    ('ACQ-1002', 'I', '2026-05-01', 7, 1765.00),
    ('ACQ-1002', 'I', '2026-05-01', 8, 2311.00),
    ('ACQ-1002', 'I', '2026-05-01', 6, 2155.00),
    ('ACQ-1002', 'I', '2026-05-01', 7, 1412.00),
    ('ACQ-1002', 'I', '2026-06-01', 4, 1617.00),
    ('ACQ-1002', 'I', '2026-06-01', 5, 1491.00),
    ('ACQ-1002', 'I', '2026-06-01', 5, 2049.00),
    ('ACQ-1002', 'I', '2026-06-01', 6, 1991.00),
    ('ACQ-1002', 'I', '2026-06-01', 9, 1682.00),
    ('ACQ-1002', 'I', '2026-06-01', 4, 1620.00),
    ('ACQ-1002', 'I', '2026-07-01', 10, 3823.00),
    ('ACQ-1002', 'I', '2026-07-01', 17, 4826.00),
    ('ACQ-1002', 'I', '2026-07-01', 11, 2992.00),
    ('ACQ-1002', 'I', '2026-07-01', 11, 4707.00),
    ('ACQ-1002', 'I', '2026-07-01', 19, 7955.00),
    ('ACQ-1002', 'I', '2026-07-01', 13, 4097.00);


-- ---------------------------------------------------------------------
-- ALERTS: one alert per acquirer for the Jul-26 spike month,
-- matching what the upstream deterministic rule engine would
-- have created (>$10k AND >100% MoM breach). ai_alert_disposition
-- rows are intentionally left empty -- the LangGraph agent fills
-- those in when it processes each alert.
-- ---------------------------------------------------------------------

INSERT INTO alerts (alert_id, acquirer_id, alert_month, status) VALUES
    ('ALERT-2026-000101', 'ACQ-1001', '2026-07-01', 'open'),
    ('ALERT-2026-000102', 'ACQ-1002', '2026-07-01', 'open');
