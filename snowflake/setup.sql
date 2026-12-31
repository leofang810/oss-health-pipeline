-- One-time Snowflake setup. Run as ACCOUNTADMIN in the Snowflake website.
-- Don't paste this file directly: snowflake/prepare_setup.sh fills in the public key.
USE ROLE ACCOUNTADMIN;

-- Spending limit: stops the warehouse after 20 credits in a month.
CREATE RESOURCE MONITOR IF NOT EXISTS oss_health_monitor WITH
  CREDIT_QUOTA = 20
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS
    ON 80 PERCENT DO NOTIFY
    ON 100 PERCENT DO SUSPEND;

-- The smallest size, and it shuts down after 60 idle seconds.
CREATE WAREHOUSE IF NOT EXISTS oss_health_wh WITH
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  STATEMENT_TIMEOUT_IN_SECONDS = 600
  RESOURCE_MONITOR = oss_health_monitor;

CREATE DATABASE IF NOT EXISTS oss_health;
CREATE SCHEMA IF NOT EXISTS oss_health.raw;

CREATE TABLE IF NOT EXISTS oss_health.raw.events (
  event_id        VARCHAR,
  event_type      VARCHAR,
  action          VARCHAR,
  actor_id        NUMBER,
  actor_login     VARCHAR,
  is_bot          BOOLEAN,
  repo_id         NUMBER,
  repo_name       VARCHAR,
  created_at      TIMESTAMP_NTZ,
  item_number     NUMBER,
  item_type       VARCHAR,
  item_author_id  NUMBER,
  item_created_at TIMESTAMP_NTZ,
  item_closed_at  TIMESTAMP_NTZ,
  item_merged_at  TIMESTAMP_NTZ,
  review_state    VARCHAR,
  source_hour     VARCHAR
);

-- The pipeline's own role: it can load raw.events and build tables in this database only.
CREATE ROLE IF NOT EXISTS oss_health_role;
GRANT USAGE ON WAREHOUSE oss_health_wh TO ROLE oss_health_role;
GRANT USAGE, CREATE SCHEMA ON DATABASE oss_health TO ROLE oss_health_role;
GRANT USAGE ON SCHEMA oss_health.raw TO ROLE oss_health_role;
GRANT SELECT, INSERT, DELETE ON TABLE oss_health.raw.events TO ROLE oss_health_role;
GRANT ROLE oss_health_role TO ROLE SYSADMIN;

-- A service user has no password. It can only sign in with the matching private key.
CREATE USER IF NOT EXISTS oss_health_pipeline
  TYPE = SERVICE
  DEFAULT_ROLE = oss_health_role
  DEFAULT_WAREHOUSE = oss_health_wh
  RSA_PUBLIC_KEY = '{{PUBLIC_KEY}}';
GRANT ROLE oss_health_role TO USER oss_health_pipeline;
