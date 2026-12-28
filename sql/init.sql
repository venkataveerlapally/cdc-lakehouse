-- Deliberately loose source table: no CHECKs, so bad data can reach the pipeline.
CREATE TABLE IF NOT EXISTS public.transactions (
  id          BIGINT PRIMARY KEY,
  account_id  TEXT,
  amount      NUMERIC(12,2),
  currency    TEXT,
  status      TEXT,
  event_time  TIMESTAMPTZ
);
-- Ground truth for scoring the contract. NOT published to CDC, so the pipeline never sees it.
CREATE TABLE IF NOT EXISTS public.injected_defects (id BIGINT PRIMARY KEY, kind TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS public.load_log (
  phase TEXT, events BIGINT, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ);
DROP PUBLICATION IF EXISTS cdc_pub;
CREATE PUBLICATION cdc_pub FOR TABLE public.transactions;
