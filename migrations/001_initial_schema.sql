-- ============================================================
-- ARRIS REAL ESTATE — Initial Database Schema  v1.0
-- Global Luxury Property Platform
-- Designed for distributed PostgreSQL with geographic sharding
-- Run in Supabase SQL Editor (or PostgreSQL 15+)
-- ============================================================

-- ── Enable extensions ─────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ============================================================
-- PROFILES
-- Created automatically on auth.users signup via trigger
-- ============================================================
CREATE TABLE IF NOT EXISTS public.profiles (
  id                  UUID          PRIMARY KEY REFERENCES auth.users(id) ON DELETE CASCADE,
  first_name          TEXT,
  last_name           TEXT,
  email               TEXT          NOT NULL,
  phone               TEXT,
  role                TEXT          NOT NULL DEFAULT 'investor'
                        CHECK (role IN ('investor','agent','developer','admin')),
  country             TEXT,
  preferred_currency  TEXT          NOT NULL DEFAULT 'USD'
                        CHECK (preferred_currency IN ('USD','GBP','EUR','NGN','AED','JPY','CHF','CAD','SGD')),
  created_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION public.handle_new_user()
RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER AS $$
BEGIN
  INSERT INTO public.profiles (id, first_name, last_name, email, role)
  VALUES (
    NEW.id,
    NEW.raw_user_meta_data->>'first_name',
    NEW.raw_user_meta_data->>'last_name',
    NEW.email,
    COALESCE(NEW.raw_user_meta_data->>'role', 'investor')
  )
  ON CONFLICT (id) DO NOTHING;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS on_auth_user_created ON auth.users;
CREATE TRIGGER on_auth_user_created
  AFTER INSERT ON auth.users
  FOR EACH ROW EXECUTE PROCEDURE public.handle_new_user();

-- ============================================================
-- PROPERTIES
-- base_price_cents: immutable USD price stored as bigint (minor units)
-- area_sqm_scaled:  area in square metres × 100 (fixed-point, 2 decimal places)
-- All monetary values are in USD cents (bigint) to avoid float errors.
-- ============================================================
CREATE TABLE IF NOT EXISTS public.properties (
  id                  UUID          PRIMARY KEY DEFAULT uuid_generate_v4(),

  -- Identity
  property_name       TEXT          NOT NULL,
  property_type       TEXT          NOT NULL
                        CHECK (property_type IN ('penthouse','villa','mansion','apartment','land','commercial','duplex')),
  description         TEXT,
  highlights          TEXT[],

  -- Location (used for geographic sharding key)
  location_country    TEXT          NOT NULL,   -- ISO 3166-1 alpha-2 e.g. 'MC','GB','NG','AE'
  location_city       TEXT          NOT NULL,
  location_address    TEXT,
  location_district   TEXT,
  shard_region        TEXT          NOT NULL     -- 'eu','africa','mea','americas','asia'
                        CHECK (shard_region IN ('eu','africa','mea','americas','asia')),

  -- Precise monetary value (USD cents as bigint — no float rounding)
  base_price_cents    BIGINT        NOT NULL CHECK (base_price_cents > 0),

  -- Precise land measurements (scaled integers × 100 = 2 decimal places)
  area_sqm_scaled     BIGINT,       -- area in m² × 100
  area_hectares_scaled BIGINT,      -- area in hectares × 10000
  area_sqft_scaled    BIGINT,       -- area in sq ft × 100

  -- Property details
  bedrooms            SMALLINT      DEFAULT 0,
  bathrooms           SMALLINT      DEFAULT 0,
  parking_spaces      SMALLINT      DEFAULT 0,
  floor_level         SMALLINT,
  total_floors        SMALLINT,
  year_built          SMALLINT,

  -- Status
  status              TEXT          NOT NULL DEFAULT 'available'
                        CHECK (status IN ('available','locked','under_offer','sold','off_market')),
  is_featured         BOOLEAN       NOT NULL DEFAULT FALSE,
  is_luxury           BOOLEAN       NOT NULL DEFAULT FALSE,

  -- Media
  primary_image_url   TEXT,
  image_urls          TEXT[],
  virtual_tour_url    TEXT,

  -- Agent
  agent_id            UUID          REFERENCES public.agents(id) ON DELETE SET NULL,

  -- Metadata
  created_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

-- Index for fast lookups by region (sharding key)
CREATE INDEX IF NOT EXISTS idx_properties_shard_region ON public.properties(shard_region);
CREATE INDEX IF NOT EXISTS idx_properties_status        ON public.properties(status);
CREATE INDEX IF NOT EXISTS idx_properties_type          ON public.properties(property_type);
CREATE INDEX IF NOT EXISTS idx_properties_country       ON public.properties(location_country);
CREATE INDEX IF NOT EXISTS idx_properties_price         ON public.properties(base_price_cents);

-- ============================================================
-- AGENTS
-- ============================================================
CREATE TABLE IF NOT EXISTS public.agents (
  id              UUID          PRIMARY KEY DEFAULT uuid_generate_v4(),
  profile_id      UUID          REFERENCES public.profiles(id) ON DELETE CASCADE,
  agent_code      TEXT          UNIQUE NOT NULL,
  display_name    TEXT          NOT NULL,
  agency_name     TEXT,
  phone           TEXT,
  email           TEXT,
  specialisation  TEXT[],       -- ['luxury','commercial','land','residential']
  markets         TEXT[],       -- ISO country codes they operate in
  languages       TEXT[],
  commission_bps  INTEGER       DEFAULT 250, -- basis points (250 = 2.5%)
  status          TEXT          NOT NULL DEFAULT 'active'
                    CHECK (status IN ('active','inactive','suspended')),
  avatar_url      TEXT,
  created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  updated_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

-- ============================================================
-- CURRENCY RATES
-- Populated by the Go background FX feed goroutine.
-- Redis TTL = 120 seconds. This table is the persistent store;
-- Redis is the hot cache.
-- ============================================================
CREATE TABLE IF NOT EXISTS public.currency_rates (
  id              UUID          PRIMARY KEY DEFAULT uuid_generate_v4(),

  -- Base is always USD. rate = how many currency_code per 1 USD.
  currency_code   TEXT          NOT NULL,  -- 'GBP','EUR','NGN','AED','JPY','CHF',...
  currency_name   TEXT          NOT NULL,
  currency_flag   TEXT,

  -- Rate stored as NUMERIC(18,8) for precision — Go uses decimal library
  rate            NUMERIC(18,8) NOT NULL CHECK (rate > 0),

  -- Source metadata
  source          TEXT          DEFAULT 'interbank', -- 'interbank','ecb','cbn','uae_cb'
  bid             NUMERIC(18,8),
  ask             NUMERIC(18,8),
  mid             NUMERIC(18,8),

  -- Cache metadata (mirrors Redis TTL logic)
  cached_at       TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  ttl_seconds     INTEGER       NOT NULL DEFAULT 120,
  expires_at      TIMESTAMPTZ   GENERATED ALWAYS AS (cached_at + (ttl_seconds || ' seconds')::INTERVAL) STORED,

  updated_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW(),

  UNIQUE (currency_code)
);

-- Seed base rates (Go FX goroutine will update these)
INSERT INTO public.currency_rates (currency_code, currency_name, currency_flag, rate, source) VALUES
  ('GBP', 'British Pound Sterling',    '🇬🇧', 0.78920000, 'interbank'),
  ('EUR', 'Euro',                      '🇪🇺', 0.91850000, 'ecb'),
  ('NGN', 'Nigerian Naira',            '🇳🇬', 1502.40000000, 'cbn'),
  ('AED', 'UAE Dirham',               '🇦🇪', 3.67250000, 'uae_cb'),
  ('JPY', 'Japanese Yen',              '🇯🇵', 157.40000000, 'interbank'),
  ('CHF', 'Swiss Franc',               '🇨🇭', 0.89140000, 'interbank'),
  ('CAD', 'Canadian Dollar',           '🇨🇦', 1.36480000, 'interbank'),
  ('SGD', 'Singapore Dollar',          '🇸🇬', 1.34210000, 'interbank'),
  ('ZAR', 'South African Rand',        '🇿🇦', 18.62000000, 'interbank'),
  ('GHS', 'Ghanaian Cedi',             '🇬🇭', 15.80000000, 'interbank'),
  ('CNY', 'Chinese Yuan Renminbi',     '🇨🇳', 7.24000000, 'interbank'),
  ('INR', 'Indian Rupee',              '🇮🇳', 83.50000000, 'interbank')
ON CONFLICT (currency_code) DO NOTHING;

-- ============================================================
-- INVENTORY LOCKS
-- Central to the pessimistic locking mechanism.
-- The Go LockPropertyAsset handler atomically:
--   1. SELECT ... FOR UPDATE on properties row
--   2. Checks this table for unexpired active locks
--   3. Inserts a new row with a 15-minute expiry
-- The background cleaner goroutine DELETEs rows where
--   expires_at < NOW() AND deposit_verified = FALSE
-- ============================================================
CREATE TABLE IF NOT EXISTS public.inventory_locks (
  id                  UUID          PRIMARY KEY DEFAULT uuid_generate_v4(),

  property_id         UUID          NOT NULL REFERENCES public.properties(id) ON DELETE CASCADE,
  investor_id         UUID          NOT NULL REFERENCES public.profiles(id) ON DELETE CASCADE,
  agent_id            UUID          REFERENCES public.agents(id) ON DELETE SET NULL,

  -- Transaction ticket details
  ticket_id           TEXT          UNIQUE NOT NULL,  -- e.g. 'ARR-2026-MC-0847'
  shard_region        TEXT          NOT NULL,         -- denormalized for routing

  -- Lock timing (15-minute window)
  created_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  expires_at          TIMESTAMPTZ   NOT NULL DEFAULT (NOW() + INTERVAL '15 minutes'),
  extended_at         TIMESTAMPTZ,
  released_at         TIMESTAMPTZ,

  -- Deposit verification
  deposit_verified    BOOLEAN       NOT NULL DEFAULT FALSE,
  deposit_token       TEXT,         -- hashed earnest deposit token
  deposit_amount_cents BIGINT,      -- earnest deposit in USD cents
  deposit_verified_at TIMESTAMPTZ,

  -- Pricing snapshot at time of lock (immutable record)
  locked_price_cents  BIGINT        NOT NULL,  -- USD cents (bigint, from property)
  display_currency    TEXT          NOT NULL DEFAULT 'USD',
  display_price_cents BIGINT        NOT NULL,  -- converted price at lock time

  -- Exchange rate snapshot (what rate was used at lock time)
  fx_rate             NUMERIC(18,8),
  fx_source           TEXT,
  fx_cached_at        TIMESTAMPTZ,

  -- Lock status
  status              TEXT          NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active','verified','expired','released','converted')),

  -- IP + session metadata (for audit)
  client_ip           TEXT,
  session_id          TEXT,

  CONSTRAINT uq_active_property_lock
    UNIQUE (property_id, status) DEFERRABLE INITIALLY DEFERRED
);

-- Fast lookup: find active lock for a property (used in SELECT FOR UPDATE check)
CREATE INDEX IF NOT EXISTS idx_locks_property_active
  ON public.inventory_locks(property_id, status)
  WHERE status = 'active';

CREATE INDEX IF NOT EXISTS idx_locks_investor
  ON public.inventory_locks(investor_id);

CREATE INDEX IF NOT EXISTS idx_locks_expires_at
  ON public.inventory_locks(expires_at)
  WHERE status = 'active';

-- ============================================================
-- KYC RECORDS
-- ============================================================
CREATE TABLE IF NOT EXISTS public.kyc_records (
  id                    UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
  profile_id            UUID        UNIQUE NOT NULL REFERENCES public.profiles(id) ON DELETE CASCADE,

  -- Personal identity
  first_name            TEXT,
  middle_name           TEXT,
  last_name             TEXT,
  date_of_birth         DATE,
  gender                TEXT,
  nationality           TEXT,
  phone                 TEXT,
  residential_address   TEXT,

  -- Investment profile
  investment_budget     TEXT,         -- e.g. '2m_10m'
  preferred_currency    TEXT,
  source_of_funds       TEXT,
  is_pep                BOOLEAN       DEFAULT FALSE,
  is_sanctioned         BOOLEAN       DEFAULT FALSE,
  notes                 TEXT,

  -- ID documents
  id_type               TEXT,
  id_number             TEXT,
  id_front_url          TEXT,
  id_back_url           TEXT,

  -- Verification status
  status                TEXT          NOT NULL DEFAULT 'draft'
                          CHECK (status IN ('draft','under_review','verified','rejected')),
  submitted_at          TIMESTAMPTZ,
  reviewed_at           TIMESTAMPTZ,
  reviewer_id           UUID          REFERENCES public.profiles(id),
  rejection_reason      TEXT,

  created_at            TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  updated_at            TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

-- ============================================================
-- CONTACT MESSAGES
-- ============================================================
CREATE TABLE IF NOT EXISTS public.contact_messages (
  id          UUID          PRIMARY KEY DEFAULT uuid_generate_v4(),
  first_name  TEXT          NOT NULL,
  last_name   TEXT          NOT NULL,
  email       TEXT          NOT NULL,
  subject     TEXT,
  message     TEXT          NOT NULL,
  created_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

-- ============================================================
-- UPDATED_AT TRIGGER (applied to all mutable tables)
-- ============================================================
CREATE OR REPLACE FUNCTION public.set_updated_at()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  NEW.updated_at = NOW();
  RETURN NEW;
END;
$$;

DO $$ DECLARE t TEXT;
BEGIN FOR t IN VALUES ('profiles'),('properties'),('agents'),('currency_rates'),('kyc_records')
  LOOP
    EXECUTE FORMAT(
      'DROP TRIGGER IF EXISTS trg_%1$s_updated_at ON public.%1$s;
       CREATE TRIGGER trg_%1$s_updated_at
         BEFORE UPDATE ON public.%1$s
         FOR EACH ROW EXECUTE PROCEDURE public.set_updated_at();', t);
  END LOOP;
END $$;
