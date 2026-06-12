-- ============================================================
-- ARRIS REAL ESTATE — Row Level Security Policies  v1.0
-- Run AFTER 001_initial_schema.sql
-- ============================================================

ALTER TABLE public.profiles          ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.properties        ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.agents            ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.currency_rates    ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.inventory_locks   ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.kyc_records       ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.contact_messages  ENABLE ROW LEVEL SECURITY;

-- ── PROFILES ──────────────────────────────────────────────
CREATE POLICY "profiles_own_read"   ON public.profiles FOR SELECT USING (auth.uid() = id);
CREATE POLICY "profiles_own_update" ON public.profiles FOR UPDATE USING (auth.uid() = id);
CREATE POLICY "profiles_own_insert" ON public.profiles FOR INSERT WITH CHECK (auth.uid() = id);

-- ── PROPERTIES (public read, admin write) ─────────────────
CREATE POLICY "properties_public_read"
  ON public.properties FOR SELECT USING (TRUE);

CREATE POLICY "properties_admin_insert"
  ON public.properties FOR INSERT
  WITH CHECK (
    EXISTS (SELECT 1 FROM public.profiles WHERE id = auth.uid() AND role IN ('admin','agent','developer'))
  );

CREATE POLICY "properties_admin_update"
  ON public.properties FOR UPDATE
  USING (
    EXISTS (SELECT 1 FROM public.profiles WHERE id = auth.uid() AND role IN ('admin','agent'))
  );

-- ── AGENTS (public read) ──────────────────────────────────
CREATE POLICY "agents_public_read" ON public.agents FOR SELECT USING (TRUE);

CREATE POLICY "agents_own_update"
  ON public.agents FOR UPDATE
  USING (auth.uid() = profile_id);

-- ── CURRENCY RATES (public read, service-role write) ──────
CREATE POLICY "currency_rates_public_read"
  ON public.currency_rates FOR SELECT USING (TRUE);

-- ── INVENTORY LOCKS ───────────────────────────────────────
-- Investors can see and manage their own locks.
-- Admins and agents can see all locks (for monitoring).
CREATE POLICY "locks_own_read"
  ON public.inventory_locks FOR SELECT
  USING (
    auth.uid() = investor_id
    OR EXISTS (SELECT 1 FROM public.profiles WHERE id = auth.uid() AND role IN ('admin','agent'))
  );

CREATE POLICY "locks_own_insert"
  ON public.inventory_locks FOR INSERT
  WITH CHECK (auth.uid() = investor_id);

CREATE POLICY "locks_own_delete"
  ON public.inventory_locks FOR DELETE
  USING (auth.uid() = investor_id);

CREATE POLICY "locks_admin_update"
  ON public.inventory_locks FOR UPDATE
  USING (
    auth.uid() = investor_id
    OR EXISTS (SELECT 1 FROM public.profiles WHERE id = auth.uid() AND role = 'admin')
  );

-- ── KYC RECORDS ───────────────────────────────────────────
CREATE POLICY "kyc_own_read"   ON public.kyc_records FOR SELECT USING (auth.uid() = profile_id);
CREATE POLICY "kyc_own_insert" ON public.kyc_records FOR INSERT WITH CHECK (auth.uid() = profile_id);
CREATE POLICY "kyc_own_update" ON public.kyc_records FOR UPDATE USING (auth.uid() = profile_id);

-- ── CONTACT MESSAGES (anyone can insert) ─────────────────
CREATE POLICY "contact_anon_insert"
  ON public.contact_messages FOR INSERT WITH CHECK (TRUE);
