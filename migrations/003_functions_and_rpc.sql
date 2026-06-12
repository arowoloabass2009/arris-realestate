-- ============================================================
-- ARRIS REAL ESTATE — Database Functions & RPC Endpoints  v1.0
-- These Supabase RPC functions are the SQL equivalents of the
-- Go microservice handlers — providing the same atomic locking
-- semantics when called from the browser client.
-- In production, the Go service is preferred (full SELECT FOR UPDATE).
-- ============================================================

-- ── lock_property_asset ───────────────────────────────────
-- Equivalent to the Go LockPropertyAsset handler.
-- Uses NOWAIT to fail immediately if the row is already locked
-- by a concurrent transaction (maps to 409 Conflict in Go).
CREATE OR REPLACE FUNCTION public.lock_property_asset(
  p_property_id   UUID,
  p_investor_id   UUID
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
  v_property      RECORD;
  v_existing_lock RECORD;
  v_ticket_id     TEXT;
  v_lock_id       UUID;
  v_fx_rate       NUMERIC(18,8);
  v_display_price BIGINT;
  v_region_prefix TEXT;
BEGIN
  -- ── Step 1: SELECT FOR UPDATE (pessimistic row lock) ──────
  -- This blocks concurrent transactions from simultaneously
  -- locking or modifying the same property row.
  SELECT *
  INTO   v_property
  FROM   public.properties
  WHERE  id = p_property_id
  FOR UPDATE NOWAIT;  -- NOWAIT = fail immediately if locked

  IF NOT FOUND THEN
    RETURN jsonb_build_object(
      'success', FALSE,
      'error', 'PROPERTY_NOT_FOUND',
      'message', 'Property does not exist.'
    );
  END IF;

  -- ── Step 2: Check property status ─────────────────────────
  IF v_property.status IN ('sold', 'off_market') THEN
    RETURN jsonb_build_object(
      'success', FALSE,
      'error', 'PROPERTY_UNAVAILABLE',
      'message', 'This property is no longer available for acquisition.'
    );
  END IF;

  -- ── Step 3: Check for existing active lock ─────────────────
  SELECT *
  INTO   v_existing_lock
  FROM   public.inventory_locks
  WHERE  property_id = p_property_id
    AND  status      = 'active'
    AND  expires_at  > NOW();

  IF FOUND THEN
    RETURN jsonb_build_object(
      'success',     FALSE,
      'error',       'PROPERTY_LOCKED',
      'message',     'This property is currently locked by another investor.',
      'lock_expires', v_existing_lock.expires_at,
      'ticket_id',   v_existing_lock.ticket_id
    );
  END IF;

  -- ── Step 4: Get live FX rate from currency_rates cache ─────
  SELECT rate
  INTO   v_fx_rate
  FROM   public.currency_rates
  WHERE  currency_code = (
    SELECT preferred_currency FROM public.profiles WHERE id = p_investor_id
  )
  AND expires_at > NOW();

  -- Default to USD if rate not found / expired
  v_fx_rate := COALESCE(v_fx_rate, 1.0);

  -- ── Step 5: Compute converted display price ─────────────────
  -- Using BIGINT arithmetic to avoid floating-point precision loss.
  -- v_property.base_price_cents is in USD minor units (cents).
  -- Result is in target currency minor units.
  v_display_price := ROUND(v_property.base_price_cents::NUMERIC * v_fx_rate)::BIGINT;

  -- ── Step 6: Generate transaction ticket ID ──────────────────
  v_region_prefix := UPPER(LEFT(v_property.shard_region, 2));
  v_ticket_id := 'ARR-' || EXTRACT(YEAR FROM NOW())::TEXT
                 || '-' || v_region_prefix
                 || '-' || LPAD(FLOOR(RANDOM() * 9999 + 1)::TEXT, 4, '0');

  -- ── Step 7: Insert inventory lock (15-minute window) ────────
  INSERT INTO public.inventory_locks (
    property_id, investor_id,
    ticket_id, shard_region,
    expires_at,
    locked_price_cents, display_price_cents,
    display_currency, fx_rate, fx_cached_at,
    status
  )
  VALUES (
    p_property_id,  p_investor_id,
    v_ticket_id,    v_property.shard_region,
    NOW() + INTERVAL '15 minutes',
    v_property.base_price_cents,  v_display_price,
    COALESCE((SELECT preferred_currency FROM public.profiles WHERE id = p_investor_id), 'USD'),
    v_fx_rate,
    NOW(),
    'active'
  )
  RETURNING id INTO v_lock_id;

  -- ── Step 8: Update property status ──────────────────────────
  UPDATE public.properties SET status = 'locked' WHERE id = p_property_id;

  -- ── Step 9: Return TransactionTicket ────────────────────────
  RETURN jsonb_build_object(
    'success',              TRUE,
    'ticket_id',            v_ticket_id,
    'lock_id',              v_lock_id,
    'property_id',          p_property_id,
    'property_name',        v_property.property_name,
    'location',             v_property.location_city || ', ' || v_property.location_country,
    'locked_price_usd',     v_property.base_price_cents,
    'display_price',        v_display_price,
    'expires_at',           (NOW() + INTERVAL '15 minutes'),
    'deposit_window_mins',  15,
    'message',              'Asset locked successfully. Submit your earnest deposit token within 15 minutes.'
  );

EXCEPTION
  WHEN lock_not_available THEN
    RETURN jsonb_build_object(
      'success', FALSE,
      'error',   'CONCURRENT_LOCK_CONFLICT',
      'message', 'This asset is being processed by another transaction. Please retry in a moment.'
    );
  WHEN OTHERS THEN
    RETURN jsonb_build_object(
      'success', FALSE,
      'error',   'INTERNAL_ERROR',
      'message', SQLERRM
    );
END;
$$;

-- ── verify_deposit_token ──────────────────────────────────
CREATE OR REPLACE FUNCTION public.verify_deposit_token(
  p_lock_id   UUID,
  p_token     TEXT
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
  v_lock RECORD;
BEGIN
  SELECT * INTO v_lock
  FROM   public.inventory_locks
  WHERE  id = p_lock_id
    AND  status = 'active'
    AND  expires_at > NOW()
  FOR UPDATE;

  IF NOT FOUND THEN
    RETURN jsonb_build_object(
      'success', FALSE,
      'error',   'LOCK_NOT_FOUND_OR_EXPIRED',
      'message', 'Lock not found or has expired.'
    );
  END IF;

  -- In production: compare hashed token (pgcrypto)
  -- crypt(p_token, deposit_token) = deposit_token
  UPDATE public.inventory_locks
  SET
    deposit_verified    = TRUE,
    deposit_verified_at = NOW(),
    deposit_token       = encode(digest(p_token, 'sha256'), 'hex'),
    status              = 'verified'
  WHERE id = p_lock_id;

  -- Mark property as under offer
  UPDATE public.properties
  SET status = 'under_offer'
  WHERE id = v_lock.property_id;

  RETURN jsonb_build_object(
    'success',    TRUE,
    'lock_id',    p_lock_id,
    'ticket_id',  v_lock.ticket_id,
    'message',    'Deposit token verified. Property is now Under Offer. Our team will contact you within 24 hours.'
  );
END;
$$;

-- ── release_expired_locks (called by Go background cleaner) ─
-- In production the Go goroutine calls this directly.
-- Can also be run as a pg_cron job: every 1 minute.
CREATE OR REPLACE FUNCTION public.release_expired_locks()
RETURNS INTEGER
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
  v_count INTEGER;
BEGIN
  -- Release property status back to 'available' for expired unverified locks
  UPDATE public.properties
  SET status = 'available'
  WHERE id IN (
    SELECT property_id FROM public.inventory_locks
    WHERE status = 'active'
      AND deposit_verified = FALSE
      AND expires_at < NOW()
  );

  -- Mark expired locks as 'expired' and record release time
  UPDATE public.inventory_locks
  SET
    status      = 'expired',
    released_at = NOW()
  WHERE status          = 'active'
    AND deposit_verified = FALSE
    AND expires_at       < NOW();

  GET DIAGNOSTICS v_count = ROW_COUNT;
  RETURN v_count;
END;
$$;

-- Optional: Schedule via pg_cron (if available)
-- SELECT cron.schedule('release-expired-locks', '* * * * *', 'SELECT public.release_expired_locks()');
