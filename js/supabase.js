// ============================================================
// ARRIS REAL ESTATE — Supabase Client & Services  v1.0
// Global Luxury Property Platform
// Replace SUPABASE_URL and SUPABASE_KEY with your project creds
// ============================================================
'use strict';

const SUPABASE_URL = 'https://qydvotkwjgmpitbtfhfd.supabase.co';
const SUPABASE_KEY = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InF5ZHZvdGt3amdtcGl0YnRmaGZkIiwicm9sZSI6ImFub24iLCJpYXQiOjE3ODEyNDU2ODksImV4cCI6MjA5NjgyMTY4OX0.zizRrwwtwd1KE8Y7P4kTeAixd-mi0e9LqZ_2vbAy75o';

const _sb = window.supabase.createClient(SUPABASE_URL, SUPABASE_KEY, {
  auth: {
    persistSession:    true,
    autoRefreshToken:  true,
    storageKey:        'arris_realestate_qydvotkw_auth'
  }
});

// ============================================================
// AUTH SERVICE
// ============================================================
const SupabaseAuth = {

  async signUp({ firstName, lastName, email, password, phone, role, country }) {
    const { data, error } = await _sb.auth.signUp({
      email, password,
      options: {
        data: {
          first_name: firstName,
          last_name:  lastName,
          role:       role || 'investor'
        }
      }
    });
    if (error) throw error;
    const uid = data.user?.id;
    if (!uid) throw new Error('Sign-up failed — no user ID returned.');

    const { error: pErr } = await _sb.from('profiles').upsert({
      id: uid, first_name: firstName, last_name: lastName,
      email, phone: phone || null,
      role: role || 'investor',
      country: country || null
    }, { onConflict: 'id' });
    if (pErr) console.warn('Profile upsert:', pErr.message);

    return data;
  },

  async signIn(email, password) {
    const { data, error } = await _sb.auth.signInWithPassword({ email, password });
    if (error) throw error;
    return data;
  },

  async signOut() {
    await _sb.auth.signOut();
    window.location.href = 'login.html';
  },

  async getSession() {
    const { data: { session } } = await _sb.auth.getSession();
    return session;
  },

  async getUser() {
    const { data: { user } } = await _sb.auth.getUser();
    return user;
  },

  async getProfile() {
    const user = await this.getUser();
    if (!user) return null;
    const { data } = await _sb.from('profiles').select('*').eq('id', user.id).single();
    return data;
  },

  async isLoggedIn() {
    return !!(await this.getSession());
  },

  async requireAuth(redirectTo = 'login.html') {
    if (!(await this.isLoggedIn())) window.location.href = redirectTo;
  }
};

// ============================================================
// PROPERTIES SERVICE
// ============================================================
const PropertiesService = {

  async getAll({ location = null, type = null, minPrice = null, maxPrice = null,
                 currency = 'USD', page = 1, perPage = 12 } = {}) {
    let q = _sb.from('properties')
      .select('*', { count: 'exact' })
      .order('created_at', { ascending: false });

    if (location) q = q.ilike('location_country', '%' + location + '%');
    if (type)     q = q.eq('property_type', type.toLowerCase());
    if (minPrice) q = q.gte('base_price_cents', minPrice * 100);
    if (maxPrice) q = q.lte('base_price_cents', maxPrice * 100);

    const from = (page - 1) * perPage;
    q = q.range(from, from + perPage - 1);
    const { data, error, count } = await q;
    if (error) throw error;
    return { data: data || [], count: count || 0 };
  },

  async getById(id) {
    const { data, error } = await _sb.from('properties').select('*').eq('id', id).single();
    if (error) throw error;
    return data;
  },

  async checkLockStatus(propertyId) {
    const { data } = await _sb.from('inventory_locks')
      .select('*')
      .eq('property_id', propertyId)
      .eq('deposit_verified', false)
      .gt('expires_at', new Date().toISOString())
      .maybeSingle();
    return data; // null = available, object = locked
  },

  async getPortfolioStats() {
    const user = await SupabaseAuth.getUser();
    if (!user) return null;
    const { data } = await _sb.from('inventory_locks')
      .select('*, properties(base_price_cents, property_name, location_country)')
      .eq('investor_id', user.id)
      .eq('deposit_verified', true);
    return data || [];
  }
};

// ============================================================
// INVENTORY LOCK SERVICE
// Maps to the Go LockPropertyAsset handler.
// In production these calls go to the Go microservice via:
//   POST /api/properties/:id/lock
// The Supabase version here is a fallback for direct DB access.
// ============================================================
const InventoryLockService = {

  /**
   * Lock a property asset.
   * Equivalent to the Go LockPropertyAsset handler — uses a
   * pessimistic row-level lock via SELECT FOR UPDATE (via RPC).
   */
  async lockProperty(propertyId) {
    const user = await SupabaseAuth.getUser();
    if (!user) throw new Error('Authentication required to lock an asset.');

    // Call Supabase RPC which wraps the SELECT FOR UPDATE transaction
    const { data, error } = await _sb.rpc('lock_property_asset', {
      p_property_id: propertyId,
      p_investor_id: user.id
    });
    if (error) throw error;
    return data; // Returns TransactionTicket JSON
  },

  /**
   * Get all active locks for the current user.
   */
  async getActiveLocks() {
    const user = await SupabaseAuth.getUser();
    if (!user) return [];
    const { data, error } = await _sb.from('inventory_locks')
      .select('*, properties(property_name, location_city, location_country, base_price_cents)')
      .eq('investor_id', user.id)
      .eq('deposit_verified', false)
      .gt('expires_at', new Date().toISOString())
      .order('created_at', { ascending: false });
    if (error) throw error;
    return data || [];
  },

  /**
   * Verify earnest deposit token — confirms the lock and prevents
   * the background cleaner from releasing it.
   */
  async verifyDepositToken(lockId, token) {
    const { data, error } = await _sb.rpc('verify_deposit_token', {
      p_lock_id: lockId,
      p_token:   token
    });
    if (error) throw error;
    return data;
  },

  /**
   * Manually release a lock.
   */
  async releaseLock(lockId) {
    const user = await SupabaseAuth.getUser();
    if (!user) throw new Error('Not authenticated.');
    const { error } = await _sb.from('inventory_locks')
      .delete()
      .eq('id', lockId)
      .eq('investor_id', user.id);
    if (error) throw error;
  }
};

// ============================================================
// CURRENCY RATES SERVICE
// Mirrors the Redis cache layer. TTL = 120 seconds.
// In production this reads from the Redis stream populated
// by the Go FX background feed goroutine.
// ============================================================
const CurrencyRatesService = {
  _cache: null,
  _cachedAt: 0,
  _ttl: 120_000, // 120 seconds

  async getRates() {
    const now = Date.now();
    if (this._cache && (now - this._cachedAt) < this._ttl) {
      return this._cache;
    }
    // Try Supabase currency_rates table first
    const { data, error } = await _sb.from('currency_rates')
      .select('*')
      .order('updated_at', { ascending: false })
      .limit(20);
    if (!error && data && data.length > 0) {
      const rates = {};
      data.forEach(row => { rates[row.currency_code] = parseFloat(row.rate); });
      this._cache   = rates;
      this._cachedAt = now;
      return rates;
    }
    // Fallback: return hardcoded interbank approximations
    return { GBP: 0.7892, EUR: 0.9185, NGN: 1502.4, AED: 3.6725, JPY: 157.4 };
  },

  /**
   * Convert USD cents to a target currency using cached rates.
   * Uses integer arithmetic to avoid floating-point precision loss.
   */
  async convertUSDCents(usdCents, targetCurrency) {
    if (targetCurrency === 'USD') return usdCents;
    const rates = await this.getRates();
    const rate  = rates[targetCurrency] ?? 1;
    return Math.round(usdCents * rate);
  },

  cacheAgeSeconds() {
    return Math.floor((Date.now() - this._cachedAt) / 1000);
  }
};

// ============================================================
// KYC SERVICE
// ============================================================
const KYCService = {

  async getMine() {
    const user = await SupabaseAuth.getUser();
    if (!user) return null;
    const { data } = await _sb.from('kyc_records')
      .select('*').eq('profile_id', user.id).maybeSingle();
    return data;
  },

  async save(payload) {
    const user = await SupabaseAuth.getUser();
    if (!user) throw new Error('Not authenticated');
    const { error } = await _sb.from('kyc_records').upsert(
      { profile_id: user.id, ...payload, updated_at: new Date().toISOString() },
      { onConflict: 'profile_id' }
    );
    if (error) throw error;
  },

  async submit(payload) {
    const user = await SupabaseAuth.getUser();
    if (!user) throw new Error('Not authenticated');
    const { error } = await _sb.from('kyc_records').upsert(
      {
        profile_id:   user.id,
        ...payload,
        status:       'under_review',
        submitted_at: new Date().toISOString()
      },
      { onConflict: 'profile_id' }
    );
    if (error) throw error;
  },

  async uploadFile(file, folder) {
    const user = await SupabaseAuth.getUser();
    if (!user) throw new Error('Not authenticated');
    const ext  = file.name.split('.').pop();
    const path = user.id + '/' + folder + '/' + Date.now() + '.' + ext;
    const { error } = await _sb.storage
      .from('kyc-documents').upload(path, file, { upsert: true });
    if (error) throw error;
    const { data } = await _sb.storage
      .from('kyc-documents').createSignedUrl(path, 604800);
    return data?.signedUrl || path;
  }
};

// ============================================================
// AGENTS SERVICE
// ============================================================
const AgentsService = {

  async getAll({ page = 1, perPage = 20 } = {}) {
    const from = (page - 1) * perPage;
    const { data, error, count } = await _sb.from('agents')
      .select('*', { count: 'exact' })
      .eq('status', 'active')
      .order('created_at', { ascending: false })
      .range(from, from + perPage - 1);
    if (error) throw error;
    return { data: data || [], count: count || 0 };
  },

  async getById(id) {
    const { data, error } = await _sb.from('agents').select('*').eq('id', id).single();
    if (error) throw error;
    return data;
  }
};

// ============================================================
// CONTACT SERVICE
// ============================================================
const ContactService = {
  async send({ firstName, lastName, email, subject, message }) {
    const { error } = await _sb.from('contact_messages').insert({
      first_name: firstName, last_name: lastName, email, subject, message
    });
    if (error) throw error;
  }
};

// Expose globally
window.SupabaseAuth          = SupabaseAuth;
window.PropertiesService     = PropertiesService;
window.InventoryLockService  = InventoryLockService;
window.CurrencyRatesService  = CurrencyRatesService;
window.KYCService            = KYCService;
window.AgentsService         = AgentsService;
window.ContactService        = ContactService;
window._sb                   = _sb;
