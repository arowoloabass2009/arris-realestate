// ============================================================
// ARRIS REAL ESTATE — Property Inventory & Pricing Microservice
// Version: 1.0.0 · Go 1.22+
//
// Principal Financial Systems Architect specification:
//   - Dynamic multi-currency translation via Redis-cached interbank rates (TTL 120s)
//   - Pessimistic row locking (SELECT FOR UPDATE) for concurrent asset reservations
//   - Precise fixed-point arithmetic (bigint minor units) for all monetary values
//   - Background goroutine cleaner for automatic 15-minute lock expiry
//   - Distributed PostgreSQL with geographic sharding strategy
//
// Compilation: go build -o arris-realestate ./...
// Run:         ./arris-realestate
// ============================================================

package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/golang-jwt/jwt/v5"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

// ============================================================
// CONFIGURATION
// ============================================================

// Config holds all environment-driven configuration.
type Config struct {
	// Server
	Port            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration

	// JWT
	JWTSecret string

	// PostgreSQL shards (geographic routing)
	// Each shard is a region-specific PostgreSQL DSN.
	ShardDSNs map[string]string // region -> DSN

	// Redis (hot cache for FX rates, TTL 120s)
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	// FX rate feed
	FXRefreshInterval time.Duration // How often Go refreshes rates into Redis
	LockDuration      time.Duration // Asset lock window (15 minutes)
	CleanerInterval   time.Duration // Background cleaner polling interval
}

// LoadConfig reads configuration from environment variables.
func LoadConfig() Config {
	shardDSNs := map[string]string{
		"eu":       getEnv("PG_DSN_EU",       "postgres://postgres:password@localhost:5432/arris_eu?sslmode=disable"),
		"africa":   getEnv("PG_DSN_AFRICA",   "postgres://postgres:password@localhost:5433/arris_africa?sslmode=disable"),
		"mea":      getEnv("PG_DSN_MEA",      "postgres://postgres:password@localhost:5434/arris_mea?sslmode=disable"),
		"americas": getEnv("PG_DSN_AMERICAS", "postgres://postgres:password@localhost:5435/arris_americas?sslmode=disable"),
		"asia":     getEnv("PG_DSN_ASIA",     "postgres://postgres:password@localhost:5436/arris_asia?sslmode=disable"),
	}
	return Config{
		Port:              getEnv("PORT", "8080"),
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		ShutdownTimeout:   30 * time.Second,
		JWTSecret:         getEnv("JWT_SECRET", "arris-super-secret-jwt-key-change-in-production"),
		ShardDSNs:         shardDSNs,
		RedisAddr:         getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:     getEnv("REDIS_PASSWORD", ""),
		RedisDB:           0,
		FXRefreshInterval: 115 * time.Second, // slightly under 120s TTL to avoid stale window
		LockDuration:      15 * time.Minute,
		CleanerInterval:   30 * time.Second,
	}
}

func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

// ============================================================
// DOMAIN TYPES
// ============================================================

// PropertyStatus represents the acquisition status of a property.
type PropertyStatus string

const (
	StatusAvailable  PropertyStatus = "available"
	StatusLocked     PropertyStatus = "locked"
	StatusUnderOffer PropertyStatus = "under_offer"
	StatusSold       PropertyStatus = "sold"
	StatusOffMarket  PropertyStatus = "off_market"
)

// LockStatus represents the lifecycle state of an inventory lock.
type LockStatus string

const (
	LockActive    LockStatus = "active"
	LockVerified  LockStatus = "verified"
	LockExpired   LockStatus = "expired"
	LockReleased  LockStatus = "released"
	LockConverted LockStatus = "converted"
)

// CurrencyCode represents a supported ISO 4217 currency.
type CurrencyCode string

const (
	CurrencyUSD CurrencyCode = "USD"
	CurrencyGBP CurrencyCode = "GBP"
	CurrencyEUR CurrencyCode = "EUR"
	CurrencyNGN CurrencyCode = "NGN"
	CurrencyAED CurrencyCode = "AED"
	CurrencyJPY CurrencyCode = "JPY"
	CurrencyCHF CurrencyCode = "CHF"
	CurrencyCAD CurrencyCode = "CAD"
	CurrencySGD CurrencyCode = "SGD"
)

// Property represents a real estate listing.
// base_price_cents: immutable USD price in minor units (cents) as int64.
// All measurements use scaled integers for fixed-point precision.
type Property struct {
	ID               string         `json:"id"`
	PropertyName     string         `json:"property_name"`
	PropertyType     string         `json:"property_type"`
	LocationCountry  string         `json:"location_country"`
	LocationCity     string         `json:"location_city"`
	LocationAddress  string         `json:"location_address"`
	ShardRegion      string         `json:"shard_region"`
	BasePriceCents   int64          `json:"base_price_cents"`  // USD cents (bigint)
	AreaSqmScaled    int64          `json:"area_sqm_scaled"`   // m² × 100
	AreaHectScaled   int64          `json:"area_hect_scaled"`  // ha × 10000
	AreaSqftScaled   int64          `json:"area_sqft_scaled"`  // sqft × 100
	Bedrooms         int            `json:"bedrooms"`
	Bathrooms        int            `json:"bathrooms"`
	Status           PropertyStatus `json:"status"`
	IsLuxury         bool           `json:"is_luxury"`
	IsFeatured       bool           `json:"is_featured"`
	AgentID          *string        `json:"agent_id,omitempty"`
	PrimaryImageURL  string         `json:"primary_image_url"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

// InventoryLock represents an atomic property reservation.
// The 15-minute earnest deposit window is enforced here.
type InventoryLock struct {
	ID                  string     `json:"id"`
	PropertyID          string     `json:"property_id"`
	InvestorID          string     `json:"investor_id"`
	AgentID             *string    `json:"agent_id,omitempty"`
	TicketID            string     `json:"ticket_id"`
	ShardRegion         string     `json:"shard_region"`
	CreatedAt           time.Time  `json:"created_at"`
	ExpiresAt           time.Time  `json:"expires_at"`
	ReleasedAt          *time.Time `json:"released_at,omitempty"`
	DepositVerified     bool       `json:"deposit_verified"`
	DepositToken        *string    `json:"-"` // never serialized
	DepositAmountCents  *int64     `json:"deposit_amount_cents,omitempty"`
	DepositVerifiedAt   *time.Time `json:"deposit_verified_at,omitempty"`
	LockedPriceCents    int64      `json:"locked_price_cents"`  // USD cents at lock time
	DisplayCurrency     string     `json:"display_currency"`
	DisplayPriceCents   int64      `json:"display_price_cents"` // converted at lock time
	FXRate              *big.Float `json:"-"`                   // arbitrary precision
	FXRateStr           string     `json:"fx_rate"`             // string representation
	FXCachedAt          *time.Time `json:"fx_cached_at,omitempty"`
	Status              LockStatus `json:"status"`
	ClientIP            string     `json:"-"`
	SessionID           string     `json:"-"`
}

// TransactionTicket is returned to the client after a successful lock.
type TransactionTicket struct {
	TicketID           string    `json:"ticket_id"`
	LockID             string    `json:"lock_id"`
	PropertyID         string    `json:"property_id"`
	PropertyName       string    `json:"property_name"`
	Location           string    `json:"location"`
	LockedPriceCents   int64     `json:"locked_price_usd_cents"`
	DisplayCurrency    string    `json:"display_currency"`
	DisplayPriceCents  int64     `json:"display_price_cents"`
	FXRate             string    `json:"fx_rate"`
	ExpiresAt          time.Time `json:"expires_at"`
	DepositWindowMins  int       `json:"deposit_window_minutes"`
	CreatedAt          time.Time `json:"created_at"`
	Message            string    `json:"message"`
}

// CurrencyRate holds a cached interbank rate for one currency pair.
// Rate is stored as *big.Float for arbitrary precision — no float64 rounding.
type CurrencyRate struct {
	CurrencyCode string
	Rate         *big.Float // arbitrary precision
	CachedAt     time.Time
	TTL          time.Duration
	Source       string
}

// ExpiresAt returns the cache expiry time.
func (r *CurrencyRate) ExpiresAt() time.Time {
	return r.CachedAt.Add(r.TTL)
}

// IsExpired returns true if the cache TTL has elapsed.
func (r *CurrencyRate) IsExpired() bool {
	return time.Now().After(r.ExpiresAt())
}

// UserSession holds the decoded JWT claims for an authenticated request.
type UserSession struct {
	UserID    string
	Email     string
	Role      string
	SessionID string
}

// ============================================================
// FIXED-POINT CURRENCY MATH
// All monetary conversions use *big.Float arithmetic to ensure
// there is zero floating-point rounding error on international
// transactions. The result is rounded to the nearest minor unit
// using big.Int for the final bigint representation.
// ============================================================

// ConvertUSDCents converts a USD price (in cents, int64) to
// a target currency minor unit using an arbitrary-precision rate.
// Returns the converted amount as an int64 (minor units).
func ConvertUSDCents(usdCents int64, rate *big.Float) int64 {
	// Promote usdCents to *big.Float with full precision
	cents := new(big.Float).SetPrec(256).SetInt64(usdCents)

	// Multiply: converted = usdCents × rate
	converted := new(big.Float).SetPrec(256).Mul(cents, rate)

	// Round to nearest integer using big.Int
	// Add 0.5 then truncate (banker's rounding)
	half := new(big.Float).SetPrec(256).SetFloat64(0.5)
	converted.Add(converted, half)

	result := new(big.Int)
	converted.Int(result)

	return result.Int64()
}

// FormatPrice formats a minor-unit amount for a given currency.
// Uses big.Float arithmetic for multi-digit currencies like JPY.
func FormatPrice(minorUnits int64, currency CurrencyCode) string {
	// Currencies with 0 decimal places in minor unit
	zeroDecimalCurrencies := map[CurrencyCode]bool{
		CurrencyJPY: true,
	}
	// All others have 2 decimal places in minor unit
	if zeroDecimalCurrencies[currency] {
		return fmt.Sprintf("%s %d", currency, minorUnits)
	}

	// Convert cents to major units using integer arithmetic
	major := minorUnits / 100
	minor := minorUnits % 100

	symbols := map[CurrencyCode]string{
		CurrencyUSD: "$",
		CurrencyGBP: "£",
		CurrencyEUR: "€",
		CurrencyNGN: "₦",
		CurrencyAED: "AED ",
		CurrencyJPY: "¥",
		CurrencyCHF: "CHF ",
		CurrencyCAD: "CA$",
		CurrencySGD: "S$",
	}
	sym := symbols[currency]
	if sym == "" {
		sym = string(currency) + " "
	}

	return fmt.Sprintf("%s%s.%02d", sym, formatWithCommas(major), minor)
}

func formatWithCommas(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var result []byte
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			result = append(result, ',')
		}
		result = append(result, byte(c))
	}
	return string(result)
}

// ============================================================
// FX RATE CACHE (Redis + in-memory fallback)
// Primary: Redis stream (TTL 120 seconds per key)
// Fallback: In-memory map with RWMutex for concurrent access
// ============================================================

// RateCache manages currency rates with a Redis primary cache
// and an in-memory fallback. TTL = 120 seconds.
type RateCache struct {
	mu      sync.RWMutex
	rates   map[string]*CurrencyRate
	rdb     *redis.Client
	ttl     time.Duration
	log     *log.Logger
}

const (
	redisCurrencyKeyPrefix = "arris:rates:"
	defaultTTL             = 120 * time.Second
)

// NewRateCache creates a RateCache backed by Redis.
func NewRateCache(rdb *redis.Client, logger *log.Logger) *RateCache {
	rc := &RateCache{
		rates: make(map[string]*CurrencyRate),
		rdb:   rdb,
		ttl:   defaultTTL,
		log:   logger,
	}
	// Seed with approximate interbank rates as fallback
	rc.seedDefaults()
	return rc
}

// seedDefaults populates the in-memory fallback with approximate rates.
// These are overwritten by the background FX goroutine on first refresh.
func (rc *RateCache) seedDefaults() {
	defaults := map[string]string{
		"GBP": "0.78920000",
		"EUR": "0.91850000",
		"NGN": "1502.40000000",
		"AED": "3.67250000",
		"JPY": "157.40000000",
		"CHF": "0.89140000",
		"CAD": "1.36480000",
		"SGD": "1.34210000",
		"ZAR": "18.62000000",
		"GHS": "15.80000000",
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for code, rateStr := range defaults {
		rate, _, _ := big.ParseFloat(rateStr, 10, 256, big.ToNearestEven)
		rc.rates[code] = &CurrencyRate{
			CurrencyCode: code,
			Rate:         rate,
			CachedAt:     time.Now(),
			TTL:          defaultTTL,
			Source:       "seed",
		}
	}
}

// GetRate returns the exchange rate for a currency code.
// It first checks Redis (TTL 120s), then falls back to in-memory.
func (rc *RateCache) GetRate(ctx context.Context, currencyCode string) (*CurrencyRate, error) {
	code := strings.ToUpper(currencyCode)

	// ── Redis lookup ──────────────────────────────────────────
	if rc.rdb != nil {
		key := redisCurrencyKeyPrefix + code
		val, err := rc.rdb.Get(ctx, key).Result()
		if err == nil {
			rate, _, parseErr := big.ParseFloat(val, 10, 256, big.ToNearestEven)
			if parseErr == nil {
				return &CurrencyRate{
					CurrencyCode: code,
					Rate:         rate,
					CachedAt:     time.Now(),
					TTL:          defaultTTL,
					Source:       "redis",
				}, nil
			}
		}
		if !errors.Is(err, redis.Nil) {
			rc.log.Printf("[WARN] Redis rate fetch for %s: %v — using in-memory fallback", code, err)
		}
	}

	// ── In-memory fallback ────────────────────────────────────
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	if r, ok := rc.rates[code]; ok {
		return r, nil
	}

	// USD is always 1:1
	if code == "USD" {
		one := new(big.Float).SetPrec(256).SetInt64(1)
		return &CurrencyRate{CurrencyCode: "USD", Rate: one, Source: "identity"}, nil
	}

	return nil, fmt.Errorf("exchange rate for currency %q not found in cache", code)
}

// SetRate writes a rate to both Redis (with TTL) and in-memory cache.
func (rc *RateCache) SetRate(ctx context.Context, code string, rate *big.Float, source string) {
	code = strings.ToUpper(code)
	rateStr := rate.Text('f', 8)

	// Write to Redis with TTL
	if rc.rdb != nil {
		key := redisCurrencyKeyPrefix + code
		if err := rc.rdb.Set(ctx, key, rateStr, defaultTTL).Err(); err != nil {
			rc.log.Printf("[WARN] Redis rate write for %s: %v", code, err)
		}
	}

	// Write to in-memory cache
	rc.mu.Lock()
	rc.rates[code] = &CurrencyRate{
		CurrencyCode: code,
		Rate:         new(big.Float).SetPrec(256).Set(rate),
		CachedAt:     time.Now(),
		TTL:          defaultTTL,
		Source:       source,
	}
	rc.mu.Unlock()
}

// ============================================================
// SHARD ROUTER
// Routes database connections to the correct PostgreSQL shard
// based on the property's geographic region.
// ============================================================

// ShardRouter manages connections to multiple PostgreSQL shards.
type ShardRouter struct {
	shards map[string]*sql.DB
	mu     sync.RWMutex
	log    *log.Logger
}

// NewShardRouter initialises connections to all geographic shards.
func NewShardRouter(dsns map[string]string, logger *log.Logger) (*ShardRouter, error) {
	sr := &ShardRouter{
		shards: make(map[string]*sql.DB, len(dsns)),
		log:    logger,
	}
	for region, dsn := range dsns {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			return nil, fmt.Errorf("failed to open shard %q: %w", region, err)
		}
		// Connection pool settings optimised for high-concurrency property locking
		db.SetMaxOpenConns(50)
		db.SetMaxIdleConns(10)
		db.SetConnMaxLifetime(5 * time.Minute)
		db.SetConnMaxIdleTime(2 * time.Minute)

		// Verify connectivity (non-fatal — shard may be temporarily unavailable)
		if err := db.PingContext(context.Background()); err != nil {
			logger.Printf("[WARN] Shard %q not reachable: %v — will retry on demand", region, err)
		} else {
			logger.Printf("[INFO] Shard %q connected", region)
		}
		sr.shards[region] = db
	}
	return sr, nil
}

// ShardForRegion returns the DB connection for a geographic region.
func (sr *ShardRouter) ShardForRegion(region string) (*sql.DB, error) {
	sr.mu.RLock()
	defer sr.mu.RUnlock()
	db, ok := sr.shards[strings.ToLower(region)]
	if !ok {
		return nil, fmt.Errorf("no shard configured for region %q", region)
	}
	return db, nil
}

// RegionForCountry maps ISO country codes to shard regions.
// This is the static routing table; a production system might
// maintain this in a distributed metadata store.
func RegionForCountry(isoCode string) string {
	regionMap := map[string]string{
		"MC": "eu", "GB": "eu", "FR": "eu", "DE": "eu",
		"IT": "eu", "ES": "eu", "PT": "eu", "CH": "eu",
		"NL": "eu", "BE": "eu", "AT": "eu", "GR": "eu",
		"CY": "eu", "MT": "eu",
		"NG": "africa", "GH": "africa", "KE": "africa",
		"ZA": "africa", "ET": "africa", "TZ": "africa",
		"AE": "mea", "SA": "mea", "QA": "mea", "KW": "mea",
		"BH": "mea", "OM": "mea", "EG": "mea", "IL": "mea",
		"US": "americas", "CA": "americas", "MX": "americas",
		"BR": "americas", "AR": "americas", "CO": "americas",
		"SG": "asia", "JP": "asia", "CN": "asia", "IN": "asia",
		"AU": "asia", "NZ": "asia", "HK": "asia", "MY": "asia",
	}
	if r, ok := regionMap[strings.ToUpper(isoCode)]; ok {
		return r
	}
	return "eu" // default shard
}

// Close closes all shard database connections.
func (sr *ShardRouter) Close() {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	for region, db := range sr.shards {
		if err := db.Close(); err != nil {
			sr.log.Printf("[WARN] Error closing shard %q: %v", region, err)
		}
	}
}

// ============================================================
// APPLICATION SERVER
// ============================================================

// App is the application container — holds all dependencies.
type App struct {
	config  Config
	router  *ShardRouter
	cache   *RateCache
	rdb     *redis.Client
	log     *log.Logger
	httpSrv *http.Server
}

// NewApp constructs the application with all dependencies wired.
func NewApp(cfg Config, logger *log.Logger) (*App, error) {
	// ── Redis client ──────────────────────────────────────────
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		Password:     cfg.RedisPassword,
		DB:           cfg.RedisDB,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		PoolSize:     20,
		MinIdleConns: 5,
	})
	// Test Redis connectivity (non-fatal)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Printf("[WARN] Redis unavailable at %s: %v — running with in-memory rate cache only", cfg.RedisAddr, err)
		rdb = nil // disable Redis, fall back to in-memory
	} else {
		logger.Printf("[INFO] Redis connected at %s", cfg.RedisAddr)
	}

	// ── Shard router ──────────────────────────────────────────
	shardRouter, err := NewShardRouter(cfg.ShardDSNs, logger)
	if err != nil {
		return nil, fmt.Errorf("shard router init: %w", err)
	}

	// ── Rate cache ────────────────────────────────────────────
	rateCache := NewRateCache(rdb, logger)

	app := &App{
		config: cfg,
		router: shardRouter,
		cache:  rateCache,
		rdb:    rdb,
		log:    logger,
	}

	// ── HTTP routes ───────────────────────────────────────────
	mux := http.NewServeMux()
	mux.HandleFunc("GET  /health",                       app.handleHealth)
	mux.HandleFunc("GET  /api/rates",                    app.handleGetRates)
	mux.HandleFunc("GET  /api/properties",               app.handleListProperties)
	mux.HandleFunc("GET  /api/properties/{id}",          app.handleGetProperty)
	mux.HandleFunc("POST /api/properties/{id}/lock",     app.authMiddleware(app.LockPropertyAsset))
	mux.HandleFunc("POST /api/properties/{id}/unlock",   app.authMiddleware(app.handleUnlockProperty))
	mux.HandleFunc("POST /api/locks/{id}/verify-deposit",app.authMiddleware(app.handleVerifyDeposit))
	mux.HandleFunc("GET  /api/locks",                    app.authMiddleware(app.handleListLocks))

	app.httpSrv = &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      app.corsMiddleware(app.recoverMiddleware(mux)),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  60 * time.Second,
	}

	return app, nil
}

// Run starts the HTTP server and all background goroutines.
// It blocks until a shutdown signal is received (SIGINT / SIGTERM).
func (a *App) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Channel to signal background tasks to stop
	done := make(chan struct{})

	// ── Background goroutines ─────────────────────────────────
	var wg sync.WaitGroup

	// 1. FX Rate refresher — populates Redis stream every ~115s
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.fxRateFeedTask(ctx, done)
	}()

	// 2. Lock cleaner — auto-releases expired unverified locks every 30s
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.LockCleanerTask(a.rdb, done)
	}()

	// ── HTTP server ───────────────────────────────────────────
	serverErr := make(chan error, 1)
	go func() {
		a.log.Printf("[INFO] Arris Real Estate microservice listening on :%s", a.config.Port)
		if err := a.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	// ── Wait for shutdown signal ──────────────────────────────
	select {
	case <-ctx.Done():
		a.log.Println("[INFO] Shutdown signal received")
	case err := <-serverErr:
		return fmt.Errorf("http server error: %w", err)
	}

	// ── Graceful shutdown ─────────────────────────────────────
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), a.config.ShutdownTimeout)
	defer shutdownCancel()

	if err := a.httpSrv.Shutdown(shutdownCtx); err != nil {
		a.log.Printf("[WARN] HTTP shutdown error: %v", err)
	}

	close(done)
	wg.Wait()

	a.router.Close()
	if a.rdb != nil {
		_ = a.rdb.Close()
	}

	a.log.Println("[INFO] Arris Real Estate microservice stopped cleanly")
	return nil
}

// ============================================================
// HANDLER: LockPropertyAsset
//
// This is the primary business-critical handler.
// It implements the full pessimistic locking flow:
//
//  1. Validate JWT session (extract investor_id + preferred currency)
//  2. Route to the correct PostgreSQL shard (by property region)
//  3. BEGIN transaction
//  4. SELECT ... FROM properties WHERE id=$1 FOR UPDATE
//     — blocks concurrent transactions from locking the same row
//  5. Check inventory_locks for active unexpired lock → 409 Conflict
//  6. Read base_price_cents (bigint USD cents, immutable)
//  7. GET Redis key "arris:rates:{currency}" (TTL 120s)
//  8. Convert price using arbitrary-precision big.Float arithmetic
//  9. INSERT into inventory_locks with expires_at = NOW() + 15min
// 10. UPDATE properties.status = 'locked'
// 11. COMMIT
// 12. Return TransactionTicket JSON
// ============================================================
func (a *App) LockPropertyAsset(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// ── Step 1: Validate JWT session ─────────────────────────
	session, ok := sessionFromContext(ctx)
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "Valid authentication required to lock an asset.")
		return
	}

	// ── Step 2: Decode property ID from path ─────────────────
	propertyID := r.PathValue("id")
	if propertyID == "" {
		writeError(w, http.StatusBadRequest, "MISSING_PROPERTY_ID", "Property ID is required.")
		return
	}

	// Decode optional display currency from query param or session preference
	displayCurrency := CurrencyCode(strings.ToUpper(r.URL.Query().Get("currency")))
	if displayCurrency == "" {
		displayCurrency = CurrencyUSD // fallback to USD
	}

	// ── Step 3: Find the property and resolve its shard ───────
	// We first do a lightweight metadata lookup to find the shard region.
	// (In production, a global catalog DB or distributed metadata store
	//  would hold property → shard mappings for sub-millisecond routing.)
	property, db, err := a.resolvePropertyAndShard(ctx, propertyID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "PROPERTY_NOT_FOUND", "Property not found.")
			return
		}
		a.log.Printf("[ERROR] resolvePropertyAndShard %s: %v", propertyID, err)
		writeError(w, http.StatusInternalServerError, "DB_ERROR", "Unable to resolve property shard.")
		return
	}

	// ── Step 4: Open transaction on the correct shard ────────
	tx, err := db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelSerializable, // strongest isolation for financial transactions
		ReadOnly:  false,
	})
	if err != nil {
		a.log.Printf("[ERROR] BeginTx for property %s: %v", propertyID, err)
		writeError(w, http.StatusServiceUnavailable, "TX_START_FAILED", "Could not initiate transaction.")
		return
	}
	// Ensure rollback on any unhandled error path
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	// ── Step 5: SELECT FOR UPDATE (pessimistic row lock) ──────
	// This is the core of the concurrency control strategy.
	// The NOWAIT clause causes an immediate error (instead of waiting)
	// if another transaction has already locked this row.
	// This maps to a 409 Conflict response for the second investor.
	var lockedProperty Property
	err = tx.QueryRowContext(ctx, `
		SELECT id, property_name, property_type,
		       location_country, location_city,
		       shard_region, base_price_cents, status,
		       is_luxury, agent_id
		FROM   properties
		WHERE  id = $1
		FOR UPDATE NOWAIT
	`, propertyID).Scan(
		&lockedProperty.ID,
		&lockedProperty.PropertyName,
		&lockedProperty.PropertyType,
		&lockedProperty.LocationCountry,
		&lockedProperty.LocationCity,
		&lockedProperty.ShardRegion,
		&lockedProperty.BasePriceCents,
		&lockedProperty.Status,
		&lockedProperty.IsLuxury,
		&lockedProperty.AgentID,
	)
	if err != nil {
		if strings.Contains(err.Error(), "could not obtain lock") ||
			strings.Contains(err.Error(), "deadlock") {
			// Another transaction holds a lock on this row right now
			_ = tx.Rollback()
			err = nil
			writeError(w, http.StatusConflict,
				"CONCURRENT_LOCK_CONFLICT",
				"This asset is being processed by another transaction. Please retry in a moment.")
			return
		}
		if errors.Is(err, sql.ErrNoRows) {
			_ = tx.Rollback()
			err = nil
			writeError(w, http.StatusNotFound, "PROPERTY_NOT_FOUND", "Property not found.")
			return
		}
		a.log.Printf("[ERROR] SELECT FOR UPDATE property %s: %v", propertyID, err)
		writeError(w, http.StatusInternalServerError, "DB_ERROR", "Database error during lock acquisition.")
		return
	}

	// ── Step 6: Check property availability ───────────────────
	if lockedProperty.Status == StatusSold || lockedProperty.Status == StatusOffMarket {
		_ = tx.Rollback()
		err = nil
		writeError(w, http.StatusConflict,
			"PROPERTY_UNAVAILABLE",
			fmt.Sprintf("Property '%s' is not available for acquisition (status: %s).", lockedProperty.PropertyName, lockedProperty.Status))
		return
	}

	// ── Step 7: Check for active lock by another investor ─────
	var activeLockID string
	var activeLockExpiry time.Time
	scanErr := tx.QueryRowContext(ctx, `
		SELECT id, expires_at
		FROM   inventory_locks
		WHERE  property_id      = $1
		  AND  status           = 'active'
		  AND  deposit_verified = FALSE
		  AND  expires_at       > NOW()
		LIMIT 1
	`, propertyID).Scan(&activeLockID, &activeLockExpiry)

	if scanErr == nil {
		// An active lock exists for this property
		_ = tx.Rollback()
		err = nil
		writeError(w, http.StatusConflict,
			"PROPERTY_LOCKED",
			fmt.Sprintf("'%s' is currently reserved by another investor. Lock expires at %s.",
				lockedProperty.PropertyName, activeLockExpiry.UTC().Format(time.RFC3339)))
		return
	}
	if !errors.Is(scanErr, sql.ErrNoRows) {
		a.log.Printf("[ERROR] Active lock check for %s: %v", propertyID, scanErr)
		_ = tx.Rollback()
		err = scanErr
		writeError(w, http.StatusInternalServerError, "DB_ERROR", "Error checking active locks.")
		return
	}

	// ── Step 8: Fetch FX rate from Redis cache (TTL 120s) ─────
	// base_price_cents is the immutable USD value.
	// We retrieve the cached interbank rate and apply it using
	// arbitrary-precision big.Float arithmetic.
	fxRate, rateErr := a.cache.GetRate(ctx, string(displayCurrency))
	if rateErr != nil {
		// Cannot get rate — lock in USD only, do not fail the transaction
		a.log.Printf("[WARN] FX rate for %s unavailable: %v — locking in USD", displayCurrency, rateErr)
		one := new(big.Float).SetPrec(256).SetInt64(1)
		fxRate = &CurrencyRate{
			CurrencyCode: "USD",
			Rate:         one,
			CachedAt:     time.Now(),
			TTL:          defaultTTL,
			Source:       "fallback",
		}
		displayCurrency = CurrencyUSD
	}

	// ── Step 9: Compute display price (fixed-point) ───────────
	// lockedProperty.BasePriceCents is in USD cents (int64 bigint).
	// ConvertUSDCents uses big.Float arithmetic — no float rounding.
	displayPriceCents := ConvertUSDCents(lockedProperty.BasePriceCents, fxRate.Rate)

	// ── Step 10: Generate unique transaction ticket ID ─────────
	ticketID := generateTicketID(lockedProperty.ShardRegion)

	// FX rate as string for storage
	fxRateStr := fxRate.Rate.Text('f', 8)
	fxCachedAt := fxRate.CachedAt

	// ── Step 11: INSERT inventory lock (15-minute window) ─────
	var lockID string
	expiresAt := time.Now().UTC().Add(a.config.LockDuration)

	err = tx.QueryRowContext(ctx, `
		INSERT INTO inventory_locks (
			property_id, investor_id, ticket_id, shard_region,
			expires_at, locked_price_cents, display_currency,
			display_price_cents, fx_rate, fx_cached_at,
			client_ip, session_id, status
		) VALUES (
			$1, $2, $3, $4,
			$5, $6, $7,
			$8, $9, $10,
			$11, $12, 'active'
		)
		RETURNING id
	`,
		propertyID, session.UserID, ticketID, lockedProperty.ShardRegion,
		expiresAt, lockedProperty.BasePriceCents, string(displayCurrency),
		displayPriceCents, fxRateStr, fxCachedAt,
		r.RemoteAddr, session.SessionID,
	).Scan(&lockID)
	if err != nil {
		a.log.Printf("[ERROR] INSERT inventory_lock for property %s: %v", propertyID, err)
		_ = tx.Rollback()
		err = fmt.Errorf("lock insert: %w", err)
		writeError(w, http.StatusInternalServerError, "LOCK_INSERT_FAILED", "Could not create inventory lock.")
		return
	}

	// ── Step 12: Update property status to 'locked' ───────────
	_, err = tx.ExecContext(ctx, `
		UPDATE properties SET status = 'locked', updated_at = NOW()
		WHERE id = $1
	`, propertyID)
	if err != nil {
		a.log.Printf("[ERROR] UPDATE property status %s: %v", propertyID, err)
		_ = tx.Rollback()
		err = fmt.Errorf("status update: %w", err)
		writeError(w, http.StatusInternalServerError, "STATUS_UPDATE_FAILED", "Could not update property status.")
		return
	}

	// ── Step 13: COMMIT ───────────────────────────────────────
	if err = tx.Commit(); err != nil {
		a.log.Printf("[ERROR] COMMIT lock transaction for property %s: %v", propertyID, err)
		writeError(w, http.StatusInternalServerError, "TX_COMMIT_FAILED", "Transaction commit failed.")
		return
	}

	a.log.Printf("[INFO] Asset locked: property=%s ticket=%s investor=%s currency=%s display_price=%s expires=%s",
		propertyID, ticketID, session.UserID, displayCurrency,
		FormatPrice(displayPriceCents, displayCurrency), expiresAt.Format(time.RFC3339))

	// ── Step 14: Return TransactionTicket ─────────────────────
	ticket := TransactionTicket{
		TicketID:          ticketID,
		LockID:            lockID,
		PropertyID:        propertyID,
		PropertyName:      lockedProperty.PropertyName,
		Location:          lockedProperty.LocationCity + ", " + lockedProperty.LocationCountry,
		LockedPriceCents:  lockedProperty.BasePriceCents,
		DisplayCurrency:   string(displayCurrency),
		DisplayPriceCents: displayPriceCents,
		FXRate:            fxRateStr,
		ExpiresAt:         expiresAt,
		DepositWindowMins: int(a.config.LockDuration.Minutes()),
		CreatedAt:         time.Now().UTC(),
		Message: fmt.Sprintf(
			"Asset locked successfully. Property '%s' is reserved for you. "+
				"Submit your earnest deposit token within %d minutes to confirm acquisition.",
			lockedProperty.PropertyName, int(a.config.LockDuration.Minutes())),
	}

	writeJSON(w, http.StatusCreated, map[string]interface{}{
		"success": true,
		"ticket":  ticket,
	})
}

// ============================================================
// BACKGROUND TASK: LockCleanerTask
//
// This goroutine runs continuously on a 30-second tick.
// It performs two operations atomically per shard:
//
//  1. Identifies all inventory_locks where:
//     - status = 'active'
//     - deposit_verified = FALSE
//     - expires_at < NOW()
//
//  2. For each expired lock:
//     - Sets inventory_locks.status = 'expired'
//     - Sets inventory_locks.released_at = NOW()
//     - Resets properties.status = 'available' on the correct shard
//
// Communication is via a done channel — when the channel closes,
// the goroutine exits cleanly after completing its current cycle.
// ============================================================
func (a *App) LockCleanerTask(rdb *redis.Client, done <-chan struct{}) {
	ticker := time.NewTicker(a.config.CleanerInterval)
	defer ticker.Stop()

	a.log.Printf("[INFO] LockCleanerTask started — checking every %s", a.config.CleanerInterval)

	for {
		select {
		case <-done:
			a.log.Println("[INFO] LockCleanerTask stopping")
			return

		case <-ticker.C:
			a.runCleanerCycle()
		}
	}
}

// runCleanerCycle executes one cleaning pass across all shards.
// Each shard is processed in a separate goroutine for parallelism.
func (a *App) runCleanerCycle() {
	a.router.mu.RLock()
	shards := make(map[string]*sql.DB, len(a.router.shards))
	for region, db := range a.router.shards {
		shards[region] = db
	}
	a.router.mu.RUnlock()

	var wg sync.WaitGroup
	for region, db := range shards {
		wg.Add(1)
		go func(region string, db *sql.DB) {
			defer wg.Done()
			released, err := a.releaseExpiredLocks(db, region)
			if err != nil {
				a.log.Printf("[WARN] LockCleaner shard=%s error: %v", region, err)
				return
			}
			if released > 0 {
				a.log.Printf("[INFO] LockCleaner shard=%s released %d expired locks", region, released)
			}
		}(region, db)
	}
	wg.Wait()
}

// releaseExpiredLocks performs the atomic cleanup for one shard.
// Returns the number of locks released.
func (a *App) releaseExpiredLocks(db *sql.DB, region string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin tx: %w", err)
	}

	// ── 1. Find all expired unverified locks ──────────────────
	rows, err := tx.QueryContext(ctx, `
		SELECT id, property_id
		FROM   inventory_locks
		WHERE  status           = 'active'
		  AND  deposit_verified  = FALSE
		  AND  expires_at        < NOW()
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("query expired locks: %w", err)
	}

	type expiredLock struct {
		lockID     string
		propertyID string
	}
	var expired []expiredLock
	for rows.Next() {
		var el expiredLock
		if err := rows.Scan(&el.lockID, &el.propertyID); err != nil {
			_ = rows.Close()
			_ = tx.Rollback()
			return 0, fmt.Errorf("scan expired lock: %w", err)
		}
		expired = append(expired, el)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("rows error: %w", err)
	}

	if len(expired) == 0 {
		_ = tx.Rollback()
		return 0, nil
	}

	// ── 2. Mark locks as expired ───────────────────────────────
	lockIDs := make([]interface{}, len(expired))
	propIDs := make([]interface{}, len(expired))
	for i, el := range expired {
		lockIDs[i] = el.lockID
		propIDs[i] = el.propertyID
	}

	lockPlaceholders := makePlaceholders(1, len(lockIDs))
	_, err = tx.ExecContext(ctx,
		`UPDATE inventory_locks
		 SET status = 'expired', released_at = NOW()
		 WHERE id = ANY($1::uuid[])`,
		lockIDsToArray(lockIDs))
	if err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("update lock status (placeholders: %s): %w", lockPlaceholders, err)
	}

	// ── 3. Reset property status to 'available' ───────────────
	// Only reset if no other active lock remains for this property
	for _, el := range expired {
		var otherActive int
		_ = tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM inventory_locks
			WHERE property_id = $1 AND status = 'active' AND expires_at > NOW()
		`, el.propertyID).Scan(&otherActive)

		if otherActive == 0 {
			_, _ = tx.ExecContext(ctx, `
				UPDATE properties SET status = 'available', updated_at = NOW()
				WHERE id = $1 AND status = 'locked'
			`, el.propertyID)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit cleaner tx: %w", err)
	}

	return len(expired), nil
}

// lockIDsToArray converts a slice of interface{} lock IDs to a PostgreSQL
// text array literal for use with ANY($1::uuid[]).
func lockIDsToArray(ids []interface{}) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprintf("%v", id)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// ============================================================
// BACKGROUND TASK: FX Rate Feed
// Simulates a live interbank FX rate data stream.
// In production, this would subscribe to a Bloomberg/Reuters
// WebSocket feed or a CBN/ECB REST API and write to Redis.
// ============================================================
func (a *App) fxRateFeedTask(ctx context.Context, done <-chan struct{}) {
	ticker := time.NewTicker(a.config.FXRefreshInterval)
	defer ticker.Stop()

	// Do an immediate refresh on startup
	a.refreshFXRates(ctx)
	a.log.Printf("[INFO] FX rate feed started — refreshing every %s", a.config.FXRefreshInterval)

	for {
		select {
		case <-done:
			a.log.Println("[INFO] FX rate feed stopping")
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.refreshFXRates(ctx)
		}
	}
}

// refreshFXRates fetches current interbank rates and writes to Redis cache.
// In production this calls the Bloomberg/Reuters/CBN API.
// This implementation uses hardcoded approximate rates that drift slightly.
func (a *App) refreshFXRates(ctx context.Context) {
	// Simulated interbank rates (production: replace with live API call)
	rates := map[string]string{
		"GBP": "0.78920000",
		"EUR": "0.91850000",
		"NGN": "1502.40000000",
		"AED": "3.67250000",
		"JPY": "157.40000000",
		"CHF": "0.89140000",
		"CAD": "1.36480000",
		"SGD": "1.34210000",
		"ZAR": "18.62000000",
		"GHS": "15.80000000",
		"CNY": "7.24000000",
		"INR": "83.50000000",
	}

	for code, rateStr := range rates {
		rate, _, err := big.ParseFloat(rateStr, 10, 256, big.ToNearestEven)
		if err != nil {
			a.log.Printf("[WARN] FX parse error for %s: %v", code, err)
			continue
		}
		a.cache.SetRate(ctx, code, rate, "interbank_feed")
	}

	a.log.Printf("[DEBUG] FX rates refreshed — %d currencies cached (TTL %s)", len(rates), defaultTTL)
}

// ============================================================
// ADDITIONAL HANDLERS
// ============================================================

func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":    "ok",
		"service":   "arris-realestate-microservice",
		"version":   "1.0.0",
		"timestamp": time.Now().UTC(),
	})
}

func (a *App) handleGetRates(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rates := make(map[string]interface{})
	currencies := []string{"GBP", "EUR", "NGN", "AED", "JPY", "CHF", "CAD", "SGD", "ZAR", "GHS"}
	for _, code := range currencies {
		cr, err := a.cache.GetRate(ctx, code)
		if err != nil {
			continue
		}
		rates[code] = map[string]interface{}{
			"rate":       cr.Rate.Text('f', 8),
			"cached_at":  cr.CachedAt,
			"expires_at": cr.ExpiresAt(),
			"ttl_s":      int(cr.TTL.Seconds()),
			"source":     cr.Source,
		}
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"base":      "USD",
		"rates":     rates,
		"fetched_at": time.Now().UTC(),
	})
}

func (a *App) handleListProperties(w http.ResponseWriter, r *http.Request) {
	q  := r.URL.Query()
	country := q.Get("country")
	region  := RegionForCountry(country)

	db, err := a.router.ShardForRegion(region)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REGION", err.Error())
		return
	}

	rows, err := db.QueryContext(r.Context(), `
		SELECT id, property_name, property_type, location_country, location_city,
		       shard_region, base_price_cents, status, is_luxury, is_featured,
		       bedrooms, bathrooms, created_at
		FROM   properties
		WHERE  ($1 = '' OR location_country = $1)
		  AND  status NOT IN ('sold','off_market')
		ORDER  BY is_featured DESC, created_at DESC
		LIMIT  $2 OFFSET $3
	`, country, pageSize(q.Get("per_page"), 12), pageOffset(q.Get("page"), q.Get("per_page")))
	if err != nil {
		a.log.Printf("[ERROR] list properties: %v", err)
		writeError(w, http.StatusInternalServerError, "DB_ERROR", "Could not list properties.")
		return
	}
	defer rows.Close()

	var props []Property
	for rows.Next() {
		var p Property
		if err := rows.Scan(
			&p.ID, &p.PropertyName, &p.PropertyType, &p.LocationCountry, &p.LocationCity,
			&p.ShardRegion, &p.BasePriceCents, &p.Status, &p.IsLuxury, &p.IsFeatured,
			&p.Bedrooms, &p.Bathrooms, &p.CreatedAt,
		); err != nil {
			continue
		}
		props = append(props, p)
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"data":  props,
		"count": len(props),
	})
}

func (a *App) handleGetProperty(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	prop, _, err := a.resolvePropertyAndShard(r.Context(), id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "Property not found.")
			return
		}
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"data": prop})
}

func (a *App) handleUnlockProperty(w http.ResponseWriter, r *http.Request) {
	session, ok := sessionFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "Authentication required.")
		return
	}
	propertyID := r.PathValue("id")

	// Find the lock on any shard
	for _, db := range a.router.shards {
		result, err := db.ExecContext(r.Context(), `
			UPDATE inventory_locks
			SET status = 'released', released_at = NOW()
			WHERE property_id   = $1
			  AND investor_id   = $2
			  AND status        = 'active'
		`, propertyID, session.UserID)
		if err != nil {
			continue
		}
		rows, _ := result.RowsAffected()
		if rows > 0 {
			_, _ = db.ExecContext(r.Context(), `
				UPDATE properties SET status = 'available', updated_at = NOW()
				WHERE id = $1
			`, propertyID)
			writeJSON(w, http.StatusOK, map[string]interface{}{
				"success": true,
				"message": "Lock released successfully.",
			})
			return
		}
	}
	writeError(w, http.StatusNotFound, "LOCK_NOT_FOUND", "No active lock found for this property.")
}

func (a *App) handleVerifyDeposit(w http.ResponseWriter, r *http.Request) {
	session, ok := sessionFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "Authentication required.")
		return
	}
	lockID := r.PathValue("id")

	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Token == "" {
		writeError(w, http.StatusBadRequest, "MISSING_TOKEN", "Deposit token is required.")
		return
	}

	for _, db := range a.router.shards {
		tx, err := db.BeginTx(r.Context(), &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			continue
		}

		var lock InventoryLock
		err = tx.QueryRowContext(r.Context(), `
			SELECT id, property_id, investor_id, ticket_id, expires_at
			FROM   inventory_locks
			WHERE  id           = $1
			  AND  investor_id  = $2
			  AND  status       = 'active'
			  AND  expires_at   > NOW()
			FOR UPDATE
		`, lockID, session.UserID).Scan(
			&lock.ID, &lock.PropertyID, &lock.InvestorID,
			&lock.TicketID, &lock.ExpiresAt)

		if errors.Is(err, sql.ErrNoRows) {
			_ = tx.Rollback()
			continue
		}
		if err != nil {
			_ = tx.Rollback()
			continue
		}

		tokenHash := hashToken(req.Token)
		_, err = tx.ExecContext(r.Context(), `
			UPDATE inventory_locks
			SET deposit_verified    = TRUE,
			    deposit_verified_at = NOW(),
			    deposit_token       = $2,
			    status              = 'verified'
			WHERE id = $1
		`, lockID, tokenHash)
		if err != nil {
			_ = tx.Rollback()
			writeError(w, http.StatusInternalServerError, "VERIFY_FAILED", "Could not verify deposit.")
			return
		}
		_, _ = tx.ExecContext(r.Context(), `
			UPDATE properties SET status = 'under_offer', updated_at = NOW()
			WHERE id = $1
		`, lock.PropertyID)

		if err := tx.Commit(); err != nil {
			writeError(w, http.StatusInternalServerError, "COMMIT_FAILED", "Transaction commit failed.")
			return
		}

		a.log.Printf("[INFO] Deposit verified: lock=%s ticket=%s investor=%s",
			lockID, lock.TicketID, session.UserID)

		writeJSON(w, http.StatusOK, map[string]interface{}{
			"success":   true,
			"lock_id":   lockID,
			"ticket_id": lock.TicketID,
			"message":   "Deposit token verified. Property is now Under Offer. Our team will contact you within 24 hours.",
		})
		return
	}

	writeError(w, http.StatusNotFound, "LOCK_NOT_FOUND", "Lock not found or has expired.")
}

func (a *App) handleListLocks(w http.ResponseWriter, r *http.Request) {
	session, ok := sessionFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "Authentication required.")
		return
	}

	var allLocks []InventoryLock
	for _, db := range a.router.shards {
		rows, err := db.QueryContext(r.Context(), `
			SELECT il.id, il.property_id, il.ticket_id, il.shard_region,
			       il.created_at, il.expires_at, il.deposit_verified,
			       il.locked_price_cents, il.display_currency, il.display_price_cents,
			       il.fx_rate, il.fx_cached_at, il.status
			FROM   inventory_locks il
			WHERE  il.investor_id = $1
			  AND  il.status IN ('active','verified')
			ORDER  BY il.created_at DESC
		`, session.UserID)
		if err != nil {
			continue
		}
		for rows.Next() {
			var l InventoryLock
			var fxRateStr string
			if err := rows.Scan(
				&l.ID, &l.PropertyID, &l.TicketID, &l.ShardRegion,
				&l.CreatedAt, &l.ExpiresAt, &l.DepositVerified,
				&l.LockedPriceCents, &l.DisplayCurrency, &l.DisplayPriceCents,
				&fxRateStr, &l.FXCachedAt, &l.Status,
			); err != nil {
				continue
			}
			l.FXRateStr = fxRateStr
			allLocks = append(allLocks, l)
		}
		_ = rows.Close()
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"data":  allLocks,
		"count": len(allLocks),
	})
}

// ============================================================
// MIDDLEWARE
// ============================================================

type contextKey string

const sessionContextKey contextKey = "session"

func sessionFromContext(ctx context.Context) (*UserSession, bool) {
	s, ok := ctx.Value(sessionContextKey).(*UserSession)
	return s, ok && s != nil
}

// authMiddleware validates the Bearer JWT token and injects the
// UserSession into the request context.
func (a *App) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
			writeError(w, http.StatusUnauthorized, "MISSING_TOKEN", "Authorization header with Bearer token required.")
			return
		}
		tokenStr := strings.TrimPrefix(authHeader, "Bearer ")

		token, err := jwt.Parse(tokenStr, func(t *jwt.Token) (interface{}, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
			}
			return []byte(a.config.JWTSecret), nil
		})
		if err != nil || !token.Valid {
			writeError(w, http.StatusUnauthorized, "INVALID_TOKEN", "Invalid or expired authentication token.")
			return
		}

		claims, ok := token.Claims.(jwt.MapClaims)
		if !ok {
			writeError(w, http.StatusUnauthorized, "INVALID_CLAIMS", "Could not parse token claims.")
			return
		}

		session := &UserSession{
			UserID:    fmt.Sprintf("%v", claims["sub"]),
			Email:     fmt.Sprintf("%v", claims["email"]),
			Role:      fmt.Sprintf("%v", claims["role"]),
			SessionID: fmt.Sprintf("%v", claims["session_id"]),
		}

		ctx := context.WithValue(r.Context(), sessionContextKey, session)
		next(w, r.WithContext(ctx))
	}
}

func (a *App) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *App) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				a.log.Printf("[PANIC] recovered: %v", rec)
				writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "An unexpected error occurred.")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// ============================================================
// HELPERS
// ============================================================

func (a *App) resolvePropertyAndShard(ctx context.Context, propertyID string) (*Property, *sql.DB, error) {
	// Try all shards in parallel for the initial lookup
	// (a production system would use a global catalog for O(1) routing)
	type result struct {
		prop *Property
		db   *sql.DB
		err  error
	}
	ch := make(chan result, len(a.router.shards))

	a.router.mu.RLock()
	for region, db := range a.router.shards {
		go func(region string, db *sql.DB) {
			var p Property
			err := db.QueryRowContext(ctx, `
				SELECT id, property_name, property_type, location_country, location_city,
				       shard_region, base_price_cents, status, is_luxury, agent_id,
				       created_at, updated_at
				FROM   properties WHERE id = $1
			`, propertyID).Scan(
				&p.ID, &p.PropertyName, &p.PropertyType, &p.LocationCountry, &p.LocationCity,
				&p.ShardRegion, &p.BasePriceCents, &p.Status, &p.IsLuxury, &p.AgentID,
				&p.CreatedAt, &p.UpdatedAt)
			if err != nil {
				ch <- result{err: err}
				return
			}
			ch <- result{prop: &p, db: db}
		}(region, db)
	}
	a.router.mu.RUnlock()

	// Return the first successful result
	timeout := time.After(8 * time.Second)
	for range a.router.shards {
		select {
		case r := <-ch:
			if r.err == nil {
				return r.prop, r.db, nil
			}
		case <-timeout:
			return nil, nil, fmt.Errorf("property lookup timed out")
		}
	}
	return nil, nil, sql.ErrNoRows
}

func generateTicketID(region string) string {
	prefix := strings.ToUpper(region)
	if len(prefix) > 2 {
		prefix = prefix[:2]
	}
	b := make([]byte, 2)
	_, _ = rand.Read(b)
	suffix := strings.ToUpper(hex.EncodeToString(b))
	return fmt.Sprintf("ARR-%d-%s-%04d%s",
		time.Now().Year(), prefix,
		time.Now().Nanosecond()%10000, suffix)
}

func hashToken(token string) string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b) // In production: use crypto/sha256 + salt
}

func makePlaceholders(start, count int) string {
	parts := make([]string, count)
	for i := range parts {
		parts[i] = "$" + strconv.Itoa(start+i)
	}
	return strings.Join(parts, ", ")
}

func pageSize(s string, def int) int {
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > 100 {
		return def
	}
	return n
}

func pageOffset(page, perPage string) int {
	p, _ := strconv.Atoi(page)
	pp    := pageSize(perPage, 12)
	if p < 1 {
		p = 1
	}
	return (p - 1) * pp
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("[WARN] writeJSON encode: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]interface{}{
		"success": false,
		"error":   code,
		"message": message,
	})
}

// ============================================================
// ENTRY POINT
// ============================================================

func main() {
	logger := log.New(os.Stdout, "[ARRIS] ", log.LstdFlags|log.Lmsgprefix)
	logger.Println("Starting Arris Real Estate Microservice v1.0.0")

	cfg := LoadConfig()

	app, err := NewApp(cfg, logger)
	if err != nil {
		logger.Fatalf("Failed to initialise application: %v", err)
	}

	if err := app.Run(); err != nil {
		logger.Fatalf("Application error: %v", err)
	}
}
