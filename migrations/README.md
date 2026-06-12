# Arris Real Estate — Database Migrations

Run these in order in your Supabase SQL Editor (or PostgreSQL 15+).

| File | Purpose |
|------|---------|
| `001_initial_schema.sql` | Core tables: profiles, properties, agents, currency_rates, inventory_locks, kyc_records |
| `002_rls_policies.sql` | Row Level Security policies for all tables |
| `003_functions_and_rpc.sql` | PL/pgSQL functions: lock_property_asset, verify_deposit_token, release_expired_locks |

## Architecture Notes

### Pessimistic Locking
The `lock_property_asset` function uses `SELECT ... FOR UPDATE NOWAIT` to
atomically reserve a property row. If a concurrent transaction holds the lock,
it immediately returns a `CONCURRENT_LOCK_CONFLICT` error (HTTP 409).

### Sharding Strategy
Properties are partitioned by `shard_region`:
- `eu` — Monaco, UK, France, Germany, Switzerland, Cyprus, Portugal
- `africa` — Nigeria, Ghana, Kenya, South Africa, Tanzania
- `mea` — UAE, Saudi Arabia, Qatar, Kuwait, Egypt
- `americas` — USA, Canada, Brazil, Mexico, Colombia
- `asia` — Singapore, Japan, China, India, Australia, Hong Kong

Each shard is an independent PostgreSQL instance with full ACID guarantees.

### Currency Rates
All prices are stored in USD cents (`bigint`). The `currency_rates` table is
populated by the Go background FX goroutine (every ~115s). Redis caches each
rate with a 120s TTL key: `arris:rates:{CURRENCY_CODE}`.

### Lock Expiry
The Go `LockCleanerTask` goroutine runs every 30s and releases all locks where:
```sql
status = 'active' AND deposit_verified = FALSE AND expires_at < NOW()
```

## Supabase Setup
**Project URL:** `https://qydvotkwjgmpitbtfhfd.supabase.co`
**Anon Key:** stored in `js/supabase.js`

1. Open the [Supabase SQL Editor](https://supabase.com/dashboard/project/qydvotkwjgmpitbtfhfd/sql/new)
2. Run migrations 001 → 003 in order
3. Create the `kyc-documents` storage bucket (private) in [Storage](https://supabase.com/dashboard/project/qydvotkwjgmpitbtfhfd/storage/buckets)
4. Deploy to Vercel: `vercel deploy`
