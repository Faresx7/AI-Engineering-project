# Database Schema & Data Dictionary Reference (`saas_chatbot`)

> Last synced with code on 2026-12-30.
> This file is auto-maintained from the ORM, migration, and constants. Do not edit by hand without re-checking the code.

## Table of Contents

1. [Conventions](#conventions)
2. [Enums & Constants](#enums--constants)
3. [Table: plans](#table-plans)
4. [Table: addons](#table-addons)
5. [Table: users](#table-users)
6. [Table: billing_transactions](#table-billing-transactions)
7. [Table: channels](#table-channels)
8. [Table: files](#table-files)
9. [Table: conversations](#table-conversations)
10. [Table: orders](#table-orders)
11. [Foreign Keys & Deletion Rules](#foreign-keys--deletion-rules)
12. [Discrepancies Found](#discrepancies-found)

## Conventions

- **Sources of truth:** `src/db/tables/*.py` (ORM), `alembic/versions/b18003e465c9_initial_schema.py` (initial migration), `alembic/versions/f4b2d9c7a1e3_rename_columns_with_table_prefix.py` (column-prefix rename migration), `src/rag/constants.py` (enums and limits).
- **Primary keys:** every table uses a UUID primary-key column (🔑 `plan_id`, `addon_id`, `user_id`, `billing_transaction_id`, `channel_id`, `file_id`, `conversation_id`, `order_id`).
- **UUID defaults:** ORM default `uuid.uuid4` (Python) and DB server default `gen_random_uuid()`.
- **Column naming:** every column is prefixed with its table's singular name (e.g. `plans.plan_price`, `addons.addon_price`, `users.user_plan_id`, `billing_transactions.billing_transaction_amount`).
- **Timestamps:** `<table>_created_at` and `<table>_updated_at` (e.g. `plan_created_at`, `billing_transaction_created_at`) exist in all 8 tables as `TIMESTAMPTZ NOT NULL DEFAULT now()` (ORM `server_default=func.now()`; the updated timestamp also has ORM `onupdate=func.now()`).
- **Timezone rule:** always pass timezone-aware UTC datetimes (`datetime.now(timezone.utc)`); never pass naive datetimes.
- **Constraint names:** CHECK names below are the exact migration names (`ck_<table>_<name>` via `src/db/base.py` naming convention). Column renames preserve all existing constraint and index names.
- **Stored enum values:** DB columns are `String`/`ARRAY(Text)` columns with CHECK constraints; import values from `src/rag/constants.py` (`StrEnum` members) instead of hardcoding raw strings.
- **Multi-tenant isolation:** composite FKs use `conversations.(conversation_user_id, conversation_channel_id)` → `channels.(channel_user_id, channel_id)` and `orders.(order_user_id, order_conversation_id)` → `conversations.(conversation_user_id, conversation_id)`, not `(id, user_id)`.
- **PostgreSQL extensions:** `CITEXT` is required before creating tables (`CREATE EXTENSION IF NOT EXISTS citext`).
- **No DB default for timestamps in Python:** only `server_default=func.now()` exists; do not rely on a client-side timestamp default.

## Enums & Constants

- **Source:** `src/rag/constants.py`.

### `PlanCode`

- `FREE = "free"`
- `TEST = "test"`
- ⚠️ `plans.plan_code` DB CHECK only enforces slug format (`^[a-z0-9]+(_[a-z0-9]+)*$`), not membership in `PlanCode`.

### `ChannelPlatform`

- `WHATSAPP = "whatsapp"`
- `INSTAGRAM = "instagram"`
- `MESSENGER = "messenger"`
- ❌ No `tiktok` value.

### `FeatureCode`

- `ORDER_TRACKING = "order_tracking"`

### `IngestionStatuses`

- `PENDING = "PENDING"`
- `PROCESSING = "PROCESSING"`
- `INDEXED = "INDEXED"`
- `FAILED = "FAILED"`
- ⚠️ Values are uppercase.

### `ActiveIngestionStatus`

- `PENDING = "PENDING"`
- `PROCESSING = "PROCESSING"`

### `OrderStatus`

- `PENDING = "pending"`
- `CONFIRMED = "confirmed"`
- `SHIPPED = "shipped"`
- `DELIVERED = "delivered"`
- `CANCELLED = "cancelled"`

### `ConversationStatus`

- `BOT = "bot"`
- `HANDOVER = "handover"`
- `CLOSED = "closed"`
- ⚠️ No `bot_active` or `human_handover` values.

### `AddoneTypes`

- `TOKENS = "tokens"`
- `ACCOUNT = "account"`
- `CHANNEL = "channel"`
- `FEATURE = "feature"`
- ⚠️ `account` is singular; no `files` type.

### `TransactionType`

- `PLAN_SUBSCRIPTION = "plan_subscription"`
- `PLAN_RENEWAL = "plan_renewal"`
- `PLAN_UPGRADE = "plan_upgrade"`
- `ADDON_PURCHASE = "addon_purchase"`
- ⚠️ No `refund` value.

### `TransactionStatus`

- `PENDING = "pending"`
- `SUCCEEDED = "succeeded"`
- `FAILED = "failed"`
- `REFUNDED = "refunded"`

### Derived tuples and limits

- `FREE_TIER_CODES = ("free", "test")`
- `ALLOWED_CHANNELS = ("whatsapp", "instagram", "messenger")`
- `ALLOWED_FEATURES = ("order_tracking",)`
- `INGESTION_STATUSES = ("PENDING", "PROCESSING", "INDEXED", "FAILED")`
- `ACTIVE_INGESTION_STATUSES = ("PENDING", "PROCESSING")`
- `ORDER_STATUSES = ("pending", "confirmed", "shipped", "delivered", "cancelled")`
- `ACTIVE_ORDER_STATUSES = ("pending", "confirmed", "shipped")`
- `CONVERSATION_STATUSES = ("bot", "handover", "closed")`
- `ADDON_TYPES = ("tokens", "account", "channel", "feature")`
- `TRANSACTION_TYPES = ("plan_subscription", "plan_renewal", "plan_upgrade", "addon_purchase")`
- `TRANSACTION_STATUSES = ("pending", "succeeded", "failed", "refunded")`
- `MAX_ORDER_ITEMS = 100`
- `PERSONA_PROMPT_LENGTH = 1000`

### Constants note

- `billing_transactions.billing_transaction_payment_provider` has **no** enum or constant in `src/rag/constants.py`; DB CHECK only enforces `^[a-z0-9_]+$`.

## Table: plans

- **Purpose:** Base subscription tiers, quotas, allowed channels, and bundled features (ORM: `src.db.tables.plans.Plan`).
- **Primary key:** 🔑 `plan_id` (`pk_plans`).
- **Main FK:** `users.user_plan_id` → `plans.plan_id` (`ON DELETE RESTRICT`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `plan_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_plans` | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `plan_code` | `String(50)` | No | — | 🧬 `uq_plans_plan_code`; CHECK `ck_plans_plan_code_slug_format`: `plan_code ~ '^[a-z0-9]+(_[a-z0-9]+)*$'` | `"free"`, `"pro"` | `"Pro"` (uppercase fails regex), `"free-plan"` (hyphen fails regex), duplicate `"free"` (fails unique) |
| `plan_name` | `String(40)` | No | — | CHECK `ck_plans_plan_name_not_empty`: `plan_name ~ '\S'` | `"Pro Plan"` | `""` or `"   "` (no non-whitespace char) |
| `plan_price` | `Numeric(11,3)` | No | 📌 `Decimal("0.000")` (ORM) / `0.000` (DB) | CHECK `ck_plans_plan_price_non_negative`: `plan_price >= 0`; CHECK `ck_plans_plan_price_matches_tier`: `(plan_code IN ('free', 'test')) = (plan_price = 0)` | `Decimal("0.00")` with `plan_code="free"`; `Decimal("499.00")` with `plan_code="pro"` | `Decimal("100.00")` with `"free"` (fails tier check); `Decimal("0.00")` with `"pro"` (fails tier check); `Decimal("-1.00")` (fails non-negative) |
| `plan_currency` | `String(3)` | No | 📌 `"EGP"` (ORM) / `'EGP'` (DB) | CHECK `ck_plans_plan_currency_iso_format`: `plan_currency ~ '^[A-Z]{3}$'` | `"EGP"`, `"USD"` | `"egp"`, `"LE"`, `"USDD"` |
| `plan_max_tokens` | `BigInteger` | No | — | CHECK `ck_plans_plan_max_tokens_positive`: `plan_max_tokens > 0` | `100000` | `0`, `-500` |
| `plan_max_files` | `Integer` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_plans_plan_max_files_non_negative`: `plan_max_files >= 0` | `0`, `3` | `-1` |
| `plan_max_accounts` | `Integer` | No | 📌 `1` (ORM) / `1` (DB) | CHECK `ck_plans_plan_max_accounts_at_least_one`: `plan_max_accounts >= 1` | `1`, `3` | `0` |
| `plan_channels` | `ARRAY(Text)` | No | — | CHECK `ck_plans_plan_channels_valid_non_empty`: `array_position(plan_channels, NULL::text) IS NULL AND plan_channels <@ ARRAY['whatsapp', 'instagram', 'messenger']::text[] AND cardinality(plan_channels) >= 1` | `["whatsapp", "instagram"]` | `[]` (empty), `["telegram"]` (not allowed), `[None]` (NULL element), `["tiktok"]` (not allowed) |
| `plan_features` | `ARRAY(Text)` | No | 📌 `list` (ORM) / `ARRAY[]::text[]` (DB) | CHECK `ck_plans_plan_features_allowed_values`: `array_position(plan_features, NULL::text) IS NULL AND plan_features <@ ARRAY['order_tracking']::text[]` | `[]`, `["order_tracking"]` | `["analytics"]`, `[None]` |
| `plan_is_active` | `Boolean` | No | 📌 `True` (ORM) / `true` (DB) | — | `True`, `False` | `None` 🚫 |
| `plan_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `plan_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_plans` (`plan_id`).
- 🧬 Unique: `uq_plans_plan_code` (`plan_code`).
- CHECKs: `ck_plans_plan_code_slug_format`, `ck_plans_plan_name_not_empty`, `ck_plans_plan_price_non_negative`, `ck_plans_plan_price_matches_tier`, `ck_plans_plan_currency_iso_format`, `ck_plans_plan_max_tokens_positive`, `ck_plans_plan_max_files_non_negative`, `ck_plans_plan_max_accounts_at_least_one`, `ck_plans_plan_channels_valid_non_empty`, `ck_plans_plan_features_allowed_values`.
- Index: `ix_plans_active_price` on `(plan_price)` WHERE `plan_is_active = true`.
- Deletion: `users.user_plan_id` uses `ON DELETE RESTRICT`; a referenced plan cannot be deleted.

## Table: addons

- **Purpose:** Purchasable monthly add-ons for tokens, account slots, channel unlocks, and feature unlocks (ORM: `src.db.tables.addones.Addon`).
- **Primary key:** 🔑 `addon_id` (`pk_addons`).
- **Main FK:** `billing_transactions.billing_transaction_addon_id` → `addons.addon_id` (`ON DELETE RESTRICT`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `addon_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_addons` | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `addon_code` | `String(50)` | No | — | 🧬 `uq_addons_addon_code`; CHECK `ck_addons_addon_code_slug_format`: `addon_code ~ '^[a-z0-9]+(_[a-z0-9]+)*$'` | `"tokens_100k"`, `"channel_instagram"` | `"Tokens-100K"` (uppercase/hyphen fails regex), duplicate `"tokens_100k"` (fails unique) |
| `addon_name` | `String(100)` | No | — | CHECK `ck_addons_addon_name_not_empty`: `addon_name ~ '\S'` | `"+500K Extra Tokens"` | `""`, `"   "` |
| `addon_type` | `String(20)` | No | — | CHECK `ck_addons_addon_type_valid`: `addon_type IN ('tokens', 'account', 'channel', 'feature')`; CHECK `ck_addons_addon_type_payload_consistent` (cross-column) | `"tokens"`, `"account"`, `"channel"`, `"feature"` | `"files"` (not allowed), `"accounts"` (plural not allowed), `"storage"` |
| `addon_price` | `Numeric(11,3)` | No | — | CHECK `ck_addons_addon_price_positive`: `addon_price > 0` | `Decimal("150.00")` | `Decimal("0.00")`, `Decimal("-10.00")` |
| `addon_currency` | `String(3)` | No | 📌 `"EGP"` (ORM) / `'EGP'` (DB) | CHECK `ck_addons_addon_currency_iso_format`: `addon_currency ~ '^[A-Z]{3}$'` | `"EGP"` | `"egp"`, `"LE"` |
| `addon_tokens_amount` | `BigInteger` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_addons_addon_tokens_amount_non_negative`: `addon_tokens_amount >= 0`; CHECK `ck_addons_addon_type_payload_consistent` | `500000` when `addon_type="tokens"`; `0` for other types | `-1`; `> 0` when `addon_type != "tokens"` |
| `addon_accounts_amount` | `Integer` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_addons_addon_accounts_amount_non_negative`: `addon_accounts_amount >= 0`; CHECK `ck_addons_addon_type_payload_consistent` | `2` when `addon_type="account"`; `0` for `"tokens"` / `"feature"` | `-1`; `0` when `addon_type="account"`; `> 0` when `addon_type="tokens"` or `"feature"` |
| `addon_channel_name` | `String(30)` | Yes | None | CHECK `ck_addons_addon_channel_name_allowed_values`: `addon_channel_name IS NULL OR addon_channel_name IN ('whatsapp', 'instagram', 'messenger')`; CHECK `ck_addons_addon_type_payload_consistent`; 🧬 partial unique index `uq_addons_active_channel_name` on `(addon_channel_name)` WHERE `addon_type = 'channel' AND addon_is_active = true` | `"instagram"` when `addon_type="channel"`; `None` for other types | `"tiktok"` (not allowed); `None` when `addon_type="channel"`; non-null when `addon_type != "channel"`; second active `"instagram"` channel add-on (fails unique) |
| `addon_feature_code` | `String(50)` | Yes | None | CHECK `ck_addons_addon_feature_code_allowed_values`: `addon_feature_code IS NULL OR addon_feature_code IN ('order_tracking')`; CHECK `ck_addons_addon_type_payload_consistent`; 🧬 partial unique index `uq_addons_active_feature_code` on `(addon_feature_code)` WHERE `addon_type = 'feature' AND addon_is_active = true` | `"order_tracking"` when `addon_type="feature"`; `None` for other types | `None` when `addon_type="feature"`; `"analytics"`; non-null when `addon_type != "feature"`; second active `"order_tracking"` add-on (fails unique) |
| `addon_is_active` | `Boolean` | No | 📌 `True` (ORM) / `true` (DB) | — | `True`, `False` | `None` 🚫 |
| `addon_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `addon_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_addons` (`addon_id`).
- 🧬 Unique: `uq_addons_addon_code` (`addon_code`).
- CHECK `ck_addons_addon_type_payload_consistent`: `(addon_type = 'tokens' AND addon_tokens_amount > 0 AND addon_accounts_amount = 0 AND addon_channel_name IS NULL AND addon_feature_code IS NULL) OR (addon_type = 'account' AND addon_tokens_amount = 0 AND addon_accounts_amount >= 1 AND addon_channel_name IS NULL AND addon_feature_code IS NULL) OR (addon_type = 'channel' AND addon_tokens_amount = 0 AND addon_accounts_amount >= 0 AND addon_channel_name IS NOT NULL AND addon_feature_code IS NULL) OR (addon_type = 'feature' AND addon_tokens_amount = 0 AND addon_accounts_amount = 0 AND addon_channel_name IS NULL AND addon_feature_code IS NOT NULL)`.
  - ✅ `tokens`: `addon_tokens_amount > 0`, `addon_accounts_amount = 0`, `addon_channel_name = None`, `addon_feature_code = None`.
  - ✅ `account`: `addon_accounts_amount >= 1`, `addon_tokens_amount = 0`, `addon_channel_name = None`, `addon_feature_code = None`.
  - ✅ `channel`: `addon_channel_name` non-null, `addon_tokens_amount = 0`, `addon_accounts_amount >= 0` (⚠️ any non-negative value allowed), `addon_feature_code = None`.
  - ✅ `feature`: `addon_feature_code` non-null, `addon_tokens_amount = 0`, `addon_accounts_amount = 0`, `addon_channel_name = None`.
- Other CHECKs: `ck_addons_addon_code_slug_format`, `ck_addons_addon_name_not_empty`, `ck_addons_addon_type_valid`, `ck_addons_addon_price_positive`, `ck_addons_addon_currency_iso_format`, `ck_addons_addon_tokens_amount_non_negative`, `ck_addons_addon_accounts_amount_non_negative`, `ck_addons_addon_channel_name_allowed_values`, `ck_addons_addon_feature_code_allowed_values`.
- Index: `ix_addons_active_catalog` on `(addon_type, addon_price)` WHERE `addon_is_active = true`.
- Partial unique indexes: `uq_addons_active_channel_name` on `(addon_channel_name)` WHERE `addon_type = 'channel' AND addon_is_active = true`; `uq_addons_active_feature_code` on `(addon_feature_code)` WHERE `addon_type = 'feature' AND addon_is_active = true`.
- Deletion: `billing_transactions.billing_transaction_addon_id` uses `ON DELETE RESTRICT`; a referenced add-on cannot be deleted.

## Table: users

- **Purpose:** Tenant accounts, credentials, active plan link, cycle usage, add-on entitlements, and lifetime billing total (ORM: `src.db.tables.users.User`).
- **Primary key:** 🔑 `user_id` (`pk_users`).
- **Main FK:** `user_plan_id` → `plans.plan_id` (`ON DELETE RESTRICT`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `user_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_users` | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `user_name` | `String(90)` | No | — | CHECK `ck_users_user_name_not_empty`: `user_name ~ '\S'` | `"Cairo Fashion Store"` | `""`, `"   "` |
| `user_email` | `CITEXT` | No | — | 🧬 `uq_users_user_email`; CHECK `ck_users_user_email_valid_format`: `length(user_email) <= 255 AND user_email ~* '^[^\s@]+@[^\s@]+\.[^\s@]+$'` | `"merchant@store.com"`, `"a@b.com"` | `"invalid-email"`, `"user@domain"`, `"User@Store.com"` when `"user@store.com"` exists (CITEXT unique), email longer than 255 chars |
| `user_pass_hash` | `String(255)` | No | — | CHECK `ck_users_pass_hash_not_empty`: `user_pass_hash ~ '\S'` | `"$argon2id$v=19$m=65536,t=3,p=4$..."` | `""`, `"   "` |
| `user_plan_id` | `UUID` | No | — | 🔗 FK `fk_users_plan_id_plans` → `plans.plan_id` (`ON DELETE RESTRICT`); INDEX `ix_users_plan_id` | Existing `plans.plan_id` UUID | `None` 🚫; random UUID not in `plans` (FK violation) |
| `user_persona_prompt` | `String(1000)` | Yes | None | CHECK `ck_users_persona_prompt_not_blank`: `user_persona_prompt IS NULL OR user_persona_prompt ~ '\S'` | `None`, `"Be warm and concise."` | `""`, `"   "` (blank string), text longer than 1000 chars |
| `user_tokens_used_current_cycle` | `BigInteger` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_users_user_tokens_used_non_negative`: `user_tokens_used_current_cycle >= 0` | `0`, `14250` | `-1` |
| `user_bonus_tokens` | `BigInteger` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_users_user_bonus_tokens_non_negative`: `user_bonus_tokens >= 0`; CHECK `ck_users_user_addons_require_expiration` | `0`, `500000` (with `user_plan_expires_at` set) | `-10`; `500000` with `user_plan_expires_at=None` (fails add-ons check) |
| `user_extra_accounts` | `Integer` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_users_user_extra_accounts_non_negative`: `user_extra_accounts >= 0`; CHECK `ck_users_user_addons_require_expiration` | `0`, `2` (with `user_plan_expires_at` set) | `-1`; `2` with `user_plan_expires_at=None` (fails add-ons check) |
| `user_extra_channels` | `ARRAY(Text)` | No | 📌 `list` (ORM) / `ARRAY[]::text[]` (DB) | CHECK `ck_users_user_extra_channels_allowed_values`: `array_position(user_extra_channels, NULL::text) IS NULL AND user_extra_channels <@ ARRAY['whatsapp', 'instagram', 'messenger']::text[]`; CHECK `ck_users_user_addons_require_expiration` | `[]`, `["whatsapp", "instagram"]` (with `user_plan_expires_at` set) | `["tiktok"]`, `["snapchat"]`, `[None]`; non-empty with `user_plan_expires_at=None` (fails add-ons check) |
| `user_extra_features` | `ARRAY(Text)` | No | 📌 `list` (ORM) / `ARRAY[]::text[]` (DB) | CHECK `ck_users_user_extra_features_allowed_values`: `array_position(user_extra_features, NULL::text) IS NULL AND user_extra_features <@ ARRAY['order_tracking']::text[]`; CHECK `ck_users_user_addons_require_expiration` | `[]`, `["order_tracking"]` (with `user_plan_expires_at` set) | `["unknown_feature"]`, `[None]`; non-empty with `user_plan_expires_at=None` (fails add-ons check) |
| `user_plan_expires_at` | `DateTime(timezone=True)` | Yes | None (no DB default) | CHECK `ck_users_user_addons_require_expiration`; INDEX `ix_users_expiring_subscriptions` (partial) | `None` (no add-ons active), `datetime(2027, 1, 1, tzinfo=timezone.utc)` | Naive `datetime`; `None` while any of `user_bonus_tokens`, `user_extra_accounts`, `user_extra_channels`, `user_extra_features` is active |
| `user_is_active` | `Boolean` | No | 📌 `True` (ORM) / `true` (DB) | — | `True`, `False` | `None` 🚫 |
| `user_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `user_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |
| `user_total_paid` | `Numeric(13,3)` | No | 📌 `Decimal("0.000")` (ORM) / `0.000` (DB) | CHECK `ck_users_total_paid_non_negative`: `user_total_paid >= 0` | `Decimal("0.00")`, `Decimal("499.00")` | `Decimal("-1.00")` |

**Table-level constraints:**

- 🔑 Primary key: `pk_users` (`user_id`).
- 🧬 Unique: `uq_users_user_email` (`user_email`, case-insensitive via `CITEXT`).
- CHECK `ck_users_user_addons_require_expiration`: `(user_bonus_tokens = 0 AND user_extra_accounts = 0 AND cardinality(user_extra_channels) = 0 AND cardinality(user_extra_features) = 0) OR user_plan_expires_at IS NOT NULL`.
- Other CHECKs: `ck_users_user_name_not_empty`, `ck_users_user_email_valid_format`, `ck_users_pass_hash_not_empty`, `ck_users_persona_prompt_not_blank`, `ck_users_total_paid_non_negative`, `ck_users_user_tokens_used_non_negative`, `ck_users_user_bonus_tokens_non_negative`, `ck_users_user_extra_accounts_non_negative`, `ck_users_user_extra_channels_allowed_values`, `ck_users_user_extra_features_allowed_values`.
- Indexes: `ix_users_plan_id` on `(user_plan_id)`; `ix_users_expiring_subscriptions` on `(user_plan_expires_at)` WHERE `user_plan_expires_at IS NOT NULL AND user_is_active = true`.
- Deletion behavior: user delete cascades to `channels` (`CASCADE`), `files` (`CASCADE`), and `conversations` (`CASCADE`); blocked by `orders` (`RESTRICT`) and `billing_transactions` (`RESTRICT`).

<a id="table-billing-transactions"></a>

## Table: billing_transactions

- **Purpose:** Append-only financial ledger for plan subscriptions, renewals, upgrades, and add-on purchases (ORM: `src.db.tables.billing_transactions.BillingTransaction`).
- **Primary key:** 🔑 `billing_transaction_id` (`pk_billing_transactions`).
- **Main FKs:** `billing_transaction_user_id` → `users.user_id`; `billing_transaction_plan_id` → `plans.plan_id`; `billing_transaction_addon_id` → `addons.addon_id` (all `ON DELETE RESTRICT`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `billing_transaction_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_billing_transactions` | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `billing_transaction_user_id` | `UUID` | No | — | 🔗 FK `fk_billing_transactions_user_id_users` → `users.user_id` (`ON DELETE RESTRICT`) | Existing `users.user_id` UUID | `None` 🚫; unknown UUID (FK violation) |
| `billing_transaction_type` | `String(30)` | No | — | CHECK `ck_billing_transactions_billing_transaction_type_valid`: `billing_transaction_type IN ('plan_subscription', 'plan_renewal', 'plan_upgrade', 'addon_purchase')`; CHECK `ck_billing_transactions_billing_transaction_target_consistent` | `"plan_subscription"`, `"addon_purchase"` | `"refund"` (not allowed), `"charge"`, `"plan-upgrade"` (hyphen not allowed) |
| `billing_transaction_plan_id` | `UUID` | Yes | None | 🔗 FK `fk_billing_transactions_plan_id_plans` → `plans.plan_id` (`ON DELETE RESTRICT`); CHECK `ck_billing_transactions_billing_transaction_target_consistent` | Existing `plans.plan_id` when `billing_transaction_type IN ('plan_subscription', 'plan_renewal', 'plan_upgrade')`; `None` when `billing_transaction_type = 'addon_purchase'` | Non-null when `billing_transaction_type = 'addon_purchase'`; `None` when `billing_transaction_type != 'addon_purchase'`; unknown UUID (FK violation) |
| `billing_transaction_addon_id` | `UUID` | Yes | None | 🔗 FK `fk_billing_transactions_addon_id_addons` → `addons.addon_id` (`ON DELETE RESTRICT`); CHECK `ck_billing_transactions_billing_transaction_target_consistent` | Existing `addons.addon_id` when `billing_transaction_type = 'addon_purchase'`; `None` otherwise | Non-null when `billing_transaction_type != 'addon_purchase'`; `None` when `billing_transaction_type = 'addon_purchase'`; unknown UUID (FK violation) |
| `billing_transaction_amount` | `Numeric(11,3)` | No | — | CHECK `ck_billing_transactions_billing_transaction_amount_non_negative`: `billing_transaction_amount >= 0` | `Decimal("499.00")`, `Decimal("0.00")` | `Decimal("-50.00")` |
| `billing_transaction_currency` | `String(3)` | No | 📌 `"EGP"` (ORM) / `'EGP'` (DB) | CHECK `ck_billing_transactions_billing_transaction_currency_iso_format`: `billing_transaction_currency ~ '^[A-Z]{3}$'` | `"EGP"`, `"USD"` | `"egp"`, `"LE"` |
| `billing_transaction_status` | `String(20)` | No | 📌 `"pending"` (ORM) / `'pending'` (DB) | CHECK `ck_billing_transactions_billing_transaction_status_valid`: `billing_transaction_status IN ('pending', 'succeeded', 'failed', 'refunded')` | `"pending"`, `"succeeded"` | `"paid"`, `"SUCCEEDED"` (uppercase) |
| `billing_transaction_payment_provider` | `String(30)` | No | — | CHECK `ck_billing_transactions_billing_transaction_provider_format`: `billing_transaction_payment_provider ~ '^[a-z0-9_]+$'` | `"paymob"`, `"stripe"`, `"fawry"`, `"manual"` | `"Paymob"` (uppercase fails regex), `"stripe-eg"` (hyphen fails regex), `""` |
| `billing_transaction_provider_event_id` | `String(255)` | Yes | None | CHECK `ck_billing_transactions_billing_transaction_provider_event_no_whitespace`: `billing_transaction_provider_event_id IS NULL OR billing_transaction_provider_event_id ~ '^\S+$'`; 🧬 partial unique index `uq_billing_transactions_provider_event` on `(billing_transaction_payment_provider, billing_transaction_provider_event_id)` WHERE `billing_transaction_provider_event_id IS NOT NULL` | `None`, `"paymob_txn_99887766"` | `""` (empty), `"evt 123"` (whitespace), duplicate `(billing_transaction_payment_provider, billing_transaction_provider_event_id)` pair |
| `billing_transaction_period_start` | `DateTime(timezone=True)` | Yes | None | CHECK `ck_billing_transactions_billing_transaction_period_valid`: `billing_transaction_period_start IS NULL OR billing_transaction_period_end IS NULL OR billing_transaction_period_end > billing_transaction_period_start` | `datetime(2026, 12, 1, tzinfo=timezone.utc)`, `None` | Naive `datetime`; `billing_transaction_period_start` after `billing_transaction_period_end` (when both set) |
| `billing_transaction_period_end` | `DateTime(timezone=True)` | Yes | None | CHECK `ck_billing_transactions_billing_transaction_period_valid`: `billing_transaction_period_start IS NULL OR billing_transaction_period_end IS NULL OR billing_transaction_period_end > billing_transaction_period_start` | `datetime(2027, 1, 1, tzinfo=timezone.utc)`, `None` | Naive `datetime`; equal to `billing_transaction_period_start` (must be strictly greater) |
| `billing_transaction_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `billing_transaction_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_billing_transactions` (`billing_transaction_id`).
- CHECK `ck_billing_transactions_billing_transaction_target_consistent`: `(billing_transaction_type = 'addon_purchase' AND billing_transaction_addon_id IS NOT NULL AND billing_transaction_plan_id IS NULL) OR (billing_transaction_type <> 'addon_purchase' AND billing_transaction_plan_id IS NOT NULL AND billing_transaction_addon_id IS NULL)`.
  - ✅ `addon_purchase`: `billing_transaction_addon_id` set, `billing_transaction_plan_id = None`.
  - ✅ `plan_subscription` / `plan_renewal` / `plan_upgrade`: `billing_transaction_plan_id` set, `billing_transaction_addon_id = None`.
  - ❌ Both set or both `None` for any transaction type.
- Other CHECKs: `ck_billing_transactions_billing_transaction_type_valid`, `ck_billing_transactions_billing_transaction_amount_non_negative`, `ck_billing_transactions_billing_transaction_currency_iso_format`, `ck_billing_transactions_billing_transaction_status_valid`, `ck_billing_transactions_billing_transaction_provider_format`, `ck_billing_transactions_billing_transaction_provider_event_no_whitespace`, `ck_billing_transactions_billing_transaction_period_valid`.
- Index: `ix_billing_transactions_user_id_created_at` on `(billing_transaction_user_id, billing_transaction_created_at)`.
- Partial unique index: `uq_billing_transactions_provider_event` on `(billing_transaction_payment_provider, billing_transaction_provider_event_id)` WHERE `billing_transaction_provider_event_id IS NOT NULL`.
- Deletion: all three FKs use `ON DELETE RESTRICT`; referenced users, plans, and add-ons cannot be deleted while transactions exist.

## Table: channels

- **Purpose:** Connected messaging accounts and encrypted access tokens for webhook routing (ORM: `src.db.tables.channels.Channel`).
- **Primary key:** 🔑 `channel_id` (`pk_channels`).
- **Main FK:** `channel_user_id` → `users.user_id` (`ON DELETE CASCADE`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `channel_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_channels`; 🧬 composite unique `uq_channels_user_id_channel_id` (`channel_user_id`, `channel_id`) | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `channel_user_id` | `UUID` | No | — | 🔗 FK `fk_channels_user_id_users` → `users.user_id` (`ON DELETE CASCADE`); INDEX `ix_channels_user_id`; 🧬 composite unique `uq_channels_user_id_channel_id` | Existing `users.user_id` UUID | `None` 🚫; unknown UUID (FK violation) |
| `channel_platform` | `String(30)` | No | — | CHECK `ck_channels_channel_platform_valid`: `channel_platform IN ('whatsapp', 'instagram', 'messenger')`; 🧬 composite unique `uq_channels_platform_external_account_id` (`channel_platform`, `channel_external_account_id`) | `"whatsapp"`, `"instagram"`, `"messenger"` | `"tiktok"` (not allowed), `"webchat"`, `"WHATSAPP"` (uppercase) |
| `channel_external_account_id` | `String(255)` | No | — | CHECK `ck_channels_external_account_id_no_whitespace`: `channel_external_account_id ~ '^\S+$'`; 🧬 composite unique `uq_channels_platform_external_account_id` (`channel_platform`, `channel_external_account_id`) | `"104928374655123"` | `""`, `"104 928"` (whitespace); same `(channel_platform, channel_external_account_id)` pair already connected |
| `channel_display_name` | `String(120)` | Yes | None | CHECK `ck_channels_display_name_not_blank`: `channel_display_name IS NULL OR channel_display_name ~ '\S'` | `None`, `"Main Store WhatsApp"` | `""`, `"   "` (blank string) |
| `channel_encrypted_access_token` | `Text` | No | — | CHECK `ck_channels_encrypted_access_token_not_empty`: `channel_encrypted_access_token ~ '\S'`; CHECK `ck_channels_encrypted_access_token_not_plaintext` (no plaintext token prefix; regex in table-level list) | `"gAAAAABl9x8Z_ciphertext..."` | `""`, `"   "` (empty/blank); `"EAABsbCS1iHgBO..."`, `"IGQ..."`, `"THQ..."` (plaintext prefix) |
| `channel_token_expires_at` | `DateTime(timezone=True)` | Yes | None | INDEX `ix_channels_expiring_tokens` (partial) | `datetime(2026, 12, 31, 23, 59, tzinfo=timezone.utc)`, `None` | Naive `datetime` |
| `channel_is_active` | `Boolean` | No | 📌 `True` (ORM) / `true` (DB) | — | `True`, `False` | `None` 🚫 |
| `channel_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `channel_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_channels` (`channel_id`).
- 🧬 Composite uniques: `uq_channels_platform_external_account_id` (`channel_platform`, `channel_external_account_id`); `uq_channels_user_id_channel_id` (`channel_user_id`, `channel_id`, target of the composite FK from `conversations`).
- CHECKs: `ck_channels_channel_platform_valid`, `ck_channels_external_account_id_no_whitespace`, `ck_channels_display_name_not_blank`, `ck_channels_encrypted_access_token_not_empty`, `ck_channels_encrypted_access_token_not_plaintext`.
- CHECK `ck_channels_encrypted_access_token_not_plaintext`: `channel_encrypted_access_token !~ '^\s*(EAA|IGQ|THQ)'`.
- ⚠️ The plaintext CHECK only rejects values starting with `EAA`, `IGQ`, or `THQ` after optional whitespace. It does **not** reject `"Bearer ..."` or `"act..."`.
- Indexes: `ix_channels_user_id` on `(channel_user_id)`; `ix_channels_expiring_tokens` on `(channel_token_expires_at)` WHERE `channel_token_expires_at IS NOT NULL AND channel_is_active = true`.
- Deletion behavior: user delete cascades to channels (`CASCADE`); channel delete cascades to its conversations (`fk_conversations_user_channel` uses `ON DELETE CASCADE`).

## Table: files

- **Purpose:** Uploaded knowledge-base document metadata, SHA-256 deduplication hash, and Celery ingestion state (ORM: `src.db.tables.files.File`).
- **Primary key:** 🔑 `file_id` (`pk_files`).
- **Main FK:** `file_user_id` → `users.user_id` (`ON DELETE CASCADE`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `file_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_files` | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `file_user_id` | `UUID` | No | — | 🔗 FK `fk_files_user_id_users` → `users.user_id` (`ON DELETE CASCADE`); 🧬 composite unique `uq_files_user_id_content_hash` (`file_user_id`, `file_content_hash`) | Existing `users.user_id` UUID | `None` 🚫; unknown UUID (FK violation) |
| `file_name` | `String(255)` | No | — | CHECK `ck_files_file_name_not_empty`: `file_name ~ '\S'`; CHECK `ck_files_file_name_no_path_separators`: `file_name !~ '[/\\]'` | `"summer_catalog_2026.pdf"`, `"price_list.pdf"` | `""`, `"   "` (blank); `"folder/report.pdf"` and `"folder\\report.pdf"` (path separators) |
| `file_size_byte` | `BigInteger` | No | — | CHECK `ck_files_file_size_byte_positive`: `file_size_byte > 0` | `245760`, `512000` | `0`, `-100` |
| `file_type` | `String(20)` | No | — | CHECK `ck_files_file_type_normalized`: `file_type ~ '^[a-z0-9]{1,20}$'` | `"pdf"`, `"docx"`, `"txt"`, `"csv"` | `".pdf"` (leading dot), `"PDF"` (uppercase), `"application/pdf"` (slash), `""` |
| `file_content_hash` | `String(64)` | No | — | CHECK `ck_files_content_hash_valid_sha256`: `file_content_hash ~ '^[0-9a-f]{64}$'`; 🧬 composite unique `uq_files_user_id_content_hash` (`file_user_id`, `file_content_hash`) | `"a3f5c1d7e9b24f6081c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4"` | `"A3F5..."` (uppercase hex), `"abc123"` (wrong length < 64), duplicate hash for the same `file_user_id` |
| `file_ingestion_status` | `String(20)` | No | 📌 `"PENDING"` (ORM) / `'PENDING'` (DB) | CHECK `ck_files_ingestion_status_valid`: `file_ingestion_status IN ('PENDING', 'PROCESSING', 'INDEXED', 'FAILED')`; state CHECKs (see table-level constraints) | `"PENDING"`, `"PROCESSING"`, `"INDEXED"`, `"FAILED"` | `"pending"` (lowercase), `"completed"` |
| `file_chunks_count` | `Integer` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_files_chunks_count_non_negative`: `file_chunks_count >= 0`; CHECK `ck_files_file_indexed_requires_chunks`: `file_ingestion_status <> 'INDEXED' OR file_chunks_count > 0`; CHECK `ck_files_file_pending_has_no_chunks`: `file_ingestion_status <> 'PENDING' OR file_chunks_count = 0` | `0` with `"PENDING"`; `42` with `"INDEXED"`; `0` or `5` with `"FAILED"`; `0` or `5` with `"PROCESSING"` | `-1`; `0` with `"INDEXED"`; `5` with `"PENDING"` |
| `file_error_message` | `Text` | Yes | None | CHECK `ck_files_file_error_message_matches_status`: `(file_ingestion_status = 'FAILED' AND file_error_message IS NOT NULL AND file_error_message ~ '\S') OR (file_ingestion_status <> 'FAILED' AND file_error_message IS NULL)` | `None` when status is not `"FAILED"`; `"PDF is password-protected"` when `"FAILED"` | `None` when `"FAILED"`; `"timeout"` when status is `"PENDING"` / `"PROCESSING"` / `"INDEXED"`; `""` or `"   "` when `"FAILED"` |
| `file_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `file_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_files` (`file_id`).
- 🧬 Composite unique: `uq_files_user_id_content_hash` (`file_user_id`, `file_content_hash`).
- CHECK `ck_files_file_indexed_requires_chunks`: `file_ingestion_status <> 'INDEXED' OR file_chunks_count > 0`.
- CHECK `ck_files_file_pending_has_no_chunks`: `file_ingestion_status <> 'PENDING' OR file_chunks_count = 0`.
- CHECK `ck_files_file_error_message_matches_status`: `(file_ingestion_status = 'FAILED' AND file_error_message IS NOT NULL AND file_error_message ~ '\S') OR (file_ingestion_status <> 'FAILED' AND file_error_message IS NULL)`.
  - `PENDING`: `file_chunks_count = 0`, `file_error_message = None`.
  - `PROCESSING`: `file_error_message = None`; `file_chunks_count >= 0` (⚠️ any non-negative value is allowed).
  - `INDEXED`: `file_chunks_count > 0`, `file_error_message = None`.
  - `FAILED`: `file_error_message` non-null and non-blank; `file_chunks_count >= 0` (⚠️ not required to be `0`).
- Other CHECKs: `ck_files_file_name_not_empty`, `ck_files_file_name_no_path_separators`, `ck_files_file_size_byte_positive`, `ck_files_file_type_normalized`, `ck_files_content_hash_valid_sha256`, `ck_files_ingestion_status_valid`, `ck_files_chunks_count_non_negative`.
- Indexes: `ix_files_user_id_created_at` on `(file_user_id, file_created_at)`; `ix_files_active_ingestion` on `(file_ingestion_status, file_updated_at)` WHERE `file_ingestion_status IN ('PENDING', 'PROCESSING')`.
- Deletion: user delete cascades to files (`ON DELETE CASCADE`); files have no child tables.

## Table: conversations

- **Purpose:** One chat thread per customer per channel, including bot/handover state and cumulative token count (ORM: `src.db.tables.conversations.Conversation`).
- **Primary key:** 🔑 `conversation_id` (`pk_conversations`).
- **Main FKs:** `conversation_user_id` → `users.user_id` (`ON DELETE CASCADE`); composite `(conversation_user_id, conversation_channel_id)` → `channels(channel_user_id, channel_id)` (`ON DELETE CASCADE`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `conversation_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_conversations`; 🧬 composite unique `uq_conversations_user_id_conversation_id` (`conversation_user_id`, `conversation_id`) | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `conversation_user_id` | `UUID` | No | — | 🔗 FK `fk_conversations_user_id_users` → `users.user_id` (`ON DELETE CASCADE`); 🔗 composite FK `fk_conversations_user_channel` (`conversation_user_id`, `conversation_channel_id`) → `channels` (`channel_user_id`, `channel_id`) (`ON DELETE CASCADE`); 🧬 composite unique `uq_conversations_user_id_conversation_id` | Existing `users.user_id` that owns the chosen channel | `None` 🚫; user UUID that does not own `conversation_channel_id` (composite FK violation) |
| `conversation_channel_id` | `UUID` | No | — | 🔗 composite FK `fk_conversations_user_channel` (`conversation_user_id`, `conversation_channel_id`) → `channels` (`channel_user_id`, `channel_id`) (`ON DELETE CASCADE`); 🧬 composite unique `uq_conversations_channel_customer` (`conversation_channel_id`, `conversation_customer_external_id`) | Existing `channels.channel_id` owned by the same `conversation_user_id` | `None` 🚫; channel owned by another user; unknown UUID |
| `conversation_customer_external_id` | `String(100)` | No | — | CHECK `ck_conversations_customer_external_id_no_whitespace`: `conversation_customer_external_id ~ '^\S+$'`; 🧬 composite unique `uq_conversations_channel_customer` (`conversation_channel_id`, `conversation_customer_external_id`) | `"201012345678"`, `"7894561230123"` | `""`; `"user 123"` (contains whitespace); same customer ID twice on the same channel; text longer than 100 chars |
| `conversation_customer_name` | `String(120)` | Yes | None | CHECK `ck_conversations_customer_name_not_blank`: `conversation_customer_name IS NULL OR conversation_customer_name ~ '\S'` | `None`, `"Sara Mohamed"` | `""`, `"   "` (blank string); text longer than 120 chars |
| `conversation_status` | `String(20)` | No | 📌 `"bot"` (ORM) / `'bot'` (DB) | CHECK `ck_conversations_conversation_status_valid`: `conversation_status IN ('bot', 'handover', 'closed')`; CHECK `ck_conversations_handover_timestamp_consistent` | `"bot"`, `"handover"`, `"closed"` | `"bot_active"` (old value not allowed), `"human_handover"` (old value not allowed) |
| `conversation_handover_requested_at` | `DateTime(timezone=True)` | Yes | None | CHECK `ck_conversations_handover_timestamp_consistent`: `(conversation_status = 'handover' AND conversation_handover_requested_at IS NOT NULL) OR (conversation_status = 'bot' AND conversation_handover_requested_at IS NULL) OR conversation_status = 'closed'` | `None` with `conversation_status="bot"`; `datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)` with `conversation_status="handover"`; `None` or a timestamp with `conversation_status="closed"` | `None` with `conversation_status="handover"`; timestamp with `conversation_status="bot"`; naive `datetime` |
| `conversation_total_tokens` | `BigInteger` | No | 📌 `0` (ORM) / `0` (DB) | CHECK `ck_conversations_conversation_total_tokens_non_negative`: `conversation_total_tokens >= 0` | `0`, `1520` | `-1` |
| `conversation_last_message_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert; `datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)` | Naive `datetime` |
| `conversation_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `conversation_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_conversations` (`conversation_id`).
- 🧬 Composite uniques: `uq_conversations_user_id_conversation_id` (`conversation_user_id`, `conversation_id`); `uq_conversations_channel_customer` (`conversation_channel_id`, `conversation_customer_external_id`).
- CHECK `ck_conversations_handover_timestamp_consistent`: `(conversation_status = 'handover' AND conversation_handover_requested_at IS NOT NULL) OR (conversation_status = 'bot' AND conversation_handover_requested_at IS NULL) OR conversation_status = 'closed'`.
  - `bot`: `conversation_handover_requested_at` must be `None`.
  - `handover`: `conversation_handover_requested_at` must be set.
  - `closed`: `conversation_handover_requested_at` may be `None` or set (⚠️ unlike `bot`).
- Other CHECKs: `ck_conversations_customer_external_id_no_whitespace`, `ck_conversations_customer_name_not_blank`, `ck_conversations_conversation_status_valid`, `ck_conversations_conversation_total_tokens_non_negative`.
- Indexes: `ix_conversations_user_id_last_message_at` on `(conversation_user_id, conversation_last_message_at)`; `ix_conversations_active_handovers` on `(conversation_user_id, conversation_handover_requested_at)` WHERE `conversation_status = 'handover'`.
- Deletion behavior: user delete cascades to conversations (`ON DELETE CASCADE`); channel delete cascades to its conversations (`ON DELETE CASCADE`); deleting a conversation sets `orders.order_conversation_id` to `NULL` (`ON DELETE SET NULL (order_conversation_id)`), it does not delete orders.

## Table: orders

- **Purpose:** Customer orders extracted from conversations, including line items, totals, and fulfillment status (ORM: `src.db.tables.orders.Order`).
- **Primary key:** 🔑 `order_id` (`pk_orders`).
- **Main FKs:** `order_user_id` → `users.user_id` (`ON DELETE RESTRICT`); composite `(order_user_id, order_conversation_id)` → `conversations(conversation_user_id, conversation_id)` (`ON DELETE SET NULL (order_conversation_id)`).

| Column | Type | Nullable | Default | Constraints | ✅ Valid examples | ❌ Invalid examples |
| --- | --- | --- | --- | --- | --- | --- |
| `order_id` | `UUID` | No | 📌 `uuid.uuid4` (ORM) / `gen_random_uuid()` (DB) | 🔑 `pk_orders` | Omit on insert (auto-generated UUID) | `"12345"` (invalid UUID) |
| `order_user_id` | `UUID` | No | — | 🔗 FK `fk_orders_user_id_users` → `users.user_id` (`ON DELETE RESTRICT`); 🔗 composite FK `fk_orders_user_conversation` (`order_user_id`, `order_conversation_id`) → `conversations` (`conversation_user_id`, `conversation_id`); 🧬 composite unique `uq_orders_user_id_order_number` (`order_user_id`, `order_number`) | Existing `users.user_id` UUID | `None` 🚫; unknown UUID (FK violation); user UUID that does not own `order_conversation_id` when `order_conversation_id` is set (composite FK violation) |
| `order_conversation_id` | `UUID` | Yes | None | 🔗 composite FK `fk_orders_user_conversation` (`order_user_id`, `order_conversation_id`) → `conversations` (`conversation_user_id`, `conversation_id`) (`ON DELETE SET NULL (order_conversation_id)`); INDEX `ix_orders_conversation_id` | `None`; existing `conversations.conversation_id` owned by the same `order_user_id` | Conversation owned by another user; unknown UUID |
| `order_number` | `String(32)` | No | — | CHECK `ck_orders_order_number_format`: `order_number ~ '^[A-Za-z0-9][A-Za-z0-9_-]*$'`; 🧬 composite unique `uq_orders_user_id_order_number` (`order_user_id`, `order_number`) | `"ORD-2024-0001"`, `"ord_1"` | `"-ORD-1"` (must start alphanumeric), `"ORD 2024"` (space), `""`; duplicate `order_number` for the same `order_user_id` (same value for a different user is allowed) |
| `order_customer_name` | `String(120)` | No | — | CHECK `ck_orders_order_customer_name_not_empty`: `order_customer_name ~ '\S'` | `"Mona Hassan"` | `""`, `"   "`; text longer than 120 chars |
| `order_customer_phone` | `String(30)` | No | — | CHECK `ck_orders_order_customer_phone_valid_format`: `order_customer_phone ~ '^\+?[0-9]+([ -][0-9]+)*$' AND length(order_customer_phone) BETWEEN 7 AND 30` | `"+201012345678"`, `"01012345678"`, `"010-1234-5678"`, `"010 1234 5678"` | `"010--1234567"` (double separator), `"123456"` (shorter than 7), `"010@12345"` (invalid char), `"call me"`, text longer than 30 chars |
| `order_secondary_phone` | `String(30)` | Yes | None | CHECK `ck_orders_order_secondary_phone_valid_format`: `order_secondary_phone IS NULL OR (order_secondary_phone ~ '^\+?[0-9]+([ -][0-9]+)*$' AND length(order_secondary_phone) BETWEEN 7 AND 30)`; CHECK `ck_orders_order_secondary_phone_distinct`: `order_secondary_phone IS NULL OR order_secondary_phone <> order_customer_phone` | `None`, `"01098765432"` when different from `order_customer_phone` | `"010--9876543"`; `"01012345678"` when equal to `order_customer_phone`; `"123"` |
| `order_shipping_address` | `Text` | No | — | CHECK `ck_orders_order_shipping_address_not_empty`: `order_shipping_address ~ '\S'` | `"15 Tahrir St., Dokki, Giza"` | `""`, `"   "` |
| `order_items` | `JSONB` | No | — | CHECK `ck_orders_order_items_non_empty_array`: `jsonb_typeof(order_items) = 'array' AND jsonb_array_length(order_items) BETWEEN 1 AND 100` | `[{"product_name": "Sneakers", "quantity": 1, "unit_price": 800.0}]` | `[]` (empty array), `{}` (object, not array), `"Sneakers"` (scalar), array with 101 elements; element structure is validated in the app, not by the DB |
| `order_total_amount` | `Numeric(13,3)` | Yes | None | CHECK `ck_orders_order_total_amount_non_negative`: `order_total_amount IS NULL OR order_total_amount >= 0` | `Decimal("900.00")`, `None` | `Decimal("-10.00")`; value exceeding `Numeric(13,3)` range |
| `order_currency` | `String(3)` | No | 📌 `"EGP"` (ORM) / `'EGP'` (DB) | CHECK `ck_orders_order_currency_iso_format`: `order_currency ~ '^[A-Z]{3}$'` | `"EGP"`, `"USD"` | `"egp"`, `"LE"` |
| `order_status` | `String(20)` | No | 📌 `"pending"` (ORM) / `'pending'` (DB) | CHECK `ck_orders_order_status_valid`: `order_status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled')` | `"pending"`, `"confirmed"` | `"processing"`, `"PENDING"` (uppercase) |
| `order_notes` | `Text` | Yes | None | CHECK `ck_orders_order_notes_not_blank`: `order_notes IS NULL OR order_notes ~ '\S'` | `None`, `"Deliver after 6 PM"` | `""`, `"   "` (blank string) |
| `order_created_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) | — | Omit on insert | Naive `datetime` |
| `order_updated_at` | `DateTime(timezone=True)` | No | 📌 `now()` (DB `server_default=func.now()`) + ORM `onupdate=func.now()` | — | Omit on insert | Naive `datetime` |

**Table-level constraints:**

- 🔑 Primary key: `pk_orders` (`order_id`).
- 🧬 Composite unique: `uq_orders_user_id_order_number` (`order_user_id`, `order_number`).
- CHECK `ck_orders_order_items_non_empty_array`: `jsonb_typeof(order_items) = 'array' AND jsonb_array_length(order_items) BETWEEN 1 AND 100` (`MAX_ORDER_ITEMS = 100`).
- CHECKs: `ck_orders_order_number_format`, `ck_orders_order_customer_name_not_empty`, `ck_orders_order_customer_phone_valid_format`, `ck_orders_order_secondary_phone_valid_format`, `ck_orders_order_secondary_phone_distinct`, `ck_orders_order_shipping_address_not_empty`, `ck_orders_order_items_non_empty_array`, `ck_orders_order_total_amount_non_negative`, `ck_orders_order_currency_iso_format`, `ck_orders_order_status_valid`, `ck_orders_order_notes_not_blank`.
- Indexes: `ix_orders_user_id_created_at` on `(order_user_id, order_created_at)`; `ix_orders_user_id_customer_phone` on `(order_user_id, order_customer_phone)`; `ix_orders_conversation_id` on `(order_conversation_id)`; `ix_orders_active_fulfillment` on `(order_user_id, order_status, order_created_at)` WHERE `order_status IN ('pending', 'confirmed', 'shipped')`.
- Deletion behavior: deleting a user with orders is blocked (`ON DELETE RESTRICT`); deleting a conversation sets `order_conversation_id` to `NULL` (`ON DELETE SET NULL (order_conversation_id)`), keeping the order.

## Foreign Keys & Deletion Rules

| Child column | Parent column | Constraint name | ON DELETE | Effect |
| --- | --- | --- | --- | --- |
| `users.user_plan_id` | `plans.plan_id` | `fk_users_plan_id_plans` | RESTRICT | Plan cannot be deleted while users reference it. |
| `billing_transactions.billing_transaction_user_id` | `users.user_id` | `fk_billing_transactions_user_id_users` | RESTRICT | User cannot be deleted while billing transactions exist. |
| `billing_transactions.billing_transaction_plan_id` | `plans.plan_id` | `fk_billing_transactions_plan_id_plans` | RESTRICT | Plan cannot be deleted while billing transactions reference it. |
| `billing_transactions.billing_transaction_addon_id` | `addons.addon_id` | `fk_billing_transactions_addon_id_addons` | RESTRICT | Add-on cannot be deleted while billing transactions reference it. |
| `channels.channel_user_id` | `users.user_id` | `fk_channels_user_id_users` | CASCADE | Deleting a user deletes their channels. |
| `files.file_user_id` | `users.user_id` | `fk_files_user_id_users` | CASCADE | Deleting a user deletes their files. |
| `conversations.conversation_user_id` | `users.user_id` | `fk_conversations_user_id_users` | CASCADE | Deleting a user deletes their conversations. |
| `conversations.(conversation_user_id, conversation_channel_id)` | `channels.(channel_user_id, channel_id)` | `fk_conversations_user_channel` | CASCADE | Deleting a channel deletes its conversations; composite FK blocks cross-tenant channel assignment. |
| `orders.order_user_id` | `users.user_id` | `fk_orders_user_id_users` | RESTRICT | User with any order cannot be deleted. |
| `orders.(order_user_id, order_conversation_id)` | `conversations.(conversation_user_id, conversation_id)` | `fk_orders_user_conversation` | SET NULL (`order_conversation_id` only) | Deleting a conversation keeps orders and sets `orders.order_conversation_id = NULL`; composite FK blocks cross-tenant conversation assignment. |

**Deletion summary:**

| Parent row deleted | Result |
| --- | --- |
| `plans` | ❌ Blocked (`RESTRICT`) if referenced by `users.user_plan_id` or `billing_transactions.billing_transaction_plan_id`. |
| `addons` | ❌ Blocked (`RESTRICT`) if referenced by `billing_transactions.billing_transaction_addon_id`. |
| `users` | ❌ Blocked (`RESTRICT`) if `orders` or `billing_transactions` reference the user; otherwise `channels`, `files`, and `conversations` are deleted (`CASCADE`). |
| `channels` | Its `conversations` are deleted (`CASCADE`). |
| `conversations` | 🔗 `orders.order_conversation_id` becomes `NULL` (`SET NULL (order_conversation_id)`); orders are kept. |
| `files`, `orders`, `billing_transactions` | No child tables reference them. |

## Discrepancies Found

None.
