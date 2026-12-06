-- migrations/002_phase2_inventory_and_history.sql
-- Phase 2 Schema Migration:
--   1. inventory_lots (supply-agnostic key/gift purchase lots)
--   2. competitor_price_history (time-series Plati/Digiseller price & sales tracking)
--   3. Additive nullable/defaulted columns on digiseller_listings
--
-- Idempotent PostgreSQL DDL: safe to execute repeatedly on Supabase PostgreSQL.

CREATE TABLE IF NOT EXISTS inventory_lots (
    id SERIAL PRIMARY KEY,
    xbox_product_id VARCHAR(32) NOT NULL REFERENCES xbox_games(product_id) ON DELETE RESTRICT,
    digiseller_product_id INTEGER,
    supplier_channel VARCHAR(32) NOT NULL DEFAULT 'xbox_us_gift',
    quantity_total INTEGER NOT NULL CHECK (quantity_total >= 0),
    quantity_remaining INTEGER NOT NULL CHECK (quantity_remaining >= 0),
    unit_cost_usd DOUBLE PRECISION NOT NULL CHECK (unit_cost_usd >= 0),
    funding_rate_used DOUBLE PRECISION,
    purchased_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notes TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_inventory_lots_xbox_product_id
    ON inventory_lots (xbox_product_id);
CREATE INDEX IF NOT EXISTS ix_inventory_lots_digiseller_product_id
    ON inventory_lots (digiseller_product_id);

CREATE TABLE IF NOT EXISTS competitor_price_history (
    id SERIAL PRIMARY KEY,
    xbox_product_id VARCHAR(32),
    plati_product_id INTEGER NOT NULL,
    seller_id INTEGER,
    seller_name VARCHAR(128) NOT NULL DEFAULT '',
    title VARCHAR(512) NOT NULL,
    edition VARCHAR(64),
    delivery_type VARCHAR(32) NOT NULL DEFAULT 'unknown',
    price_usd DOUBLE PRECISION NOT NULL CHECK (price_usd >= 0),
    sales_count INTEGER NOT NULL DEFAULT 0 CHECK (sales_count >= 0),
    sales_hidden BOOLEAN NOT NULL DEFAULT FALSE,
    recent_reviews_7d INTEGER,
    in_stock BOOLEAN NOT NULL DEFAULT TRUE,
    category_facet_id INTEGER,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_competitor_price_history_xbox_product_id
    ON competitor_price_history (xbox_product_id);
CREATE INDEX IF NOT EXISTS ix_competitor_price_history_plati_product_id
    ON competitor_price_history (plati_product_id);
CREATE INDEX IF NOT EXISTS ix_competitor_price_history_seller_id
    ON competitor_price_history (seller_id);
CREATE INDEX IF NOT EXISTS ix_competitor_price_history_observed_at
    ON competitor_price_history (observed_at);
CREATE INDEX IF NOT EXISTS ix_comp_hist_plati_observed
    ON competitor_price_history (plati_product_id, observed_at);
CREATE INDEX IF NOT EXISTS ix_comp_hist_xbox_observed
    ON competitor_price_history (xbox_product_id, observed_at);

ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS fulfillment_mode VARCHAR(16) NOT NULL DEFAULT 'on_demand'
    CHECK (fulfillment_mode IN ('on_demand', 'stocked'));
ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS cost_basis_usd DOUBLE PRECISION;
ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS inventory_lot_id INTEGER REFERENCES inventory_lots(id) ON DELETE SET NULL;
ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS pinned_competitor_ids TEXT;
ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS excluded_competitor_ids TEXT;
ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS pinned_plati_id_cb INTEGER;
ALTER TABLE digiseller_listings
    ADD COLUMN IF NOT EXISTS pinned_plati_id_c INTEGER;
