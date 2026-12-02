BEGIN;

CREATE TABLE IF NOT EXISTS public.inventory (
    sku text PRIMARY KEY,
    unit_cost bigint NOT NULL CHECK (unit_cost BETWEEN 1 AND 1000000000000),
    stock integer NOT NULL CHECK (stock >= 0),
    ask_unit_price bigint NOT NULL CHECK (ask_unit_price BETWEEN 1 AND 1000000000000)
);

CREATE TABLE IF NOT EXISTS public.negotiation_grant (
    trade_id text PRIMARY KEY,
    buyer text NOT NULL,
    context_id text NOT NULL,
    task_id text NOT NULL,
    sku text NOT NULL REFERENCES public.inventory,
    quantity integer NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    unit_price bigint NOT NULL CHECK (unit_price BETWEEN 1 AND 1000000000000),
    expires_at bigint NOT NULL,
    fingerprint text,
    UNIQUE (buyer, context_id, task_id)
);

-- A trusted inventory allocation supplies the individual market unit for checkout.
ALTER TABLE public.negotiation_grant ADD COLUMN IF NOT EXISTS inventory_unit text;
ALTER TABLE public.negotiation_grant ADD COLUMN IF NOT EXISTS offer_version text;
ALTER TABLE public.negotiation_grant ADD COLUMN IF NOT EXISTS offer_unit_cost bigint CHECK (offer_unit_cost BETWEEN 1 AND 1000000000000);
ALTER TABLE public.negotiation_grant ADD COLUMN IF NOT EXISTS revoked_at timestamptz;

CREATE TABLE IF NOT EXISTS public.negotiation_checkout (
    trade_id text PRIMARY KEY REFERENCES public.negotiation_grant(trade_id),
    buyer text NOT NULL,
    context_id text NOT NULL,
    task_id text NOT NULL,
    message_id text NOT NULL,
    inventory_unit text NOT NULL UNIQUE,
    offer_version text NOT NULL,
    expires_at bigint NOT NULL,
    route text NOT NULL CHECK (route IN ('jwt','receipt')),
    artifact jsonb NOT NULL UNIQUE,
    UNIQUE (buyer, context_id, task_id, message_id)
);

-- A checkout row is already unique per trade. Persist the official session and its state together.
-- Older receipts may already have been converted by the memory-only proxy.
-- Mark pre-migration rows once; new checkouts start without an ACP session.
ALTER TABLE public.negotiation_checkout ADD COLUMN IF NOT EXISTS acp_session jsonb
    DEFAULT '{"status":"legacy_unverified"}'::jsonb;
ALTER TABLE public.negotiation_checkout ALTER COLUMN acp_session DROP DEFAULT;
CREATE UNIQUE INDEX IF NOT EXISTS negotiation_checkout_acp_session_id
    ON public.negotiation_checkout ((acp_session->>'id')) WHERE acp_session IS NOT NULL;

ALTER TABLE public.negotiation_checkout ADD COLUMN IF NOT EXISTS direct_settled_seq bigint;
CREATE UNIQUE INDEX IF NOT EXISTS negotiation_direct_settled_seq ON public.negotiation_checkout(direct_settled_seq)
    WHERE direct_settled_seq IS NOT NULL;

ALTER TABLE public.negotiation_checkout ADD COLUMN IF NOT EXISTS direct_settled_order text;
CREATE TABLE IF NOT EXISTS public.checkout_ledger_cursor (
    market text NOT NULL, chain bigint NOT NULL, seller text NOT NULL,
    seq bigint NOT NULL DEFAULT 0, PRIMARY KEY (market, chain, seller)
);

CREATE TABLE IF NOT EXISTS public.checkout_request_nonce (
    buyer text NOT NULL,
    nonce text NOT NULL,
    expires_at bigint NOT NULL,
    PRIMARY KEY (buyer, nonce)
);

COMMIT;

-- Provision each grant from trusted order / registeration state
-- Use a dedicated schema or DB per (market, chain, seller)
