-- Schema for Aplicatie_Dima
-- Creates tables: order_book, order_book_updates, prices, trades
-- Note: This aligns with current app.py insert statements and data shapes.

-- Optional: set the schema
CREATE SCHEMA IF NOT EXISTS public;
SET search_path TO public;

-- Table: order_book
-- Stores periodic snapshots (about once per minute) of the full order book per symbol.
-- bids/asks are stored as 2D arrays of double precision: [[price, qty], ...]
CREATE TABLE IF NOT EXISTS public.order_book (
    id               BIGSERIAL PRIMARY KEY,
    symbol           TEXT NOT NULL,
    last_update_id   BIGINT NOT NULL,
    event_time       TIMESTAMP NOT NULL,
    bids             DOUBLE PRECISION[][] NOT NULL,
    asks             DOUBLE PRECISION[][] NOT NULL
);

-- Helpful indexes for querying latest snapshots per symbol
CREATE INDEX IF NOT EXISTS idx_order_book_symbol_event_time
    ON public.order_book (symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_order_book_symbol_last_update
    ON public.order_book (symbol, last_update_id DESC);


-- Table: order_book_updates
-- Stores raw incremental updates captured from WS, batched roughly once per minute.
-- bids/asks are JSONB arrays from the depthUpdate payload.
CREATE TABLE IF NOT EXISTS public.order_book_updates (
    id          BIGSERIAL PRIMARY KEY,
    symbol      TEXT NOT NULL,
    update_id   BIGINT NOT NULL,
    event_time  TIMESTAMP NOT NULL,
    bids        JSONB NOT NULL,
    asks        JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_order_book_updates_symbol_update
    ON public.order_book_updates (symbol, update_id DESC);
CREATE INDEX IF NOT EXISTS idx_order_book_updates_event_time
    ON public.order_book_updates (event_time DESC);


-- Table: prices
-- Stores finalized 1-minute candles per symbol.
CREATE TABLE IF NOT EXISTS public.prices (
    id                                   BIGSERIAL PRIMARY KEY,
    symbol                               TEXT NOT NULL,
    event_time                           TIMESTAMP NOT NULL,
    open_time                            TIMESTAMP NOT NULL,
    close_time                           TIMESTAMP NOT NULL,
    open                                 NUMERIC NOT NULL,
    high                                 NUMERIC NOT NULL,
    low                                  NUMERIC NOT NULL,
    close                                NUMERIC NOT NULL,
    volume                               NUMERIC NOT NULL,
    quote_volume                         NUMERIC NOT NULL,
    number_of_trades                     INTEGER NOT NULL,
    taker_buy_base_asset_volume          NUMERIC NOT NULL,
    taker_buy_quote_asset_volume         NUMERIC NOT NULL,
    CONSTRAINT prices_symbol_open_time_unique UNIQUE (symbol, open_time)
);

CREATE INDEX IF NOT EXISTS idx_prices_symbol_open_time
    ON public.prices (symbol, open_time DESC);


-- Table: trades
-- Stores individual trade events per symbol.
-- NOTE: The application uses ON CONFLICT (trade_id) DO NOTHING.
-- Therefore, a unique constraint on (trade_id) alone is required here.
-- This means if different symbols ever share the same trade_id, those will be skipped.
-- If you later change the app to use (symbol, trade_id), adjust the constraint accordingly.
CREATE TABLE IF NOT EXISTS public.trades (
    symbol       TEXT NOT NULL,
    trade_id     BIGINT NOT NULL,
    price        NUMERIC NOT NULL,
    quantity     NUMERIC NOT NULL,
    trade_time   TIMESTAMP NOT NULL,
    buyer_maker  BOOLEAN NOT NULL,
    CONSTRAINT trades_trade_id_unique UNIQUE (trade_id)
);

CREATE INDEX IF NOT EXISTS idx_trades_symbol_time
    ON public.trades (symbol, trade_time DESC);
