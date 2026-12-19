CREATE TABLE orders(id UUID PRIMARY KEY,idempotency_key VARCHAR(255) UNIQUE NOT NULL,customer_id VARCHAR(255) NOT NULL,amount NUMERIC(19,2) NOT NULL,status VARCHAR(50) NOT NULL,created_at TIMESTAMPTZ NOT NULL);
CREATE TABLE outbox_events(id UUID PRIMARY KEY,aggregate_id VARCHAR(255) NOT NULL,event_type VARCHAR(255) NOT NULL,payload TEXT NOT NULL,created_at TIMESTAMPTZ NOT NULL,published_at TIMESTAMPTZ,attempts INT NOT NULL DEFAULT 0);
CREATE INDEX idx_outbox_unpublished ON outbox_events(published_at,created_at);
CREATE TABLE processed_events(idempotency_key VARCHAR(255) PRIMARY KEY,processed_at TIMESTAMPTZ NOT NULL);
