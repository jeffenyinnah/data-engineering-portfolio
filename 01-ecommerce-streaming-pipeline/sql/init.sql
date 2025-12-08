CREATE TABLE IF NOT EXISTS clickstream (
    event_id VARCHAR (100) PRIMARY KEY,
    user_id VARCHAR (100),
    session_id VARCHAR (100),
    event_type VARCHAR (100),
    page_url VARCHAR (100),
    product_id VARCHAR (100),
    timestamp TIMESTAMP,
    user_agent VARCHAR (500),
    ip_address VARCHAR (50),
    referrer VARCHAR (100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(100) PRIMARY KEY,
    user_id VARCHAR(100),
    session_id VARCHAR(100),
    product_id VARCHAR(100),
    product_name VARCHAR(200),
    quantity INTEGER,
    price DECIMAL(10, 2),
    total_amount DECIMAL(10, 2),
    payment_method VARCHAR(50),
    timestamp TIMESTAMP,
    currency VARCHAR (100),
    status VARCHAR (100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS inventory_updates (
    update_id VARCHAR(100) PRIMARY KEY,
    product_id VARCHAR(100),
    product_name VARCHAR(200),
    quantity_change INTEGER,
    current_stock INTEGER,
    warehouse_id VARCHAR(50),
    timestamp TIMESTAMP,
    update_type VARCHAR (500),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create aggregation tables
CREATE TABLE IF NOT EXISTS hourly_metrics (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    total_clicks BIGINT,
    total_transactions BIGINT,
    total_revenue DECIMAL(15, 2),
    unique_users BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, window_end)
);

-- Create indexes
CREATE INDEX idx_clickstream_timestamp ON clickstream(timestamp);
CREATE INDEX idx_clickstream_user ON clickstream(user_id);
CREATE INDEX idx_transactions_timestamp ON transactions(timestamp);
CREATE INDEX idx_transactions_user ON transactions(user_id);