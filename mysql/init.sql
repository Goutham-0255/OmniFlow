CREATE DATABASE IF NOT EXISTS omniflow_oltp;
USE omniflow_oltp;

CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    email VARCHAR(255) NOT NULL,
    city VARCHAR(128) NOT NULL,
    state VARCHAR(64) NOT NULL,
    plan_tier VARCHAR(32) NOT NULL DEFAULT 'Free',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    INDEX idx_customers_updated (updated_at),
    INDEX idx_customers_tier (plan_tier)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(64) PRIMARY KEY,
    category_name VARCHAR(128) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    weight_g INT NOT NULL,
    INDEX idx_products_category (category_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL,
    order_status VARCHAR(32) NOT NULL,
    order_purchase_ts DATETIME NOT NULL,
    order_delivered_ts DATETIME NULL,
    INDEX idx_orders_customer (customer_id),
    INDEX idx_orders_purchase_ts (order_purchase_ts),
    INDEX idx_orders_status (order_status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    product_id VARCHAR(64) NOT NULL,
    quantity INT NOT NULL DEFAULT 1,
    item_price DECIMAL(10, 2) NOT NULL,
    INDEX idx_order_items_order (order_id),
    INDEX idx_order_items_product (product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS payments (
    payment_id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    payment_type VARCHAR(32) NOT NULL,
    payment_value DECIMAL(10, 2) NOT NULL,
    payment_status VARCHAR(32) NOT NULL,
    INDEX idx_payments_order (order_id),
    INDEX idx_payments_type (payment_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
