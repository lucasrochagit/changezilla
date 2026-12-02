# Tables used in the examples

The library works with any database and any table. To keep the examples in the docs and tests concrete, they all use the same **fictional** database: the `shop` schema of an online store.

These tables do not exist anywhere and do not need to exist to use the library. They are only a reference: when an example mentions `shop.customers` or `shop.orders`, it means these tables.

```sql
CREATE SCHEMA shop;

-- Store customers
CREATE TABLE shop.customers (
  id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  name       VARCHAR(150)    NOT NULL,
  email      VARCHAR(255)    NOT NULL,
  phone      VARCHAR(40)     NULL,
  status     ENUM('active', 'blocked') NOT NULL DEFAULT 'active',
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_customers_email (email)
);

-- Orders placed by each customer
CREATE TABLE shop.orders (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  customer_id BIGINT UNSIGNED NOT NULL,
  total       DECIMAL(12, 2)  NOT NULL,
  status      ENUM('pending', 'paid', 'shipped', 'cancelled') NOT NULL,
  notes       TEXT NULL,
  created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_orders_customer (customer_id)
);

-- Items of each order: composite primary key (order + line)
CREATE TABLE shop.order_items (
  order_id BIGINT UNSIGNED NOT NULL,
  line     INT             NOT NULL,
  sku      VARCHAR(40)     NOT NULL,
  quantity INT             NOT NULL,
  PRIMARY KEY (order_id, line)
);

-- Audit log: no primary key, on purpose
CREATE TABLE shop.audit_log (
  message    TEXT      NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

## Why these tables

Each one illustrates a case the library has to handle:

| Table | What it illustrates |
| --- | --- |
| `shop.customers` | the common case: single-column primary key, text columns, an `ENUM`, columns that change on UPDATE (`phone`, `updated_at`) |
| `shop.orders` | `DECIMAL` (arrives as text), `TEXT` (arrives as bytes) and a second table in the same schema |
| `shop.order_items` | two-column primary key: the event's `pk` has both `order_id` and `line` |
| `shop.audit_log` | table without a primary key: the event's `pk` is empty |

The names also show how the route wildcard works:

| Route | Captured tables |
| --- | --- |
| `shop.customers` | only `customers` |
| `shop.order*` | `orders` and `order_items` |
| `shop.*` | all four |
