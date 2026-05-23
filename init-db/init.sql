CREATE TABLE IF NOT EXISTS categories (
    category_id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL
);

CREATE TABLE IF NOT EXISTS products (
    product_id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    price NUMERIC(10, 2) NOT NULL,
    category_id INT REFERENCES categories(category_id)
);
ALTER TABLE products REPLICA IDENTITY FULL;

CREATE TABLE IF NOT EXISTS inventory (
    inventory_id SERIAL PRIMARY KEY,
    product_id INT UNIQUE REFERENCES products(product_id),
    quantity INT NOT NULL CHECK (quantity >= 0)
);
ALTER TABLE inventory REPLICA IDENTITY FULL;

INSERT INTO categories (name)
SELECT c.name
FROM (
    VALUES
        ('Electronics'),
        ('Books'),
        ('Home'),
        ('Sports'),
        ('Fashion'),
        ('Beauty'),
        ('Toys'),
        ('Automotive'),
        ('Groceries'),
        ('Office')
) AS c(name)
WHERE NOT EXISTS (SELECT 1 FROM categories);

INSERT INTO products (name, description, price, category_id)
SELECT
    'Product ' || g,
    'Auto-seeded product description for item #' || g,
    ROUND((10 + random() * 490)::numeric, 2),
    ((g - 1) % 10) + 1
FROM generate_series(1, 6000) AS g
WHERE NOT EXISTS (SELECT 1 FROM products);

INSERT INTO inventory (product_id, quantity)
SELECT p.product_id, (random() * 100)::int
FROM products p
LEFT JOIN inventory i ON i.product_id = p.product_id
WHERE i.product_id IS NULL;

DROP PUBLICATION IF EXISTS my_publication;
CREATE PUBLICATION my_publication FOR TABLE categories, products, inventory;
