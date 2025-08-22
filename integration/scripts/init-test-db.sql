-- Initialize test database for GWarp integration tests

-- Create test tables
CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    username VARCHAR(50) NOT NULL UNIQUE,
    email VARCHAR(100) NOT NULL UNIQUE,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    age INTEGER,
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id),
    order_number VARCHAR(50) NOT NULL UNIQUE,
    total_amount DECIMAL(10,2) NOT NULL,
    status VARCHAR(20) DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS products (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    description TEXT,
    price DECIMAL(10,2) NOT NULL,
    category VARCHAR(50),
    stock_quantity INTEGER DEFAULT 0,
    is_available BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample data
INSERT INTO users (username, email, first_name, last_name, age, is_active) VALUES
('john_doe', 'john.doe@example.com', 'John', 'Doe', 30, true),
('jane_smith', 'jane.smith@example.com', 'Jane', 'Smith', 25, true),
('bob_wilson', 'bob.wilson@example.com', 'Bob', 'Wilson', 35, false),
('alice_brown', 'alice.brown@example.com', 'Alice', 'Brown', 28, true),
('charlie_davis', 'charlie.davis@example.com', 'Charlie', 'Davis', 32, true);

INSERT INTO products (name, description, price, category, stock_quantity) VALUES
('Laptop Pro', 'High-performance laptop for professionals', 1299.99, 'Electronics', 50),
('Wireless Mouse', 'Ergonomic wireless mouse', 29.99, 'Electronics', 100),
('Coffee Mug', 'Ceramic coffee mug', 12.99, 'Kitchen', 200),
('Running Shoes', 'Comfortable running shoes', 89.99, 'Sports', 75),
('Desk Lamp', 'LED desk lamp with adjustable brightness', 45.99, 'Home', 60);

INSERT INTO orders (user_id, order_number, total_amount, status) VALUES
(1, 'ORD-001', 1329.98, 'completed'),
(2, 'ORD-002', 42.98, 'pending'),
(1, 'ORD-003', 89.99, 'shipped'),
(3, 'ORD-004', 58.98, 'cancelled'),
(4, 'ORD-005', 1349.97, 'completed');

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
CREATE INDEX IF NOT EXISTS idx_users_created_at ON users(created_at);
CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders(user_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_products_category ON products(category); 