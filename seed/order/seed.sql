-- order_db mock data (the baseline every experiment resets to)
INSERT INTO orders (order_id, product_id, quantity, unit_price, customer, status) VALUES
    ('seed-001', 'kahve-01', 2, 45.00, 'ahmet', 'CONFIRMED'),
    ('seed-002', 'cay-02',   1, 30.00, 'mehmet', 'PENDING'),
    ('seed-003', 'su-03',    5, 10.00, 'ayse',  'CANCELLED'),
    ('seed-004', 'kahve-01', 3, 45.00, 'fatma', 'CONFIRMED');
