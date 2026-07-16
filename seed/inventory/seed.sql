-- inventory_db mock data (baseline stock levels)
INSERT INTO stock (product_id, quantity) VALUES
    ('kahve-01', 10),
    ('cay-02',    5),
    ('su-03',     0),   -- always produces STOCK_FAILED
    ('sut-04',   20),
    ('kek-05',    8);
