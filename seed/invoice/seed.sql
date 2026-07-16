-- invoice_db mock data — two invoices matching the CONFIRMED seed orders.
INSERT INTO invoices
    (invoice_number, order_id, customer, product_id, quantity, unit_price,
     net_amount, vat_amount, total_amount, issued_at) VALUES
    ('INV-2026-000001', 'seed-001', 'ahmet', 'kahve-01', 2, 45.00,
      90.00, 18.00, 108.00, '2026-01-01T10:00:00+00:00'),
    ('INV-2026-000002', 'seed-004', 'fatma', 'kahve-01', 3, 45.00,
     135.00, 27.00, 162.00, '2026-01-02T10:00:00+00:00');

-- Keep the sequence past the seeded numbers so the next generated invoice is 3.
SELECT setval('invoice_seq', 2);
