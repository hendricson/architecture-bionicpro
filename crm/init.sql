CREATE TABLE IF NOT EXISTS crm_clients (
    username         VARCHAR(255) PRIMARY KEY,
    first_name       VARCHAR(255),
    last_name        VARCHAR(255),
    email            VARCHAR(255),
    prosthesis_model VARCHAR(255),
    purchase_date    DATE,
    warranty_until   DATE
);

INSERT INTO crm_clients VALUES
    ('user1', 'User', 'One', 'user1@example.com', 'BionicArm Pro X1', '2023-06-15', '2026-06-15'),
    ('user2', 'User', 'Two', 'user2@example.com', 'BionicHand Lite',  '2024-01-20', '2027-01-20')
ON CONFLICT DO NOTHING;

