CREATE TABLE orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    status varchar(32) NOT NULL DEFAULT 'pending'
);
