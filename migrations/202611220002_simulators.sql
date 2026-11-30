CREATE TABLE product_simulators (
    device_id text PRIMARY KEY REFERENCES devices (id) ON DELETE CASCADE
);
