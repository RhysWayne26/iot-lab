CREATE TABLE rules (
    id text PRIMARY KEY,
    device_id bigint NOT NULL CHECK (device_id > 0),
    threshold double precision NOT NULL CHECK (
        threshold > '-Infinity'::double precision AND threshold < 'Infinity'::double precision
    ),
    required_packets integer NOT NULL CHECK (required_packets > 0)
);

INSERT INTO rules (id, device_id, threshold, required_packets) VALUES
    ('instant', 42, 5, 1),
    ('streak', 42, 5, 10);
