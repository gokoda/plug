-- +goose Up
CREATE TABLE payruns (
    id      text COLLATE "C" PRIMARY KEY,
    ref     text NOT NULL,
    amount  bigint NOT NULL CONSTRAINT payruns_amount_positive CHECK (amount > 0),
    status  text NOT NULL DEFAULT 'draft',
    CONSTRAINT payruns_ref_key UNIQUE (ref)
);

-- +goose Down
DROP TABLE payruns;
