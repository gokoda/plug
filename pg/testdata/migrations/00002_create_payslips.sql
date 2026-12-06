-- +goose Up
CREATE TABLE payslips (
    id        text COLLATE "C" PRIMARY KEY,
    payrun_id text NOT NULL CONSTRAINT payslips_payrun_fk REFERENCES payruns (id)
);

-- +goose Down
DROP TABLE payslips;
