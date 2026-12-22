-- The SMB shares the operator saves. Operator settings: a row is kept until
-- the operator deletes the share, so the table is small and bounded by what
-- the operator adds. The password is sealed with the instance key.
CREATE TABLE smb_shares (
    id                 INTEGER PRIMARY KEY NOT NULL,
    name               TEXT NOT NULL UNIQUE,
    host               TEXT NOT NULL,
    port               INTEGER NOT NULL,
    share              TEXT NOT NULL,
    username           TEXT NOT NULL,
    domain             TEXT NOT NULL,
    password           TEXT,
    require_encryption INTEGER NOT NULL
);
