-- The one OpenID Connect provider the operator may sign in with: operator
-- settings, one row, there until the operator removes the provider. The
-- client secret is sealed with the instance key. A backup carries the row, so
-- a restored instance signs in as before.
CREATE TABLE oidc_provider (
    id                       INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    display_name             TEXT NOT NULL,
    issuer                   TEXT NOT NULL,
    client_id                TEXT NOT NULL,
    client_secret            TEXT NOT NULL,
    extra_scopes             TEXT NOT NULL,
    groups_claim             TEXT NOT NULL,
    required_group           TEXT,
    allowed_subject          TEXT,
    ca_pem                   TEXT,
    enabled                  INTEGER NOT NULL,
    password_login_disabled  INTEGER NOT NULL
);

-- How a browser session was signed in: 'password' or 'oidc'. Removing the
-- provider revokes the 'oidc' ones.
ALTER TABLE browser_sessions ADD COLUMN sign_in TEXT NOT NULL DEFAULT 'password';

-- The provider's `sub` for an 'oidc' session, NULL for a password one. A
-- logout the provider sends revokes the sessions of the subject it names.
-- Recovery: without it a restart cannot tell whose provider session a row is.
ALTER TABLE browser_sessions ADD COLUMN sign_in_subject TEXT;
