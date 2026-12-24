-- A key stored without a scope takes the name the control scope has.
ALTER TABLE api_keys ALTER COLUMN scope SET DEFAULT 'control';
