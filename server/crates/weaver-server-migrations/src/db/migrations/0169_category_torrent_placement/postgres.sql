-- Where a category's torrents are placed when the add does not say.
-- `content_layout` is how their files are laid out (`Original`,
-- `Subfolder` or `NoSubfolder`), and `incomplete_dir` the absolute folder
-- they download in before they move to the category's folder. Null
-- inherits the global setting; `incomplete_off` set means the category's
-- torrents download in no incomplete folder, and wins over a folder. One
-- value a category row, which leaves with the row.
ALTER TABLE categories ADD COLUMN content_layout TEXT;
ALTER TABLE categories ADD COLUMN incomplete_dir TEXT;
ALTER TABLE categories ADD COLUMN incomplete_off BOOLEAN NOT NULL DEFAULT FALSE;
