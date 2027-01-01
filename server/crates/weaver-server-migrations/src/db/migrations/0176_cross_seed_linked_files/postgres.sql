-- Which files of a hard-linked cross-seed are another torrent's too, for one
-- that lacked some of its files when it was made: one bit per file, in the
-- order of its metainfo, behind a format byte and the number of files. The
-- files with no bit set are its own, and are written as it downloads them.
-- NULL when every file is linked.
--
-- Written once, as the torrent is added. Without it a restart cannot tell the
-- files it may write from those it may not, and takes every file as linked:
-- what is missing is then never downloaded.
ALTER TABLE torrent_cross_seeds ADD COLUMN linked_files BYTEA;
