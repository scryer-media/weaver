-- A failed upgrade run stored before its cause was has its text alone. The run is
-- one JSON value among the settings; the cause goes in front of its keys.
--
-- One row at most, found by the primary key.
UPDATE settings
   SET value = '{"failure":"' || CASE
           WHEN value LIKE '%"error":"upgrade did not boot the expected version; backups preserved"%'
               THEN 'unexpected_boot'
           WHEN value LIKE '%"error":"Windows restarted, but the upgrade it was waiting for did not install%'
               THEN 'reboot_did_not_install'
           WHEN value LIKE '%"error":"The upgrade waited seven days for a Windows restart%'
               THEN 'reboot_wait_expired'
           WHEN value LIKE '%HTTP status server error (5%'
                AND (value LIKE '%https://github.com/%'
                     OR value LIKE '%https://api.github.com/%'
                     OR value LIKE '%https://release-assets.githubusercontent.com/%'
                     OR value LIKE '%https://github-releases.githubusercontent.com/%')
               THEN 'release_host_unavailable'
           ELSE 'other'
       END || '",' || substr(value, 2)
 WHERE key = 'application_upgrade_run'
   AND value LIKE '{%'
   AND value LIKE '%"status":"failed"%'
   AND value NOT LIKE '%"failure":%';
