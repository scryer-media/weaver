#!/bin/bash
# Gazelle web entrypoint for the private-tracker rig (profile
# private-tracker-ocelot), replacing misc/docker/web/entrypoint.sh.
#
# It keeps upstream's steps that the site needs (config generation, the three
# Phinx migration phases, nginx and php-fpm; Composer install and local
# patches moved into the image build) and drops the front-end toolchain (npm, Cypress, Puppeteer's
# Chrome download, stylesheet builds): the rig drives Gazelle over plain HTTP
# forms and never renders CSS or JS, and those steps fetch from hosts the rig
# is not authorised to use.
#
# Rig overrides on top of upstream's dev config:
#   - DISABLE_TRACKER false, so Gazelle tells Ocelot about each confirmed
#     user and uploaded torrent (GET ocelot:34000/<TRACKER_SECRET>/update?...);
#     TRACKER_SECRET / TRACKER_REPORTKEY keep Gazelle's all-zero
#     defaults, which services/ptr-ocelot/ocelot.conf matches;
#   - SITE_URL is the Mac address the rig uses (PTR_GAZELLE_URL).
set -euo pipefail
cd /var/www

misc/docker/web/generate-config.sh
override=lib/override.config.php
perl -pi -e "s/define\('DISABLE_TRACKER', true\);/define('DISABLE_TRACKER', false);/" "$override"
perl -pi -e "s#define\('SITE_URL', '[^']*'\);#define('SITE_URL', '${PTR_GAZELLE_URL}');#" "$override"
grep -n "DISABLE_TRACKER\|SITE_URL" "$override"

# Composer dependencies and local patches are installed at image build time;
# the container never fetches. A missing vendor/ means the image is stale.
if [ ! -e vendor/autoload.php ]; then
    echo "vendor/autoload.php missing: rebuild ptr-gazelle-web:local (Composer runs at build time)" >&2
    exit 1
fi

while ! nc -z mysql 3306; do
    echo "Waiting for MySQL..."
    sleep 2
done

PHINXBIN=/var/www/vendor/bin/phinx
echo "Phase 1 Mysql migrations..."
FKEY_MY_DATABASE=1 LOCK_MY_DATABASE=1 $PHINXBIN migrate -e gazelle
echo "Postgresql migrations..."
$PHINXBIN migrate -c ./misc/phinx-pg.php
echo "Phase 2 Mysql migrations..."
$PHINXBIN migrate -c ./misc/my2-phinx.php

if [ ! -e /etc/nginx/selfsigned.crt ]; then
    openssl req -x509 -newkey ed25519 -noenc \
        -keyout /etc/nginx/selfsigned.key -out /etc/nginx/selfsigned.crt \
        -subj "/CN=gazelle.local" -days 365
fi
nginx -t
mkdir -p /var/www/cache/twig
touch /var/log/xdebug.log
chown -R gazelle:gazelle /var/log/xdebug.log /var/www/cache/twig

echo "Start services..."
service nginx start
service "php${PHP_VER}-fpm" start
echo "ptr-gazelle ready"
exec tail -F /var/log/nginx/access.log /var/log/nginx/error.log
