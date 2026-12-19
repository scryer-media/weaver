#!/bin/sh
# UNIT3D site container for the private-tracker rig.
#
# With arguments it runs them (ptr-rig registers the torrent with
# `php artisan ptr:register-torrent ...` this way). Without, it prepares the
# database UNIT3D-Announce loads at start and exits 0:
#   1. php artisan migrate --force   (UNIT3D's schema)
#   2. php artisan db:seed --force   (UNIT3D's own seeders: groups, system
#                                     users, categories, types, ...)
#   3. php artisan ptr:seed          (the rig's users and passkeys)
# Compose starts ptr-unit3d-announce only after this exits 0.
set -eu
cd /app
if [ "$#" -gt 0 ]; then
    exec "$@"
fi
php artisan migrate --force
php artisan db:seed --force
php artisan ptr:seed
echo "ptr-unit3d-web: migrated and seeded"
