# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the PostgreSQL DDL and a server restart on a disposable local image.

Run with Python 3.11+ and a cached PostgreSQL image ID. The input is SQL
from the migration manifest. Empty-database data hooks and the application
migration ledger are covered separately by the repository tests. Optionally
pass the weaver-server-composition lib test executable as the second argument
to run the application save and reopen cases against SQLite and PostgreSQL.
"""

import os
import pathlib
import signal
import socketserver
import subprocess
import sys
import tempfile
import threading
import tomllib

DB = pathlib.Path(__file__).resolve().parents[2] / "server/crates/weaver-server-migrations/src/db"


def schema_through_164():
    yield (DB / "postgres/baselines/0025_baseline.sql").read_text()
    catalog = tomllib.loads((DB / "migrations/manifest.toml").read_text())
    for migration in catalog["migration"]:
        if not 25 < migration["version"] <= 164:
            continue
        for step in migration["steps"]:
            if (step["kind"] == "sql" and step.get("engine", "postgres") == "postgres"
                    and step["scope"] != "upgrade_only"):
                yield (DB / step["file"]).read_text()


def run(image):
    if not (12 <= len(image) <= 64 and all(c in "0123456789abcdef" for c in image)):
        raise ValueError("expected a cached image ID")
    before = "\n".join(schema_through_164())
    upgrade = (DB / "migrations/0165_tracker_rule_webrtc/postgres.sql").read_text()
    sql = before + """
    INSERT INTO tracker_rules(id, name, dht, created_at_ms, updated_at_ms)
      VALUES (1, 'inherited', false, 1, 1), (2, 'locked', true, 2, 2);
    INSERT INTO tracker_rule_hosts(pattern,rule_id,position) VALUES ('tracker.invalid',2,0);
    """ + upgrade + """
    DO $$ BEGIN
        IF (SELECT count(*) FROM tracker_rules WHERE webrtc IS NULL) <> 2
        THEN RAISE EXCEPTION 'existing rules did not inherit the global switch'; END IF;
    END $$;
    UPDATE tracker_rules SET webrtc=false, bound='{"locked":["webrtc"]}' WHERE id=2;
    INSERT INTO settings(key,value) VALUES ('torrent.webrtc','true'),('torrent.stun_server','');
    """
    command = """
        set -eu
        dir=$(mktemp -d)
        initdb -A trust -D "$dir" >/dev/null
        pg_ctl -D "$dir" -o "-k /tmp -c listen_addresses='' " -l "$dir/log" -w start
        psql -Xq -h /tmp -v ON_ERROR_STOP=1
        pg_ctl -D "$dir" -l "$dir/log" -w restart
        psql -Xq -h /tmp -v ON_ERROR_STOP=1 <<'VERIFY'
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM tracker_rules WHERE id=1 AND webrtc IS NULL AND NOT dht)
            OR NOT EXISTS (SELECT FROM tracker_rules t JOIN tracker_rule_hosts h ON t.id=h.rule_id
                WHERE h.pattern='tracker.invalid' AND t.dht AND NOT t.webrtc
                AND t.bound::jsonb->'locked' ? 'webrtc')
            OR NOT EXISTS (SELECT FROM settings WHERE key='torrent.webrtc' AND value='true')
            OR NOT EXISTS (SELECT FROM settings WHERE key='torrent.stun_server' AND value='')
            THEN RAISE EXCEPTION 'WebRTC settings or rules lost on restart'; END IF;
        END $$;
VERIFY
        pg_ctl -D "$dir" -w stop
    """
    subprocess.run(["podman", "run", "--rm", "-i", "--network=none", "--pull=never",
                    "--user=postgres", "--cap-drop=all", "--security-opt=no-new-privileges",
                    "--entrypoint=sh", image, "-c", command], input=sql, text=True, check=True)


def application(image, binary):
    case = "webrtc_settings_and_bound_rule_survive_reopening"
    cases = subprocess.check_output([binary, "--list", case], text=True)
    if any(f"::{name}: test" not in cases for name in [case, "postgres_" + case]):
        raise ValueError("missing a save and reopen test in the supplied test binary")
    # The only host endpoint is a Unix socket in a private temporary directory.
    # Each connection is carried over stdio to the fixture's internal loopback.
    podman = ["podman", "run", "--rm", "--network=none", "--pull=never",
              "--user=postgres", "--cap-drop=all", "--security-opt=no-new-privileges",
              "--entrypoint=sh", "-di", image, "-c", "exec cat"]
    container = subprocess.check_output(podman, text=True).strip()
    try:
        subprocess.run(["podman", "exec", container, "sh", "-ec", """
            initdb -A trust -D /tmp/testdb >/dev/null
            pg_ctl -D /tmp/testdb -o "-k /tmp -c listen_addresses=127.0.0.1" -l /tmp/log -w start
            command -v nc
        """], check=True)

        failed = threading.Event()

        class Connection(socketserver.BaseRequestHandler):
            def handle(self):
                result = subprocess.run(
                    ["podman", "exec", "-i", container, "nc", "127.0.0.1", "5432"],
                    stdin=self.request, stdout=self.request, check=False,
                )
                # A pool can drop its end while the relay is flushing the last reply.
                if result.returncode not in (0, -signal.SIGPIPE):
                    failed.set()

        with tempfile.TemporaryDirectory(dir="/tmp") as directory:
            socket = f"{directory}/.s.PGSQL.5432"
            with socketserver.ThreadingUnixStreamServer(socket, Connection) as adapter:
                server = threading.Thread(target=adapter.serve_forever)
                server.start()
                try:
                    host = directory.replace("/", "%2F")
                    url = f"postgresql://postgres@{host}/postgres?sslmode=disable"
                    env = dict(os.environ, WEAVER_TEST_POSTGRES_URL=url)
                    subprocess.run([binary, case, "--nocapture"], env=env, check=True)
                finally:
                    adapter.shutdown()
                    server.join()
        if failed.is_set():
            raise RuntimeError("PostgreSQL fixture relay failed")
    finally:
        subprocess.run(["podman", "rm", "--force", container], check=True)


if __name__ == "__main__":
    run(sys.argv[1])
    if len(sys.argv) == 3:
        application(sys.argv[1], sys.argv[2])
