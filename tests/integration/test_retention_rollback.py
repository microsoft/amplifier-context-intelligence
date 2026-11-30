"""Cross-release startup regression on one disposable, unchanged blob root."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import time

import pytest


REPO = Path(__file__).resolve().parents[2]
# Released 6.13.0, before preview checkpoints. Do not use a moving branch.
PREVIOUS_RELEASE = "1622b48b05fcd93f935e5d55b962081a2c0cb229"
ADMIN = "retention-rollback-fixture-admin"
PRUNE = "/admin/blobs/prune"

WORKER = """
import asyncio
import json
from pathlib import Path
import sys

import httpx

source, admin, prune, operation, preview_id = sys.argv[1:]
sys.path.insert(0, source)
sys.dont_write_bytecode = True

def deny_connect(event, args):
    if event == "socket.connect":
        raise AssertionError("Rollback fixture must not connect to an external service")

sys.addaudithook(deny_connect)
from context_intelligence_server import main
assert Path(main.__file__).resolve().is_relative_to(Path(source))

class Driver:
    def session(self, *args, **kwargs):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def run(self, *args, **kwargs):
        return self

    async def consume(self):
        pass

    async def close(self):
        pass

    async def verify_connectivity(self):
        pass

main.build_neo4j_driver = lambda *args, **kwargs: Driver()
main.build_bounded_neo4j_driver = lambda *args, **kwargs: Driver()

async def run():
    app = main.create_asgi_app()
    async with main.app.router.lifespan_context(main.app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://rollback-fixture"
        ) as client:
            status = await client.get("/status")
            assert status.status_code == 200, status.text
            if operation == "baseline":
                return

            # /status can respond before identity initialization finishes.
            # Only the authenticated preview and rollback checks need readiness.
            async with asyncio.timeout(10):
                while not status.json()["identity_ready"]:
                    assert status.json()["identity_reason"] == "initializing", status.text
                    await asyncio.sleep(0.02)
                    status = await client.get("/status")
                    assert status.status_code == 200, status.text
            headers = {"Authorization": f"Bearer {admin}"}
            if operation == "preview":
                async with asyncio.timeout(10):
                    # Recovery may briefly gate maintenance, but not /status.
                    while True:
                        response = await client.post(
                            prune, json={"older_than": "60d"}, headers=headers
                        )
                        if response.status_code != 503:
                            break
                        await asyncio.sleep(0.02)
                    assert response.status_code == 202, response.text
                    job_id = response.json()["id"]
                    while True:
                        response = await client.get(f"{prune}/{job_id}", headers=headers)
                        assert response.status_code == 200, response.text
                        preview = response.json()
                        if preview["state"] == "ready":
                            break
                        assert preview["state"] == "previewing", preview
                        await asyncio.sleep(0.02)
                assert preview["report"]["files"] == 1, preview
                assert preview["report"]["deleted"] == 0 and not preview["confirmed"]
                return job_id
            elif operation == "rollback":
                response = await client.get(f"{prune}/{preview_id}", headers=headers)
                assert response.status_code == 404, response.text

job_id = asyncio.run(run())
if job_id is not None:
    print(f"rollback_fixture_job_id={job_id}")
"""


@pytest.mark.skipif(sys.platform != "linux", reason="Online retention uses Linux cursors")
@pytest.mark.timeout(90)
def test_release_reaches_status_after_unconfirmed_preview(tmp_path):
    # A separate process ensures the release cannot import candidate modules.
    archived = subprocess.check_output(
        ["git", "archive", PREVIOUS_RELEASE, "context_intelligence_server"],
        cwd=REPO,
        timeout=10,
    )
    release = tmp_path / "release"
    release.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archived)) as archive:
        archive.extractall(release, filter="data")

    root = tmp_path / "blobs"
    old_blob = root / "fixture-session" / "blobs" / "old.json"
    old_blob.parent.mkdir(parents=True)
    payload = b'{"fixture":true}'
    old_blob.write_bytes(payload)
    stamp = time.time() - 90 * 86400
    os.utime(old_blob, (stamp, stamp))

    config = tmp_path / "fixture-config.json"
    config.write_text(json.dumps({
        "neo4j_url": "bolt://fixture.invalid:1",
        "neo4j_password": "fixture-unused",
        "auth_mode": "static",
        "api_key": "retention-rollback-fixture-data",
        "admin_api_key": ADMIN,
        "blob_path": str(root),
        "queues_path": str(tmp_path / "state" / "queues"),
        "api_keys_store_path": str(tmp_path / "identity" / "keys.json"),
        "entra_identities_store_path": str(tmp_path / "identity" / "entra.json"),
        "log_path": str(tmp_path / "server.jsonl"),
        "recovery": {"enabled": False},
    }))

    def run(source, operation, preview_id=""):
        child = subprocess.run(
            [sys.executable, "-I", "-c", WORKER, str(source), ADMIN, PRUNE, operation, preview_id],
            cwd=tmp_path,
            env={
                "HOME": str(tmp_path),
                "TMPDIR": str(tmp_path),
                "AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_CONFIG_FILE": str(config),
            },
            capture_output=True,
            text=True,
            timeout=25,
        )
        assert child.returncode == 0, child.stdout + child.stderr
        return child.stdout

    run(release, "baseline")
    [job_id] = [
        line.removeprefix("rollback_fixture_job_id=")
        for line in run(REPO, "preview").splitlines()
        if line.startswith("rollback_fixture_job_id=")
    ]
    metadata = root / ".ci-blob-retention"
    # No checkpoint is edited or moved between stopping the candidate and
    # starting the previous server. The previous server must ignore the file.
    before = {p.name: p.read_bytes() for p in metadata.iterdir() if p.is_file()}
    run(release, "rollback", job_id)
    assert "current-job.json" not in before
    assert json.loads(before["current-preview.json"])["id"] == job_id
    assert {p.name: p.read_bytes() for p in metadata.iterdir() if p.is_file()} == before
    assert old_blob.read_bytes() == payload