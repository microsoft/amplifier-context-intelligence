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
# Deployed 6.13.0 build, before preview checkpoints. Not a moving tag.
PREVIOUS_RELEASE = "93f9b864dacd632f4811fabc65390e27331fef1f"
ADMIN = "retention-rollback-fixture-admin"
PRUNE = "/admin/blobs/prune"

WORKER = """
import asyncio
import json
import os
from pathlib import Path
import sys

import httpx

source, admin, prune, operation, preview_id = sys.argv[1:]
sys.path.insert(0, source)
sys.dont_write_bytecode = True

def deny_connect(event, args):
    if event in ("socket.connect", "socket.getaddrinfo"):
        raise AssertionError("Rollback fixture must not connect to an external service")

sys.addaudithook(deny_connect)
from context_intelligence_server import main, registry as registry_module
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

    async def execute_write(self, operation, *args, **kwargs):
        return await operation(self, *args, **kwargs)

    async def close(self):
        pass

    async def verify_connectivity(self):
        pass

main.build_neo4j_driver = lambda *args, **kwargs: Driver()
main.build_bounded_neo4j_driver = lambda *args, **kwargs: Driver()
# Per-session drainers use the registry's own lazily constructed driver.
registry_module.build_bounded_neo4j_driver = lambda *args, **kwargs: Driver()

if operation == "legacy-confirmed":
    from context_intelligence_server.retention_service import RetentionService
    original_save = RetentionService._save

    def save_then_exit(self):
        # Let the actual shipped implementation persist and fsync consent,
        # then simulate process loss before its first deletion. No synthetic
        # confirmed checkpoint or graceful-shutdown cancellation is involved.
        original_save(self)
        assert self.job["state"] == "running" and self.job["confirmed"]
        print(f"rollback_fixture_job_id={self.job['id']}", flush=True)
        os._exit(83)

    RetentionService._save = save_then_exit

async def run():
    app = main.create_asgi_app()
    async with main.app.router.lifespan_context(main.app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://rollback-fixture"
        ) as client:
            status = await client.get("/status")
            assert status.status_code == 200, status.text
            health = await client.get("/health")
            assert health.status_code == 200 and health.json()["status"] == "ok", health.text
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
            if operation.startswith("upgrade"):
                service = main.app.state.retention_service
                recovery = service._recovery_task
                assert recovery is not None
                await asyncio.wait_for(recovery, timeout=5)
                for endpoint in (prune, f"{prune}/{preview_id}"):
                    response = await client.get(endpoint, headers=headers)
                    if operation == "upgrade-malformed":
                        assert response.status_code == 503, response.text
                    else:
                        assert response.status_code == 200, response.text
                        job = response.json()
                        assert job["id"] == preview_id and job["confirmed"], job
                        assert job["state"] == "interrupted", job
                        assert job["report"]["deleted"] == 0, job
                # Old consent is never migrated or made startable by the new
                # default. Corruption must also fence admission of a fresh job.
                response = await client.post(
                    f"{prune}/{preview_id}/start",
                    json={"confirmation": "prune"}, headers=headers,
                )
                assert response.status_code == (
                    503 if operation == "upgrade-malformed" else 409
                ), response.text
                if operation == "upgrade-malformed":
                    response = await client.post(
                        prune, json={"older_than": "60d"}, headers=headers
                    )
                    assert response.status_code == 503, response.text
                assert service.task is None
                # Health remains live AFTER the background recovery outcome,
                # not merely before it has had a chance to read old state.
                for endpoint in ("/health", "/status"):
                    response = await client.get(endpoint)
                    assert response.status_code == 200, response.text
            elif operation == "unavailable":
                recovery = main.app.state.retention_service._recovery_task
                assert recovery is not None
                await asyncio.wait_for(recovery, timeout=5)
                response = await client.get(prune, headers=headers)
                assert response.status_code == 503, response.text
                assert "could not be recovered" in response.text
                # Use the authenticated serving app after restart. A disabled
                # prune endpoint must not disable durable event admission.
                data_key = main.get_settings().api_key  # fixture's data principal, not admin
                event = await client.post("/events", headers={"Authorization": f"Bearer {data_key}"}, json={
                    "event": "tool:post", "workspace": "fixture",
                    "data": {"session_id": "restart-ingest-fixture",
                             "timestamp": "2024-06-01T09:00:05+00:00",
                             "result": {"fixture": True}},
                })
                assert event.status_code == 202, event.text
                assert event.json()["status"] == "queued"
                session_id = event.json()["session_id"]
                assert await main.registry.queue_manager.pending_count(session_id) == 1
            elif operation in ("preview", "legacy-confirmed"):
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
                if operation == "legacy-confirmed":
                    response = await client.post(
                        f"{prune}/{job_id}/start",
                        json={"confirmation": "prune"}, headers=headers,
                    )
                    assert response.status_code == 202, response.text
                    await asyncio.sleep(5)
                    raise AssertionError("Release did not persist confirmed checkpoint")
                return job_id
            elif operation == "rollback":
                response = await client.get(f"{prune}/{preview_id}", headers=headers)
                assert response.status_code == 404, response.text

job_id = asyncio.run(run())
if job_id is not None:
    print(f"rollback_fixture_job_id={job_id}")
"""


@pytest.fixture
def release_server(tmp_path):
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

    def run(
        source, operation, preview_id="", *, startup_failure=False, expected_returncode=0
    ):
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
        if startup_failure:
            assert child.returncode != 0
            assert startup_failure in child.stderr
        else:
            assert child.returncode == expected_returncode, child.stdout + child.stderr
        return child.stdout

    # Both versions receive this SAME pre-upgrade configuration. In particular
    # no retention_resume configuration or inherited environment opt-in exists.
    assert "retention_resume" not in json.loads(config.read_text())
    return release, root, old_blob, payload, run


def fixture_job_id(output):
    [job_id] = [
        line.removeprefix("rollback_fixture_job_id=")
        for line in output.splitlines()
        if line.startswith("rollback_fixture_job_id=")
    ]
    return job_id


@pytest.mark.skipif(sys.platform != "linux", reason="Online retention uses Linux cursors")
@pytest.mark.timeout(90)
@pytest.mark.parametrize("state", ["ready-preview", "unsafe-existing", "access-denied"])
def test_release_reaches_status_after_unconfirmed_preview(release_server, state):
    release, root, old_blob, payload, run = release_server
    metadata = root / ".ci-blob-retention"
    if state != "ready-preview":
        metadata.mkdir()
        mode = 0 if state == "access-denied" else 0o755
        metadata.chmod(mode)
        identity = metadata.stat().st_ino
        try:
            failure = "RetentionError: Unsafe or replaced private expiry metadata directory"
            if state == "access-denied":
                if os.access(metadata, os.R_OK):
                    pytest.skip("fixture requires an unprivileged filesystem reader")
                failure = "PermissionError: [Errno 13]"
            run(release, "baseline", startup_failure=failure)
            run(REPO, "unavailable")
            assert metadata.stat().st_ino == identity
            assert metadata.stat().st_mode & 0o777 == mode
        finally:
            metadata.chmod(0o700)
        assert not list(metadata.iterdir())
        return

    run(release, "baseline")
    job_id = fixture_job_id(run(REPO, "preview"))
    # No checkpoint is edited or moved between stopping the candidate and
    # starting the previous server. The previous server must ignore the file.
    before = {p.name: p.read_bytes() for p in metadata.iterdir() if p.is_file()}
    run(release, "rollback", job_id)
    assert "current-job.json" not in before
    assert json.loads(before["current-preview.json"])["id"] == job_id
    assert {p.name: p.read_bytes() for p in metadata.iterdir() if p.is_file()} == before
    assert old_blob.read_bytes() == payload


@pytest.mark.skipif(sys.platform != "linux", reason="Online retention uses Linux cursors")
@pytest.mark.timeout(90)
@pytest.mark.parametrize("state", ["confirmed", "malformed-json", "malformed-report"])
def test_default_upgrade_over_release_persisted_state(release_server, state):
    release, root, old_blob, payload, run = release_server
    job_id = fixture_job_id(run(release, "legacy-confirmed", expected_returncode=83))
    checkpoint = root / ".ci-blob-retention" / "current-job.json"
    original = checkpoint.read_bytes()
    saved = json.loads(original)
    assert saved["version"] == 1 and saved["id"] == job_id
    assert saved["state"] == "running" and saved["confirmed"]
    assert saved["report"]["files"] == 1 and saved["report"]["deleted"] == 0
    assert old_blob.read_bytes() == payload

    if state == "malformed-json":
        checkpoint.write_bytes(original[:len(original) // 2])
    elif state == "malformed-report":
        saved["report"] = []
        checkpoint.write_text(json.dumps(saved))
    before = checkpoint.read_bytes()
    blobs_before = {p.relative_to(root): p.read_bytes() for p in root.glob("*/blobs/*")}
    operation = "upgrade" if state == "confirmed" else "upgrade-malformed"
    # A second new process proves interrupted stays interrupted and a malformed
    # checkpoint is not silently erased by the first startup/shutdown.
    for restart in range(2):
        run(REPO, operation, job_id)
        assert {
            p.relative_to(root): p.read_bytes() for p in root.glob("*/blobs/*")
        } == blobs_before
        after = checkpoint.read_bytes()
        if state == "confirmed":
            interrupted = json.loads(after)
            assert interrupted["state"] == "interrupted"
            assert interrupted["id"] == job_id and interrupted["confirmed"]
            assert interrupted["report"] == saved["report"]
            if restart == 1:
                assert after == before
        else:
            assert after == before
        before = after
