# Backlog

Ideas that are out of scope for the current milestone.

## Contract questions for the owner

Places where `docs/design/contracts.md` is silent or wrong. The code does what is noted
here; the contracts were not edited. Decide each, then update the contracts.

1. **§7 is wrong about `is_global`.** In Python 3.13 it is `True` for multicast
   (`224.0.0.1`, `ff02::1`), site-local (`fec0::1`) and NAT64 (`64:ff9b::a00:1`)
   addresses. The code also rejects multicast, reserved and site-local ones.
2. **§1 omits `TRUSTED_PROXY_CIDRS`**, which §11 relies on. Added to `Settings` and
   `.env.example`.
3. **§3 lists no code for 405, 500 or other framework errors.** The code uses
   `method_not_allowed`, `internal_error` and `bad_request`.
4. **§4 `malformed_record` dead letters** have no delivery, message or endpoint ID. Those
   fields are optional and `null` then, and such a record has no key.
5. **§3 does not give the shape of `GET /v1/endpoints`.** It returns `{"data": [...]}`,
   not paginated.
6. **§3 lists only `GET /dashboard`.** Its script and style are served from
   `/dashboard/dashboard.js` and `/dashboard/dashboard.css`.
7. **§11 does not say what counts.** A repeated idempotent request counts against the
   limits; a request that fails validation does not count against the message limits.
8. **Plan task 4.3 expects `version` in `/healthz`**, which §3 fixes as `{"status":"ok"}`.
   The version is in `/openapi.json` (`info.version`).

## Owner work left in phase 1

1. `src/yizhan/delivery/backoff.py`: delete the `xfail` marker in
   `tests/unit/test_backoff.py`, then make B1–B6 pass.
2. `src/yizhan/delivery/worker.py` (`handle_record`, then `run`): delete the `xfail`
   marker in `tests/integration/test_worker_handle_record.py`, then make W1–W13 pass.
3. Delete the `profiles: ["worker"]` line in `compose.yaml`; then `uv run pytest -m e2e`
   stops skipping R1–R3 and C1–C2 (C1 needs the dead-letter publish, task 3.2).
4. Run `scripts/kill_worker_test.sh` and keep its output for ADR-003.
5. ADR-001 (data model), ADR-002 (Kafka or PostgreSQL as the queue), ADR-003 (when to
   commit offsets), ADR-004 (where retry timing lives, and failing open). Questions are in
   `docs/learning/phase1-guide.md`.
6. Deploy (`docs/runbooks/deploy-aws.md`), run the Deploy workflow, add the live URL to
   the README, tag `v0.1.0`, draft `docs/resume-notes.md`.
7. The self-check questions of every milestone.

## Later

- Tests sometimes failed to start Testcontainers' cleanup container ("port 8080 is not
  available"); `tests/conftest.py` now retries. Revisit when upgrading Testcontainers.
