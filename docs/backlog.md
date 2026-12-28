# Backlog

Ideas that are out of scope for the current milestone.

## Contract changes without an ADR

On 2026-12-28 the owner had the open contract questions settled directly in
`contracts.md` (sections 1, 3, 4, 7 and 11) and in phase 1 tasks 4.1 and 4.3, without
ADRs. The one behaviour decision: a repeated idempotent request counts against the rate
limit and the daily quota.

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
