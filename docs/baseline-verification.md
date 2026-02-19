# Baseline Verification — Full Platform Branch

This baseline checklist validates that the branch is ready to start or continue full-platform extension work.

## 1) Repository and Build Baseline

- [ ] Repository clones cleanly
- [ ] `./gradlew tasks` lists expected service modules
- [ ] `./gradlew test` passes at baseline for existing modules

## 2) Local Runtime Baseline

- [ ] `make infra-up` starts Postgres and Kafka broker locally
- [ ] Kafka UI/Console is reachable
- [ ] Existing service(s) can boot against local infra

## 3) Contract Baseline

- [ ] Topic names and key conventions are documented in `README.md`
- [ ] Event envelope fields (`eventId`, `occurredAt`, `schemaVersion`, `eventType`, `applicationId`) are documented
- [ ] Reliability patterns (outbox, idempotency, DLT) are documented

## 4) Documentation Baseline

- [ ] `README.md` reflects full platform scope
- [ ] `ARCHITECTURE.md` reflects service boundaries and flow
- [ ] `docs/ARCHITECTURE.md` reflects detailed design
- [ ] `TODO.md` reflects current implementation plan

## Notes

Record environment-specific blockers (for example, Docker daemon unavailability) directly in this file when running baseline checks.
