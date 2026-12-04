# Task 3 report — `BackfillRunner` (profile `backfill`, dry-run, resume theo id)

## Starting state found
- `git log --oneline -3`: `82f872c` (HEAD), `b86f5a6`, `235a5b5` — no new commits since Task 2
  fixup; no `BackfillRunner.java` existed (main dir `backfill/` absent).
- Prior implementer left ONLY the untracked test
  `search-indexer/src/test/java/com/demo/indexer/backfill/BackfillRunnerTest.java`
  (3 tests, mock stream 3 product + mock bulk stock). Test was read as-is and kept
  UNCHANGED — main class was built to satisfy it; no discrepancy vs brief found.
- Verified Task 1 signature in code: `IndexInitializer.createVersionedIndex(String)`
  is **package-visible in `com.demo.indexer.init`** — NOT callable from
  `com.demo.indexer.backfill` without modifying `IndexInitializer` (forbidden).
  Resolution documented below (local `ensureTargetIndex`, same resources).

## What was built
- NEW `search-indexer/src/main/java/com/demo/indexer/backfill/BackfillRunner.java`
  (`@Component`, `@Profile("backfill")`, implements `ApplicationRunner`):
  - `execute(long fromId, boolean dryRun, String targetIndex)` — resume loop:
    `StreamRequest{last_id, page_size=100}` until empty page (Task 2 stub names
    used verbatim), `GetStocks` bulk per 100 ids, bulk `es.save(docs, coords)`
    per page (real-run) or count-only (dry-run, zero ES writes). Logs
    `last_id` checkpoint per batch. Returns `record BackfillResult(streamed,
    written, lastId)`.
  - Doc mapping: id/pid, name/description/searchText/nameNoaccent(+stripAccents),
    brand/brandText (blank→null), attributes JSON string→nested [{name,value}],
    category, stock + stockByWarehouse (blank warehouse→`"kho-chinh"`,
    `inStock=qty>0`), productVersion/stockVersion/updatedAt from
    `updated_at_millis`.
    price arrives as proto `double` — treated as index data only, Postgres stays authoritative.
  - `run()` reads `BACKFILL_TARGET_VERSION` (default `"2-test"`),
    `BACKFILL_DRY_RUN` (default true; only `"false"` writes),
    `BACKFILL_FROM_ID` (default 0); refuses real-run into protected targets
    (`products`, `products-v2`, `products-read`, `products-write`); ensures
    target index then delegates to `execute()`.
  - `ensureTargetIndex()`: `es.indexOps.exists()` check, else create with the
    SAME `es/products-settings.json` + `es/products-mapping.json` resources
    `IndexInitializer` uses (fallback: bare `create()`). `execute()` itself never
    touches `indexOps` (keeps unit test mock-safe).
  - `static targetIndexFor(version)` — strips one leading `v`/`V`, prefixes
    `products-v` (`"v2-test"` and `"2-test"` → `"products-v2-test"`).
  - Spring wiring: 1-arg `@Autowired` ctor (stubs via `@GrpcClient` fields) +
    3-arg ctor used by the test; strict-stub safe (loop always re-fetches until
    empty page, consuming both stubbed pages).
- Test file committed as found (was untracked), no edits.

## Tests + results (TDD evidence)
- Step 1/2 (failing test): pre-existing untracked test served as the red step —
  no main class existed, so it could not compile/pass before this task.
- Step 4: `mvn -o -pl search-indexer test` → **22 run, 0 failures, 0 errors —
  BUILD SUCCESS**, incl. `BackfillRunnerTest` 3/3
  (dryRun counts 3 + `verify(es, never()).save(...)`; realRun 1 bulk save of 3;
  `targetIndexFor` normalization) plus all 19 pre-existing tests green.
- Maven: cached `~/.m2/wrapper/dists/apache-maven-3.9.16/.../bin/mvn` (`-o`), Java 21.

## Dry-run status
- **NOT run live — no local ES**: `curl http://localhost:9200` → connection
  refused (nothing listening); product/inventory services also not running here.
- Exact command to try when ES + gRPC services are up (from repo root):
  `SPRING_PROFILES_ACTIVE=backfill BACKFILL_TARGET_VERSION=v2-test BACKFILL_DRY_RUN=true BACKFILL_FROM_ID=0 mvn -pl search-indexer spring-boot:run`
  (needs ES `localhost:9200`, inventory gRPC `:9090`, product gRPC `:9091`),
  then compare printed `streamed=` with `SELECT COUNT(*)` on products.

## SHAs
- BASE (before changes): `82f872c3a7cc36ab8d093fb9a64c99ba3b320732`
- HEAD (code+test commit): `e3e977f43c91322962d94863097830a15c8371a3`
  (this report file committed separately on top).

## Files changed
- A `search-indexer/src/main/java/com/demo/indexer/backfill/BackfillRunner.java`
- A `search-indexer/src/test/java/com/demo/indexer/backfill/BackfillRunnerTest.java` (pre-existing, committed unchanged)
- A `.superpowers/sdd/versioned-index-backfill/task-3-report.md` (this file)

## Exact run command
- `mvn -o -pl search-indexer test` (with cached Maven on PATH; full module suite)

## Self-review
- Brief compliance: profile-gated runner, env-driven target/dry-run/from-id,
  keyset resume loop, batch-100 stock + bulk ES, per-batch `last_id` log,
  no alias switching, protected-target write guard — all present.
- Constraints kept: `IndexInitializer`, `ProductIndexService`, protos, servers
  untouched; one-line price comment at indexing site present.
- Deliberate deviation (documented, forced): `createVersionedIndex` reuse was
  impossible without widening its visibility (package-private in `init`);
  `ensureTargetIndex` replicates its resource-based creation instead of
  duplicating logic by hand. If follow-up prefers direct reuse, make
  `createVersionedIndex`/`indexNameFor` public in a Task 1 file touch.
- No `@GrpcClient` constructor-param magic — field injection + dual ctors, so
  both Spring runtime and the mock-based test wire correctly.

## Issues / concerns
- Live dry-run + ES count comparison still owed (blocked: no local ES in this env).
- `ensureTargetIndex` skips the synonym-env override (`SEARCH_SYNONYMS_LINES`)
  that `IndexInitializer.buildSettings` applies — backfill test index gets
  file-default synonyms; acceptable for `v2-test`, must not be used for prod.
- No Spring-context test for the `backfill` profile wiring (`@GrpcClient`
  field injection path) — covered only by unit ctor; verify on first live run.
