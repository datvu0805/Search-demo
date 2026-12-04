package com.demo.indexer.migration;

import com.demo.indexer.backfill.BackfillRunner;
import com.demo.indexer.dlq.DlqService;
import com.demo.indexer.init.IndexInitializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Migration live-switch sang index versioned mới (Task 3, soft-delete-live-switch).
 * <p>
 * Luồng {@code start(version)}: pre-check (version/target-trống) → tạo index
 * (qua {@code IndexInitializer.createVersionedIndex}, tái dùng) → bật dual-write
 * → backfill back-to-back (qua {@code BackfillRunner.execute}, KHÔNG sửa nó;
 * khi bean vắng mặt — profile thường — ghi chú và đi tiếp, operator chạy
 * backfill riêng) → lag-gate K vòng + count compare → switch atomic cả 2 alias
 * (qua {@code IndexInitializer.switchAliasesTo}, tái dùng) → tắt dual-write →
 * giữ index cũ (vN-1, không xóa).
 * <p>
 * Dual-write idempotent nhờ version-guard Painless sẵn có (không thêm dedup).
 * Verify fail thì GIỮ dual-write bật để target tiếp tục bắt kịp; operator sửa
 * lag rồi {@code start} lại. {@code abort()} tắt dual-write bất cứ lúc nào.
 * {@code rollback(version)} switch alias về index cũ (fail loud nếu chưa có).
 */
@Service
public class MigrationService {

    private static final Logger log = LoggerFactory.getLogger(MigrationService.class);

    /** Ngưỡng lag default 100, env {@code MIGRATION_LAG_THRESHOLD} override. */
    static int lagThreshold() {
        return envInt("MIGRATION_LAG_THRESHOLD", 100);
    }

    /** Số vòng lag-gate liên tiếp default K=3, env {@code MIGRATION_LAG_ROUNDS} override. */
    static int lagRounds() {
        return envInt("MIGRATION_LAG_ROUNDS", 3);
    }

    private static int envInt(String name, int def) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return def;
        }
        try {
            return Integer.parseInt(raw.strip());
        } catch (NumberFormatException e) {
            log.warn("[migration] {}='{}' khong phai so, dung default {}", name, raw, def);
            return def;
        }
    }

    /** Trạng thái migration (Task 4 poll qua {@code GET /api/migration/status}). */
    public enum State {
        IDLE, IN_PROGRESS, DONE, FAILED, ABORTED, ROLLED_BACK
    }

    /**
     * Shape status cho Task 4 drive end-to-end: state/version/target/dual-write/
     * lag/counts/số vòng đạt/message.
     */
    public record MigrationStatus(
            State state,
            String version,
            String targetIndex,
            String dualWriteTarget,
            long lag,
            long sourceCount,
            long targetCount,
            int consecutiveOk,
            int requiredRounds,
            String message) {
    }

    private final IndexInitializer initializer;
    private final ElasticsearchOperations es;
    private final co.elastic.clients.elasticsearch.ElasticsearchClient client;
    private final DlqService dlqService;

    /**
     * Target dual-write: null = tắt. {@code ProductIndexService} đọc qua
     * {@link #getDualWriteTarget()} và fan-out mọi write khi bật.
     */
    private final AtomicReference<String> dualWriteTarget = new AtomicReference<>();

    /** Backfill runner (chỉ có bean khi chạy profile {@code backfill}); vắng thì skip có ghi chú. */
    private volatile BackfillRunner backfillRunner;

    /** Shadow-verifier (optional bean); VANG MAT -> verify FAILED, CHAN switch (fail-closed). */
    private volatile ShadowVerifier shadowVerifier;

    private volatile State state = State.IDLE;
    private volatile String version;
    private volatile String target;
    private volatile long lag = -1;
    private volatile long sourceCount = -1;
    private volatile long targetCount = -1;
    private volatile int consecutiveOk;
    private volatile String message = "chua chay migration";
    private volatile boolean abortRequested;
    private volatile long verifyIntervalMs = 1000;

    @Autowired
    public MigrationService(
            IndexInitializer initializer,
            ElasticsearchOperations es,
            co.elastic.clients.elasticsearch.ElasticsearchClient client,
            DlqService dlqService) {
        this.initializer = initializer;
        this.es = es;
        this.client = client;
        this.dlqService = dlqService;
    }

    @Autowired(required = false)
    public void setBackfillRunner(BackfillRunner backfillRunner) {
        this.backfillRunner = backfillRunner;
    }

    @Autowired(required = false)
    public void setShadowVerifier(ShadowVerifier shadowVerifier) {
        this.shadowVerifier = shadowVerifier;
    }

    /** Test chỉnh nhịp nghỉ giữa các vòng verify (default 1000ms). */
    void setVerifyIntervalMs(long ms) {
        this.verifyIntervalMs = ms;
    }

    /** Target dual-write hiện tại, null = tắt. */
    public String getDualWriteTarget() {
        return dualWriteTarget.get();
    }

    public synchronized MigrationStatus status() {
        return new MigrationStatus(state, version, target, dualWriteTarget.get(),
                lag, sourceCount, targetCount, consecutiveOk, lagRounds(), message);
    }

    /**
     * Chạy full flow migration sang version mới (đồng bộ trên thread gọi).
     * Verify fail → state FAILED nhưng GIỮ dual-write để target bắt kịp.
     * <p>
     * Chỉ giữ monitor trong guard ngắn đầu hàm (chống double-start qua
     * compare-and-set state); phần blocking (backfill + verify sleeps) chạy
     * KHÔNG giữ lock để abort() từ thread khác luôn vào được và
     * {@code abortRequested} (volatile) được start nhìn thấy trong vòng lặp.
     */
    public MigrationStatus start(String version) throws Exception {
        final String targetIndex;
        final String v;
        synchronized (this) {
            if (state == State.IN_PROGRESS) {
                throw new IllegalStateException("[migration] migration dang chay (version " + this.version + ")");
            }
            String norm = version == null ? "" : version.strip();
            if (norm.isEmpty()) {
                throw new IllegalArgumentException("[migration] version trong");
            }
            v = norm;
            // Normalize ONCE qua indexNameFor ("v3"/"3" -> products-v3).
            targetIndex = IndexInitializer.indexNameFor(v);
            this.state = State.IN_PROGRESS;
            this.version = v;
            this.target = targetIndex;
            this.abortRequested = false;
            this.consecutiveOk = 0;
            this.lag = -1;
            this.sourceCount = -1;
            this.targetCount = -1;
        }

        // Pre-check: target phải trống (từ chối ghi đè index đã có dữ liệu).
        if (targetExists(targetIndex) && countOf(targetIndex) > 0) {
            return fail("target " + targetIndex + " da co du lieu, TU CHOI (chon version moi)");
        }
        initializer.createVersionedIndex(v);
        dualWriteTarget.set(targetIndex);
        log.info("[migration] start version={} target={}: dual-write BAT", v, targetIndex);

        try {
            // Backfill back-to-back (KHÔNG sửa BackfillRunner).
            BackfillRunner b = this.backfillRunner;
            if (b != null) {
                BackfillRunner.BackfillResult r = b.execute(0L, false, targetIndex);
                this.message = "backfill xong streamed=" + r.streamed()
                        + " written=" + r.written() + " lastId=" + r.lastId();
                log.info("[migration] {}", message);
            } else {
                this.message = "dual-write bat, backfill chay rieng (profile backfill), khong doi";
            }

            // Lag-gate K vòng liên tiếp + count compare.
            int rounds = lagRounds();
            int threshold = lagThreshold();
            int ok = 0;
            int maxAttempts = rounds * 2 + 1;
            for (int attempt = 0; attempt < maxAttempts && ok < rounds; attempt++) {
                if (abortRequested) {
                    dualWriteTarget.set(null);
                    return mark(State.ABORTED, "bi abort giua chung (truoc switch, alias cu nguyen ven)");
                }
                this.lag = currentLag();
                this.sourceCount = countOf(IndexInitializer.WRITE_ALIAS);
                this.targetCount = countOf(targetIndex);
                boolean pass = lag >= 0 && lag <= threshold
                        && sourceCount >= 0 && targetCount >= 0 && targetCount >= sourceCount;
                ok = pass ? ok + 1 : 0;
                this.consecutiveOk = ok;
                log.info("[migration] verify vong {}/{} lag={} (nguong {}) source={} target={} {}",
                        attempt + 1, maxAttempts, lag, threshold, sourceCount, targetCount,
                        pass ? "OK" : "CHUA DAT");
                if (ok < rounds) {
                    sleepBetweenRounds();
                    if (abortRequested) {
                        dualWriteTarget.set(null);
                        return mark(State.ABORTED, "bi abort giua chung (truoc switch, alias cu nguyen ven)");
                    }
                }
            }
            if (ok < rounds) {
                return mark(State.FAILED, "verify khong dat sau " + maxAttempts + " vong"
                        + " (lag=" + lag + " nguong=" + threshold
                        + " source=" + sourceCount + " target=" + targetCount
                        + ", can " + rounds + " vong lien tiep) — GIU dual-write de target bat kip");
            }

            // Shadow-verify (Task 4): diff top-N pid 2 alias; lech -> FAILED,
            // CHAN switch, GIU dual-write. Bean vang mat -> FAILED fail-closed.
            // Purge KHONG nam trong flow switch.
            ShadowVerifier sv = this.shadowVerifier;
            if (sv != null) {
                ShadowVerifier.ShadowReport rep;
                try {
                    rep = sv.verify(IndexInitializer.WRITE_ALIAS, targetIndex);
                } catch (Exception e) {
                    return mark(State.FAILED, "shadow-verify loi: " + e.getMessage()
                            + " — CHAN switch, GIU dual-write de target bat kip");
                }
                if (!rep.passed()) {
                    StringBuilder sb = new StringBuilder("shadow-verify lech ")
                            .append(rep.mismatches().size()).append("/").append(rep.total())
                            .append(" query (top-").append(ShadowVerifier.topN()).append(")");
                    for (ShadowVerifier.QueryDiff d : rep.mismatches()) {
                        sb.append(" [").append(d.query()).append(": ")
                                .append(d.sourceTop()).append(" vs ").append(d.targetTop())
                                .append(" fields=").append(d.fields()).append("]");
                    }
                    return mark(State.FAILED, sb + " — CHAN switch, GIU dual-write de target bat kip");
                }
                this.message = "shadow-verify khop " + rep.total() + "/" + rep.total()
                        + " query top-" + ShadowVerifier.topN();
            } else {
                // Fail-closed: thieu ShadowVerifier bean thi KHONG switch.
                return mark(State.FAILED, "shadow-verifier bean vang mat, KHONG switch (fail-closed)"
                        + " — GIU dual-write de target bat kip");
            }

            // Cutover atomic + health-check (tái dùng, không viết lại).
            initializer.switchAliasesTo(targetIndex);
            dualWriteTarget.set(null);
            return mark(State.DONE, "switch alias -> " + targetIndex + " xong, dual-write TAT, giu index cu");
        } catch (Exception e) {
            return mark(State.FAILED, "migration loi: " + e.getMessage() + " — GIU dual-write, alias cu nguyen ven");
        }
    }

    /**
     * Hủy migration: chỉ set cờ volatile {@code abortRequested} + tắt dual-write
     * optimistically, KHÔNG giữ monitor (để abort từ REST thread luôn vào
     * được trong khi {@code start()} đang block ở thread khác). Start là bên
     * quyết định cuối: khi thấy cờ trong vòng lặp, start tự clear dual-write
     * lần nữa (idempotent) rồi chuyển ABORTED. Clear ở đây race-safe vì start
     * chỉ set target MỘT lần lúc mở đầu, không bao giờ set lại sau đó.
     * No-op khi đã DONE/IDLE (không lùi state terminal về ABORTED).
     */
    public MigrationStatus abort() {
        State s = state;
        if (s == State.DONE || s == State.IDLE) {
            return status();
        }
        abortRequested = true;
        dualWriteTarget.set(null);
        return mark(State.ABORTED, "da abort, dual-write TAT, alias giu nguyen");
    }

    /**
     * Rollback: switch cả 2 alias về index của version cũ (fail loud nếu index
     * chưa tồn tại), tắt dual-write. Từ chối khi migration đang IN_PROGRESS
     * (không switch giữa chừng — abort trước rồi hãy rollback).
     */
    public synchronized MigrationStatus rollback(String version) throws Exception {
        if (state == State.IN_PROGRESS) {
            throw new IllegalStateException("[migration] migration dang chay (version " + this.version
                    + "), KHONG rollback giua chung — abort truoc roi hay rollback");
        }
        String v = version == null ? "" : version.strip();
        if (v.isEmpty()) {
            throw new IllegalArgumentException("[migration] rollback version trong");
        }
        String targetIndex = IndexInitializer.indexNameFor(v);
        if (!targetExists(targetIndex)) {
            throw new IllegalStateException("[migration] rollback target " + targetIndex
                    + " khong ton tai, KHONG switch (fail loud)");
        }
        initializer.switchAliasesTo(targetIndex);
        dualWriteTarget.set(null);
        this.version = v;
        this.target = targetIndex;
        return mark(State.ROLLED_BACK, "rollback alias -> " + targetIndex + " xong, dual-write TAT");
    }

    private synchronized MigrationStatus mark(State s, String msg) {
        this.state = s;
        this.message = msg;
        log.info("[migration] {}: {}", s, msg);
        return status();
    }

    private MigrationStatus fail(String msg) {
        return mark(State.FAILED, msg);
    }

    /**
     * Nghỉ giữa các vòng verify theo từng nhịp ngắn (50ms) để abort giữa
     * sleep được start nhìn thấy promptly thay vì ngủ hết cả interval dài.
     */
    private void sleepBetweenRounds() {
        if (verifyIntervalMs <= 0) {
            return;
        }
        long remaining = verifyIntervalMs;
        while (remaining > 0 && !abortRequested) {
            try {
                Thread.sleep(Math.min(50, remaining));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                abortRequested = true;
                return;
            }
            remaining -= 50;
        }
    }

    private boolean targetExists(String targetIndex) {
        try {
            return es.indexOps(IndexCoordinates.of(targetIndex)).exists();
        } catch (Exception e) {
            log.info("[migration] khong kiem tra duoc target {}: {}", targetIndex, e.getMessage());
            return false;
        }
    }

    /**
     * Tổng lag = consumer lag 2 topic CDC + tồn đọng DLQ. Lag âm (unknown, ES/
     * Kafka hiccup) → coi như vô cực để verify gate rớt (fail-closed).
     */
    long currentLag() {
        try {
            DlqService.LagReport report = dlqService.lag();
            long total = report.dlqPending();
            for (long v : report.consumerLag().values()) {
                if (v < 0) {
                    return Long.MAX_VALUE;
                }
                total += v;
            }
            return total;
        } catch (Exception e) {
            log.info("[migration] khong doc duoc lag: {}", e.getMessage());
            return Long.MAX_VALUE;
        }
    }

    /** Đếm doc trong index (lỗi → -1, verify gate rớt). */
    long countOf(String index) {
        try {
            var resp = client.count(c -> c.index(index));
            return resp == null ? -1 : resp.count();
        } catch (Exception e) {
            log.info("[migration] khong dem duoc {}: {}", index, e.getMessage());
            return -1;
        }
    }
}
