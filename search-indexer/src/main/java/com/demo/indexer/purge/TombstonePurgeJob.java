package com.demo.indexer.purge;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.DeleteByQueryRequest;
import co.elastic.clients.json.JsonData;
import com.demo.indexer.init.IndexInitializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Purge tombstone soft-delete (Task 4, soft-delete-live-switch).
 * <p>
 * Xoa doc co {@code deleted_at < now - retention} khoi index live.
 * Retention default 30 ngay, env {@code TOMBSTONE_RETENTION_DAYS} override.
 * Chay dinh ky (default moi 24h, property
 * {@code tombstone.purge.interval.ms} override). Purge KHONG chan switch —
 * chi don rac nen sau migration, doc het han tu bien mat dan.
 */
@Component
public class TombstonePurgeJob {

    private static final Logger log = LoggerFactory.getLogger(TombstonePurgeJob.class);

    /** Retention default 30 ngay, env {@code TOMBSTONE_RETENTION_DAYS} override. */
    public static long retentionDays() {
        String raw = System.getenv("TOMBSTONE_RETENTION_DAYS");
        if (raw == null || raw.isBlank()) {
            return 30;
        }
        try {
            long v = Long.parseLong(raw.strip());
            return v < 1 ? 30 : v;
        } catch (NumberFormatException e) {
            log.warn("[purge] TOMBSTONE_RETENTION_DAYS='{}' khong phai so, dung default 30", raw);
            return 30;
        }
    }

    /** Cutoff: doc co deleted_at TRUOC moc nay thi xoa. */
    public static Instant cutoffFor(Instant now, long retentionDays) {
        return now.minus(Duration.ofDays(retentionDays));
    }

    private final ElasticsearchClient client;

    public TombstonePurgeJob(ElasticsearchClient client) {
        this.client = client;
    }

    /** Cutoff hien tai (= now - retention). */
    public Instant cutoff() {
        return cutoffFor(Instant.now(), retentionDays());
    }

    /** Request xoa tombstone het han (seam rieng de test assert index + range). */
    DeleteByQueryRequest buildRequest(String index, Instant cutoff) {
        return DeleteByQueryRequest.of(b -> b.index(index)
                .query(q -> q.range(r -> r.field("deleted_at").lt(JsonData.of(cutoff.toString())))));
    }

    /** Lich chay dinh ky; loi chi log, khong crash app. */
    @Scheduled(fixedDelayString = "${tombstone.purge.interval.ms:86400000}")
    public void scheduled() {
        try {
            purge();
        } catch (Exception e) {
            log.warn("[purge] loi dinh ky: {}", e.getMessage());
        }
    }

    /**
     * Xoa tombstone het han khoi index live, tra ve so doc da xoa (log count).
     */
    public long purge() throws Exception {
        Instant c = cutoff();
        var resp = client.deleteByQuery(b -> b.index(IndexInitializer.WRITE_ALIAS)
                .query(buildRequest(IndexInitializer.WRITE_ALIAS, c).query()));
        long n = resp.deleted();
        log.info("[purge] xoa {} tombstone deleted_at < {} (retention {}d) trong {}",
                n, c, retentionDays(), IndexInitializer.WRITE_ALIAS);
        return n;
    }
}
