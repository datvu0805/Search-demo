package com.demo.indexer.migration;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Shadow-verify truoc live-switch (Task 4, soft-delete-live-switch).
 * <p>
 * Chay N query mau (copy noi dung {@code search-relevance-cases.json} sang
 * {@code shadow-queries.json} trong resources indexer) tren ca 2 alias
 * (source song song target), diff top-N pid theo dung thu tu. Bat ky lech
 * nao -> {@link ShadowReport#passed()} = false, {@code MigrationService}
 * CHAN switch (giu dual-write de target bat kip).
 * <p>
 * Mac dinh: 20 query, diff top-5 pid (env {@code SHADOW_QUERY_COUNT} /
 * {@code SHADOW_TOP_N} override).
 */
@Service
public class ShadowVerifier {

    private static final Logger log = LoggerFactory.getLogger(ShadowVerifier.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    /** So query mau mac dinh 20, env {@code SHADOW_QUERY_COUNT} override. */
    public static int queryLimit() {
        return envInt("SHADOW_QUERY_COUNT", 20);
    }

    /** So pid so sanh mac dinh top-5, env {@code SHADOW_TOP_N} override. */
    public static int topN() {
        return envInt("SHADOW_TOP_N", 5);
    }

    private static int envInt(String name, int def) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return def;
        }
        try {
            return Integer.parseInt(raw.strip());
        } catch (NumberFormatException e) {
            log.warn("[shadow] {}='{}' khong phai so, dung default {}", name, raw, def);
            return def;
        }
    }

    /** Chay 1 query tren 1 index, tra ve top-N pid theo dung thu tu. */
    @FunctionalInterface
    public interface TopPidSearcher {
        List<String> topPids(String index, String query, int topN) throws Exception;
    }

    /** Tra ve tap id (trong tap cho truoc) dang la tombstone tren index. */
    @FunctionalInterface
    public interface TombstoneResolver {
        Set<String> tombstoned(String index, Collection<String> ids) throws Exception;
    }

    /** 1 query lech giua 2 alias. */
    public record QueryDiff(String query, List<String> sourceTop, List<String> targetTop,
                            List<String> fields) {
    }

    /** Ket qua shadow-verify: rong mismatches = khop het. */
    public record ShadowReport(int total, List<QueryDiff> mismatches) {
        public boolean passed() {
            return mismatches.isEmpty();
        }
    }

    private final TopPidSearcher searcher;
    private final TombstoneResolver resolver;
    private final List<String> queries;

    @Autowired
    public ShadowVerifier(ElasticsearchClient client) {
        this(defaultSearcher(client), defaultResolver(client), loadQueries());
    }

    /** Test-only: tiem searcher/resolver/queries gia. */
    ShadowVerifier(TopPidSearcher searcher, TombstoneResolver resolver, List<String> queries) {
        this.searcher = searcher;
        this.resolver = resolver;
        this.queries = List.copyOf(queries);
    }

    /**
     * Doc query mau tu classpath {@code shadow-queries.json} (copy noi dung
     * {@code search-relevance-cases.json}, lay field {@code q}).
     */
    public static List<String> loadQueries() {
        try (InputStream in = new ClassPathResource("shadow-queries.json").getInputStream()) {
            JsonNode root = JSON.readTree(in);
            List<String> out = new ArrayList<>();
            for (JsonNode node : root) {
                String q = node.path("q").asText("");
                if (!q.isBlank()) {
                    out.add(q);
                }
            }
            return out;
        } catch (Exception e) {
            log.warn("[shadow] khong doc duoc shadow-queries.json: {}", e.getMessage());
            return List.of();
        }
    }

    /**
     * Giai thich lech top-N giua 2 alias duoi dang label trong
     * {@code details.fields[]}: id rot khoi target-top ma la tombstone ->
     * {@code "deleted"}; id rot ma khong phai tombstone -> {@code "missing"};
     * id thua ben target -> {@code "extra"}. Label {@code "deleted"} duoc
     * GIU NGUYEN (khong loc mat) de phan biet xoa mem voi mat du lieu.
     */
    public static List<String> diffFields(List<String> sourceTop, List<String> targetTop,
                                          Set<String> tombstonedIds) {
        Set<String> fields = new LinkedHashSet<>();
        for (String id : sourceTop) {
            if (!targetTop.contains(id)) {
                fields.add(tombstonedIds.contains(id) ? "deleted" : "missing");
            }
        }
        for (String id : targetTop) {
            if (!sourceTop.contains(id)) {
                fields.add("extra");
            }
        }
        return new ArrayList<>(fields);
    }

    /**
     * Chay shadow-verify: moi query lay top-N pid 2 ben, so dung thu tu.
     * Query list rong -> fail-closed (nem loi, caller chuyen FAILED, chan switch).
     */
    public ShadowReport verify(String sourceIndex, String targetIndex) throws Exception {
        if (queries.isEmpty()) {
            throw new IllegalStateException("[shadow] khong co query mau, KHONG switch (fail-closed)");
        }
        int n = topN();
        List<String> qs = queries.subList(0, Math.min(queryLimit(), queries.size()));
        List<QueryDiff> bad = new ArrayList<>();
        for (String q : qs) {
            List<String> s = searcher.topPids(sourceIndex, q, n);
            List<String> t = searcher.topPids(targetIndex, q, n);
            if (!s.equals(t)) {
                Set<String> tomb;
                try {
                    Set<String> union = new LinkedHashSet<>(s);
                    union.addAll(t);
                    tomb = resolver.tombstoned(targetIndex, union);
                } catch (Exception e) {
                    log.info("[shadow] khong resolve tombstone cho '{}': {}", q, e.getMessage());
                    tomb = Set.of();
                }
                bad.add(new QueryDiff(q, List.copyOf(s), List.copyOf(t), diffFields(s, t, tomb)));
                log.info("[shadow] LECH '{}': source={} target={}", q, s, t);
            }
        }
        log.info("[shadow] {}/{} query khop top-{} ({} vs {})",
                qs.size() - bad.size(), qs.size(), n, sourceIndex, targetIndex);
        return new ShadowReport(qs.size(), List.copyOf(bad));
    }

    private static TopPidSearcher defaultSearcher(ElasticsearchClient client) {
        return (index, q, topN) -> {
            var resp = client.search(
                    s -> s.index(index).size(topN)
                            .query(qq -> qq.bool(b -> b
                                    .must(m -> m.multiMatch(mm -> mm.query(q)
                                            .fields("searchText^3", "name^2", "brand_text")))
                                    .filter(f -> f.bool(bb -> bb
                                            .mustNot(mn -> mn.exists(e -> e.field("deleted_at"))))))),
                    Map.class);
            List<String> out = new ArrayList<>();
            for (var hit : resp.hits().hits()) {
                out.add(hit.id());
            }
            return out;
        };
    }

    private static TombstoneResolver defaultResolver(ElasticsearchClient client) {
        return (index, ids) -> {
            Set<String> out = new LinkedHashSet<>();
            for (String id : ids) {
                try {
                    var g = client.get(gg -> gg.index(index).id(id), Map.class);
                    if (g.found() && g.source() != null && g.source().get("deleted_at") != null) {
                        out.add(id);
                    }
                } catch (Exception e) {
                    log.info("[shadow] khong GET {}/{}: {}", index, id, e.getMessage());
                }
            }
            return out;
        };
    }
}
