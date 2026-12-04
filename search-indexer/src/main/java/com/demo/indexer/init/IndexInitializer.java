package com.demo.indexer.init;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Conflicts;
import co.elastic.clients.elasticsearch._types.OpType;
import com.demo.indexer.document.ProductDocument;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.document.Document;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Migration mapping v1 ({@code products}) -> v2 ({@code products-v2}) zero-downtime.
 * <p>
 * - v2: synonym search-time ({@code vi_search}), field {@code brand_text},
 *   nested {@code attributes}. Đọc settings/mapping v2 từ resources (Task 1).
 * - Ghi (CDC) đi qua alias {@code products-write}; đọc qua alias {@code products-read}.
 *   Cả 2 alias trỏ index versioned mục tiêu ({@code ES_INDEX_VERSION}, mặc định v2).
 * - Reindex v1->v2 dùng {@code op_type=create} nên rerunnable: doc nào CDC đã
 *   ghi mới hơn thì giữ nguyên, không bị bản cũ ghi đè.
 * - Index v1 giữ lại, không xóa trong code.
 */
@Component
public class IndexInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(IndexInitializer.class);

    /** Alias đọc chuẩn: switch sang vN khi migration xong. */
    public static final String READ_ALIAS = "products-read";
    /** Alias ghi chuẩn: CDC/service luôn ghi qua alias này, không ghi thẳng index. */
    public static final String WRITE_ALIAS = "products-write";
    private static final String INDEX_V1 = "products";
    /**
     * Phiên bản index mục tiêu, đọc từ env {@code ES_INDEX_VERSION}, mặc định
     * {@code "2"}. Task 1 ở yên v2 (không tạo v3, không cắt alias thật sang
     * version mới) — override env chỉ dùng cho flow version mới sau này.
     */
    static String resolveTargetVersion() {
        String v = System.getenv("ES_INDEX_VERSION");
        return (v == null || v.isBlank()) ? "2" : v.strip();
    }

    /** Tên index theo version: {@code products-vN} (chấp nhận cả {@code "v3"}/{@code "3"}). */
    public static String indexNameFor(String version) {
        return "products-v" + stripVPrefix(version);
    }

    /**
     * Chuẩn hóa version: bỏ tiền tố {@code v} (để {@code "v3"}/{@code "3"}
     * cùng ra {@code products-v3}). Mọi caller dùng chung qua
     * {@code indexNameFor} thay vì normalize riêng lẻ.
     */
    private static String stripVPrefix(String version) {
        String v = version == null ? "" : version.strip();
        if ((v.startsWith("v") || v.startsWith("V")) && v.length() > 1) {
            return v.substring(1);
        }
        return v;
    }

    /**
     * File mapping theo version: {@code es/products-mapping-v{N}.json} nếu có,
     * fallback file cũ {@code es/products-mapping.json} (v1/v2 chưa tách file).
     */
    static String mappingResourceFor(String version) {
        String v = stripVPrefix(version);
        String candidate = "es/products-mapping-v" + v + ".json";
        if (!v.isEmpty() && new ClassPathResource(candidate).exists()) {
            return candidate;
        }
        return "es/products-mapping.json";
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        String version = resolveTargetVersion();
        String target = indexNameFor(version);
        try {
            createVersionedIndex(version);
            // Rerun an toàn: v1 còn doc mà vN chưa có (restart giữa chừng) thì copy tiếp.
            // Switch alias CHỈ khi reindex thành công — reindex fail mà switch là mất catalog.
            if (!reindexV1toV2(target)) {
                log.error("[es] reindex {} -> {} that bai, GIU NGUYEN alias cu (khong switch). Se thu lai o restart sau.",
                        INDEX_V1, target);
                return;
            }
            switchAliasesTo(target);
        } catch (Exception e) {
            // Degrade-and-continue: transient ES hiccup lúc deploy không được crash
            // cả Spring context (mất toàn bộ CDC). Phục vụ tiếp trên alias cũ;
            // restart sau sẽ thử migration lại.
            log.error("[es] migration that bai, phuc vu tren alias cu, se thu lai o restart sau: {}",
                    e.getMessage(), e);
        }
    }

    /**
     * Tạo index versioned nếu chưa có (dùng đúng settings v2 hiện tại —
     * synonym search-time — + mapping hiện tại). Package-visible để Task 3
     * tái dùng khi backfill version mới.
     * <p>
     * Ghi chú ngưỡng lag cho flow version mới sau này: LAG_THRESHOLD default
     * 100, K=3 (chỉ dùng khi dual-write/backfill version mới — lần này chỉ
     * đảm bảo alias, không cần vòng chờ lag).
     */
    public void createVersionedIndex(String version) throws Exception {
        String index = indexNameFor(version);
        var ops = es.indexOps(IndexCoordinates.of(index));
        if (!ops.exists()) {
            String mappingResource = mappingResourceFor(version);
            Map<String, Object> settings = buildSettings();
            Document mapping = Document.parse(read(mappingResource));
            boolean created = ops.create(settings, mapping);
            log.info("[es] tao index {} (mapping {}): {}", index, mappingResource, created);
        } else {
            log.info("[es] index {} da ton tai, giu nguyen mapping (fingerprint={})",
                    index, mappingFingerprint());
        }
    }

    /**
     * Fingerprint ops cua mapping hien tai trong resources (12 ky tu dau
     * SHA-256 cua {@code es/products-mapping.json}): khi tai dung index cu,
     * log cho thay code dang mang mapping nao de drift hien ro. Best-effort
     * (doc loi -> "unknown"), khong doi hanh vi.
     */
    private static String mappingFingerprint() {
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(read("es/products-mapping.json").getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(12);
            for (int i = 0; i < 6; i++) {
                sb.append(String.format("%02x", digest[i]));
            }
            return sb.toString();
        } catch (Exception e) {
            return "unknown";
        }
    }

    private final ElasticsearchOperations es;
    private final ElasticsearchClient client;
    private final ObjectMapper mapper = new ObjectMapper();

    public IndexInitializer(ElasticsearchOperations es, ElasticsearchClient client) {
        this.es = es;
        this.client = client;
    }

    /**
     * Dựng settings v2: đọc file JSON rồi bơm rule synonym (mặc định từ
     * {@code es/synonyms-default.txt} trong resources, env
     * {@code SEARCH_SYNONYMS_LINES} ghi đè khi có — các rule cách nhau {@code |}).
     * Đổi rule = sửa file/env rồi tạo index mới (không reindex vì synonym ở search-time).
     */
    private Map<String, Object> buildSettings() throws Exception {
        Map<String, Object> settings = mapper.readValue(
                read("es/products-settings.json"), new TypeReference<>() {
                });
        List<String> synonyms = loadSynonyms();
        @SuppressWarnings("unchecked")
        Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");
        if (analysis == null) {
            return settings;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> filter = (Map<String, Object>) analysis.get("filter");
        Map<String, Object> newFilter = new LinkedHashMap<>(filter != null ? filter : Map.of());
        newFilter.put("vi_synonym", Map.of("type", "synonym_graph", "synonyms", synonyms));
        Map<String, Object> newAnalysis = new LinkedHashMap<>(analysis);
        newAnalysis.put("filter", newFilter);
        Map<String, Object> result = new LinkedHashMap<>(settings);
        result.put("analysis", newAnalysis);
        log.info("[es] synonym search-time voi {} rule", synonyms.size());
        return result;
    }

    /** Env ghi đè file mặc định; file rỗng/mất thì synonym rỗng (search vẫn chạy). */
    private static List<String> loadSynonyms() {
        String raw = System.getenv("SEARCH_SYNONYMS_LINES");
        if (raw != null && !raw.isBlank()) {
            return Arrays.stream(raw.split("\\|")).map(String::trim)
                    .filter(s -> !s.isEmpty()).toList();
        }
        try (var in = new ClassPathResource("es/synonyms-default.txt").getInputStream()) {
            String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return Arrays.stream(text.split("\\R")).map(String::trim)
                    .filter(s -> !s.isEmpty()).toList();
        } catch (Exception e) {
            log.warn("[es] khong doc duoc synonyms-default.txt: {}", e.getMessage());
            return List.of();
        }
    }

    /**
     * Copy v1 -> v2, doc đã có thì bỏ qua (giữ bản CDC mới nhất).
     * <p>
     * - Script backfill {@code brand_text} từ {@code brand} cho doc cũ (v1 không
     *   có field này) — query brand mới tính điểm được ngay sau migration.
     * - Trả về false khi copy lỗi hoặc v2 thiếu doc so với v1 (caller KHÔNG
     *   switch alias, ném lỗi để restart thử lại, giữ nguyên đường đọc cũ).
     */
    private boolean reindexV1toV2(String target) {
        try {
            var v1Ops = es.indexOps(IndexCoordinates.of(INDEX_V1));
            if (!v1Ops.exists()) {
                log.info("[es] khong co index {}, bo qua reindex", INDEX_V1);
                return true;
            }
            var resp = client.reindex(r -> r
                    .conflicts(Conflicts.Proceed)
                    .source(s -> s.index(INDEX_V1))
                    .dest(d -> d.index(target).opType(OpType.Create))
                    .script(s -> s.inline(i -> i.source(
                            "if (ctx._source.brand != null) { ctx._source.brand_text = ctx._source.brand }"))));
            log.info("[es] reindex {} -> {} xong: created={} conflicts={}",
                    INDEX_V1, target, resp.created(), resp.versionConflicts());
            if (!resp.failures().isEmpty()) {
                log.error("[es] reindex co {} failures, KHONG switch alias: {}",
                        resp.failures().size(), resp.failures().stream().limit(3).toList());
                return false;
            }
            long v1Count = countOf(INDEX_V1);
            long v2Count = countOf(target);
            if (v1Count >= 0 && v2Count >= 0 && v2Count < v1Count) {
                log.error("[es] target thieu doc (v1={} target={}), KHONG switch alias", v1Count, v2Count);
                return false;
            }
            return true;
        } catch (Exception e) {
            log.error("[es] reindex that bai, KHONG switch alias: {}", e.getMessage());
            return false;
        }
    }

    private long countOf(String index) {
        try {
            return client.count(c -> c.index(index)).count();
        } catch (Exception e) {
            log.warn("[es] khong dem duoc {}: {}", index, e.getMessage());
            return -1;
        }
    }

    /**
     * Gán cả 2 alias (đọc + ghi) -> index mục tiêu trong CÙNG một actions
     * batch (atomic): gỡ khỏi MỌI index đang giữ alias rồi add cả 2 alias
     * vào target (v1 / vN-1 / index test cũ không bị kẹt 2-alias).
     * <p>
     * Public từ Task 3 để {@code MigrationService} tái dùng cho cutover /
     * rollback (cùng 1 batch + health-check, không viết lại).
     */
    public void switchAliasesTo(String target) {
        try {
            var targetOps = es.indexOps(IndexCoordinates.of(target));
            if (!targetOps.exists()) {
                throw new IllegalStateException("[es] target index " + target
                        + " khong ton tai, KHONG the gan alias (fail loud)");
            }
            targetOps.alias(buildAliasSwitchActions(currentAliasIndices(), target));
            log.info("[es] gan alias {} + {} -> {}", READ_ALIAS, WRITE_ALIAS, target);
            // Health-check: cả 2 alias phải trỏ target thật, không thì fail loud (giữ đọc cũ).
            boolean readOk = client.indices().existsAlias(e -> e.name(READ_ALIAS).index(target)).value();
            boolean writeOk = client.indices().existsAlias(e -> e.name(WRITE_ALIAS).index(target)).value();
            if (!readOk || !writeOk) {
                throw new IllegalStateException("[es] alias " + READ_ALIAS + "/" + WRITE_ALIAS
                        + " khong tro " + target + " sau khi gan");
            }
        } catch (Exception e) {
            log.warn("[es] khong gan duoc alias {}: {}", READ_ALIAS, e.getMessage());
            throw new IllegalStateException("[es] alias switch that bai, GIU NGUYEN duong doc cu", e);
        }
    }

    /**
     * Dung batch chuyen alias (pure, package-visible de test): gỡ cả 2 alias
     * khỏi MỌI index đang giữ (trừ target) rồi add cả 2 vào target — caller
     * gửi đi trong MỘT lần gọi {@code alias()} duy nhất.
     */
    static org.springframework.data.elasticsearch.core.index.AliasActions buildAliasSwitchActions(
            java.util.Set<String> currentIndices, String target) {
        var actions = new org.springframework.data.elasticsearch.core.index.AliasActions();
        for (String idx : currentIndices) {
            if (idx.equals(target)) {
                continue;
            }
            for (String alias : java.util.List.of(READ_ALIAS, WRITE_ALIAS)) {
                actions.add(new org.springframework.data.elasticsearch.core.index.AliasAction.Remove(
                        org.springframework.data.elasticsearch.core.index.AliasActionParameters.builder()
                                .withIndices(idx)
                                .withAliases(alias)
                                .build()));
            }
        }
        for (String alias : java.util.List.of(READ_ALIAS, WRITE_ALIAS)) {
            actions.add(new org.springframework.data.elasticsearch.core.index.AliasAction.Add(
                    org.springframework.data.elasticsearch.core.index.AliasActionParameters.builder()
                            .withIndices(target)
                            .withAliases(alias)
                            .build()));
        }
        return actions;
    }

    /**
     * Mọi index hiện giữ ít nhất 1 trong 2 alias (best-effort: alias chưa tồn
     * tại -> coi như rỗng, không chặn switch).
     */
    private java.util.Set<String> currentAliasIndices() {
        java.util.Set<String> out = new java.util.LinkedHashSet<>();
        for (String alias : java.util.List.of(READ_ALIAS, WRITE_ALIAS)) {
            final String name = alias;
            try {
                var resp = client.indices().getAlias(g -> g.name(name));
                if (resp.result() != null) {
                    out.addAll(resp.result().keySet());
                }
            } catch (Exception e) {
                log.debug("[es] khong doc duoc alias {} (coi nhu chua co): {}", name, e.getMessage());
            }
        }
        return out;
    }

    private static String read(String path) throws Exception {
        try (var in = new ClassPathResource(path).getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
