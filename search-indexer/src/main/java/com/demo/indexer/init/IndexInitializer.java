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
 * - Ghi (CDC) đi thẳng vào v2 từ bản này; đọc qua alias {@code products-read}.
 * - Reindex v1->v2 dùng {@code op_type=create} nên rerunnable: doc nào CDC đã
 *   ghi mới hơn thì giữ nguyên, không bị bản cũ ghi đè.
 * - Index v1 giữ lại, không xóa trong code.
 */
@Component
public class IndexInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(IndexInitializer.class);

    /** Alias đọc chuẩn: switch sang v2 khi migration xong. */
    public static final String READ_ALIAS = "products-read";
    private static final String INDEX_V1 = "products";
    private static final String INDEX_V2 = "products-v2";

    private final ElasticsearchOperations es;
    private final ElasticsearchClient client;
    private final ObjectMapper mapper = new ObjectMapper();

    public IndexInitializer(ElasticsearchOperations es, ElasticsearchClient client) {
        this.es = es;
        this.client = client;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        var v2Ops = es.indexOps(IndexCoordinates.of(INDEX_V2));
        if (!v2Ops.exists()) {
            Map<String, Object> settings = buildSettings();
            Document mapping = Document.parse(read("es/products-mapping.json"));
            boolean created = v2Ops.create(settings, mapping);
            log.info("[es] tao index {} (mapping v2, synonym search-time): {}", INDEX_V2, created);
            reindexV1toV2();
        } else {
            log.info("[es] index {} da ton tai, giu nguyen mapping", INDEX_V2);
            // Rerun an toàn: v1 còn doc mà v2 chưa có (restart giữa chừng) thì copy tiếp.
            reindexV1toV2();
        }
        switchAliasToV2();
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

    /** Copy v1 -> v2, doc đã có thì bỏ qua (giữ bản CDC mới nhất). */
    private void reindexV1toV2() {
        try {
            var v1Ops = es.indexOps(IndexCoordinates.of(INDEX_V1));
            if (!v1Ops.exists()) {
                log.info("[es] khong co index {}, bo qua reindex", INDEX_V1);
                return;
            }
            var resp = client.reindex(r -> r
                    .conflicts(Conflicts.Proceed)
                    .source(s -> s.index(INDEX_V1))
                    .dest(d -> d.index(INDEX_V2).opType(OpType.Create)));
            log.info("[es] reindex {} -> {} xong: created={} conflicts={}",
                    INDEX_V1, INDEX_V2, resp.created(), resp.versionConflicts());
        } catch (Exception e) {
            log.warn("[es] reindex that bai: {}", e.getMessage());
        }
    }

    /** Alias products-read -> v2 (gỡ khỏi v1 nếu có). */
    private void switchAliasToV2() {
        try {
            var v2Ops = es.indexOps(IndexCoordinates.of(INDEX_V2));
            if (!v2Ops.exists()) {
                return;
            }
            var actions = new org.springframework.data.elasticsearch.core.index.AliasActions();
            // Chỉ gỡ v1 khi v1 tồn tại — remove index không tồn tại làm cả batch alias fail.
            try {
                if (es.indexOps(IndexCoordinates.of(INDEX_V1)).exists()) {
                    actions.add(new org.springframework.data.elasticsearch.core.index.AliasAction.Remove(
                            org.springframework.data.elasticsearch.core.index.AliasActionParameters.builder()
                                    .withIndices(INDEX_V1)
                                    .withAliases(READ_ALIAS)
                                    .build()));
                }
            } catch (Exception e) {
                log.debug("[es] bo qua kiem tra alias v1: {}", e.getMessage());
            }
            actions.add(new org.springframework.data.elasticsearch.core.index.AliasAction.Add(
                    org.springframework.data.elasticsearch.core.index.AliasActionParameters.builder()
                            .withIndices(INDEX_V2)
                            .withAliases(READ_ALIAS)
                            .build()));
            v2Ops.alias(actions);
            log.info("[es] gan alias {} -> {}", READ_ALIAS, INDEX_V2);
        } catch (Exception e) {
            log.warn("[es] khong gan duoc alias {}: {}", READ_ALIAS, e.getMessage());
        }
    }

    private static String read(String path) throws Exception {
        try (var in = new ClassPathResource(path).getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
