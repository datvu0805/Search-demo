package com.demo.indexer.init;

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tạo index `products` kèm analyzer tiếng Việt (CocCoc tokenizer) nếu chưa có.
 * <p>
 * - Chạy lúc khởi động, TRƯỚC khi Kafka listener consume (runner chạy trước SmartLifecycle),
 *   nên doc đầu tiên đã được phân tích đúng ngay từ đầu.
 * - Index đã tồn tại thì chỉ đảm bảo alias, không ghi đè mapping.
 *   Đổi mapping = xóa index rồi restart.
 * - Học từ e-commerce (SearchIndexes + IndexDefinition): trỏ mọi đọc/ghi qua
 *   alias {@code products-read} để sau này đổi mapping zero-downtime
 *   (tạo index mới + switch alias), và hỗ trợ synonym index-time qua env
 *   {@code SEARCH_SYNONYMS_LINES} (các rule cách nhau bằng {@code |},
 *   mỗi rule dạng {@code dtdd, dien thoai, smartphone}).
 */
@Component
public class IndexInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(IndexInitializer.class);

    /** Alias đọc/ghi chuẩn: sau này reindex chỉ cần switch alias, không sửa code. */
    public static final String READ_ALIAS = "products-read";
    private static final String INDEX = "products";

    private final ElasticsearchOperations es;
    private final ObjectMapper mapper = new ObjectMapper();

    public IndexInitializer(ElasticsearchOperations es) {
        this.es = es;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        var indexOps = es.indexOps(ProductDocument.class);
        if (!indexOps.exists()) {
            Map<String, Object> settings = buildSettings();
            Document mapping = Document.parse(read("es/products-mapping.json"));
            boolean created = indexOps.create(settings, mapping);
            log.info("[es] tao index products (vietnamese analyzer): {}", created);
        } else {
            log.info("[es] index products da ton tai, giu nguyen mapping");
        }
        ensureAlias();
    }

    /**
     * Dựng settings: đọc file JSON rồi, nếu có env SEARCH_SYNONYMS_LINES,
     * gắn thêm filter synonym_graph index-time (đổi synonym = xóa index + restart).
     */
    private Map<String, Object> buildSettings() throws Exception {
        Map<String, Object> settings = mapper.readValue(
                read("es/products-settings.json"), new TypeReference<>() {
                });
        List<String> synonyms = loadSynonyms();
        if (synonyms.isEmpty()) {
            return settings;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");
        if (analysis == null) {
            return settings;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> analyzer = (Map<String, Object>) analysis.get("analyzer");
        @SuppressWarnings("unchecked")
        Map<String, Object> viFold = (Map<String, Object>) analyzer.get("vi_fold");
        List<String> filters = new ArrayList<>(List.of("lowercase", "asciifolding", "vi_synonym"));
        Map<String, Object> newViFold = new LinkedHashMap<>(viFold);
        newViFold.put("filter", filters);
        Map<String, Object> newAnalyzer = new LinkedHashMap<>(analyzer);
        newAnalyzer.put("vi_fold", newViFold);
        Map<String, Object> newAnalysis = new LinkedHashMap<>(analysis);
        newAnalysis.put("analyzer", newAnalyzer);
        newAnalysis.put("filter", Map.of("vi_synonym",
                Map.of("type", "synonym_graph", "synonyms", synonyms)));
        Map<String, Object> result = new LinkedHashMap<>(settings);
        result.put("analysis", newAnalysis);
        log.info("[es] bat synonym index-time voi {} rule", synonyms.size());
        return result;
    }

    /** Mỗi rule 1 dòng 'a, b, c' (equivalent group), các rule cách nhau '|'. */
    private static List<String> loadSynonyms() {
        String raw = System.getenv("SEARCH_SYNONYMS_LINES");
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split("\\|"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    /** Đảm bảo alias products-read trỏ vào index products (ghi qua alias được). */
    private void ensureAlias() {
        try {
            var indexOps = es.indexOps(IndexCoordinates.of(INDEX));
            if (!indexOps.exists()) {
                return;
            }
            Map<String, ?> aliases = indexOps.getAliasesForIndex(INDEX);
            if (aliases != null && aliases.containsKey(READ_ALIAS)) {
                return;
            }
            var actions = new org.springframework.data.elasticsearch.core.index.AliasActions();
            actions.add(new org.springframework.data.elasticsearch.core.index.AliasAction.Add(
                    org.springframework.data.elasticsearch.core.index.AliasActionParameters.builder()
                            .withIndices(INDEX)
                            .withAliases(READ_ALIAS)
                            .build()));
            indexOps.alias(actions);
            log.info("[es] gan alias {} -> {}", READ_ALIAS, INDEX);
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
