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
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Tạo index `products` kèm analyzer tiếng Việt (CocCoc tokenizer) nếu chưa có.
 * <p>
 * - Chạy lúc khởi động, TRƯỚC khi Kafka listener consume (runner chạy trước SmartLifecycle),
 *   nên doc đầu tiên đã được phân tích đúng ngay từ đầu.
 * - Index đã tồn tại thì bỏ qua (không ghi đè mapping). Đổi mapping = xóa index rồi restart.
 */
@Component
public class IndexInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(IndexInitializer.class);

    private final ElasticsearchOperations es;
    private final ObjectMapper mapper = new ObjectMapper();

    public IndexInitializer(ElasticsearchOperations es) {
        this.es = es;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        var indexOps = es.indexOps(ProductDocument.class);
        if (indexOps.exists()) {
            log.info("[es] index products da ton tai, giu nguyen mapping");
            return;
        }
        Map<String, Object> settings = mapper.readValue(
                read("es/products-settings.json"), new TypeReference<>() {
                });
        Document mapping = Document.parse(read("es/products-mapping.json"));
        boolean created = indexOps.create(settings, mapping);
        log.info("[es] tao index products (vietnamese analyzer): {}", created);
    }

    private static String read(String path) throws Exception {
        try (var in = new ClassPathResource(path).getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
