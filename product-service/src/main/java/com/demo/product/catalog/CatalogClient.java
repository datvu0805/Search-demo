package com.demo.product.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Client gọi catalog-service để kiểm tra slug danh mục/thương hiệu.
 * <p>
 * - Chủ sở hữu master data là catalog-service; product-service chỉ lưu slug,
 *   nên tạo/sửa SP phải hỏi catalog trước (fail-fast, tránh lưu rác rồi
 *   search mới phát hiện filter không ra).
 * - Catalog unreachable (chưa lên, mạng lỗi) thì cho qua + log WARN
 *   (fail-open hạ tầng, fail-closed nghiệp vụ): demo không đứng hình vì
 *   1 service phụ, nhưng slug lạ đã xác minh thì chặn cứng 400.
 */
@Component
public class CatalogClient {

    private static final Logger log = LoggerFactory.getLogger(CatalogClient.class);
    private static final java.net.http.HttpClient HTTP = java.net.http.HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String baseUrl;

    public CatalogClient() {
        String env = System.getenv("CATALOG_HTTP_URL");
        this.baseUrl = (env == null || env.isBlank()) ? "http://localhost:8085" : env;
    }

    /** Ném 400 nếu slug đã xác minh là không tồn tại; catalog lỗi thì bỏ qua. */
    public void requireValid(String category, String brand) {
        Boolean categoryValid = null;
        Boolean brandValid = null;
        try {
            StringBuilder url = new StringBuilder(baseUrl).append("/api/catalog/validate?");
            if (category != null && !category.isBlank()) {
                url.append("category=").append(enc(category.strip())).append("&");
            }
            if (brand != null && !brand.isBlank()) {
                url.append("brand=").append(enc(brand.strip())).append("&");
            }
            var req = java.net.http.HttpRequest.newBuilder(URI.create(url.toString()))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build();
            var resp = HTTP.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                log.warn("[catalog] validate tra {} (bo qua kiem tra)", resp.statusCode());
                return;
            }
            JsonNode node = MAPPER.readTree(resp.body());
            categoryValid = node.path("categoryValid").asBoolean(true);
            brandValid = node.path("brandValid").asBoolean(true);
        } catch (Exception e) {
            log.warn("[catalog] khong goi duoc validate (bo qua kiem tra): {}", e.getMessage());
            return;
        }
        if (Boolean.FALSE.equals(categoryValid)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Danh muc khong ton tai trong catalog: " + category);
        }
        if (Boolean.FALSE.equals(brandValid)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Thuong hieu khong ton tai trong catalog: " + brand);
        }
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }
}
