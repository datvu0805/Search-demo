package com.demo.indexer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Chạy THẬT cả 2 Painless script trên ES 8.7.0 (đúng image
 * {@code elasticsearch/Dockerfile} đang pin) qua update+upsert: compile lỗi,
 * dot-access sai trên source map hay ép kiểu số sai lộ ngay ở đây thay vì
 * nổ production lúc CDC chạy.
 * <p>
 * Không Docker (VD CI nhẹ) thì skip qua assumption, không fail build.
 */
class EsUpdateScriptsContainerTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();

    private static final ElasticsearchContainer ES =
            new ElasticsearchContainer(
                    DockerImageName.parse("docker.elastic.co/elasticsearch/elasticsearch:8.7.0")
                            .asCompatibleSubstituteFor("docker.elastic.co/elasticsearch/elasticsearch"))
                    .withEnv("discovery.type", "single-node")
                    .withEnv("xpack.security.enabled", "false")
                    .withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m");

    private static String base;

    @BeforeAll
    static void startEs() {
        // docker-java (testcontainers 1.21.3) mặc định gọi API v1.32, daemon
        // Docker ≥29 từ chối (400). Pin 1.41 trước khi DockerClientFactory init:
        // daemon nào chạy được image ES 8.x cũng đều hỗ trợ (Docker 20.10+, 2020).
        System.setProperty("api.version", "1.41");
        assumeTrue(DockerClientFactory.instance().isDockerAvailable(),
                "Docker unavailable — skipping live ES script test");
        ES.start();
        base = "http://" + ES.getHttpHostAddress();
    }

    @AfterAll
    static void stopEs() {
        if (DockerClientFactory.instance().isDockerAvailable() && ES.isRunning()) {
            ES.stop();
        }
    }

    @Test
    void productScript_updatesFieldsAndGuardsStaleVersion() throws Exception {
        String idx = "scripts-product";
        put(idx, "{}");
        put(idx + "/_doc/p1?refresh", JSON.writeValueAsString(Map.of(
                "name", "Old", "productVersion", 1,
                "stock", 5, "stockVersion", 9,
                "stockByWarehouse", List.of(Map.of("warehouseId", "kho-a", "qty", 5, "inStock", true)))));

        Map<String, Object> params = EsUpdateScripts.productParams(
                "New", "d", "s", "n", "sony", "sony",
                List.of(), 100.0, "audio", 2, Instant.ofEpochMilli(1700000000000L));
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE, params,
                Map.of("pid", "p1")));

        Map<String, Object> doc = getSource(idx + "/_doc/p1");
        assertThat(doc.get("name")).isEqualTo("New");
        assertThat(((Number) doc.get("price")).doubleValue()).isEqualTo(100.0);
        assertThat(((Number) doc.get("productVersion")).longValue()).isEqualTo(2);
        assertThat(((Number) doc.get("updatedAt")).longValue()).isEqualTo(1700000000000L);
        // Nhóm stock không động đậy.
        assertThat(((Number) doc.get("stock")).intValue()).isEqualTo(5);
        assertThat(((Number) doc.get("stockVersion")).longValue()).isEqualTo(9);

        // Event cũ (pv=1) tới trễ -> noop, giữ bản pv=2.
        Map<String, Object> stale = EsUpdateScripts.productParams(
                "STALE", "d", "s", "n", "sony", "sony",
                List.of(), 1.0, "audio", 1, Instant.ofEpochMilli(1L));
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE, stale, null));
        assertThat(getSource(idx + "/_doc/p1").get("name")).isEqualTo("New");
    }

    @Test
    void stockScript_mergesWarehouseAndGuardsStaleVersion() throws Exception {
        String idx = "scripts-stock";
        put(idx, "{}");
        put(idx + "/_doc/p1?refresh", JSON.writeValueAsString(Map.of(
                "name", "X", "productVersion", 2,
                "stock", 3, "stockVersion", 5,
                "stockByWarehouse", List.of(Map.of("warehouseId", "kho-a", "qty", 3, "inStock", true)))));

        // Sửa kho đã có: qty 3 -> 10, stock = 10.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.STOCK_SOURCE,
                EsUpdateScripts.stockParams("kho-a", 10, 6, Instant.ofEpochMilli(1700000001000L)), null));
        Map<String, Object> doc = getSource(idx + "/_doc/p1");
        assertThat(((Number) doc.get("stock")).intValue()).isEqualTo(10);
        assertThat(((Number) doc.get("stockVersion")).longValue()).isEqualTo(6);

        // Thêm kho mới: stock = 10 + 4 = 14.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.STOCK_SOURCE,
                EsUpdateScripts.stockParams("kho-b", 4, 7, Instant.ofEpochMilli(1700000002000L)), null));
        doc = getSource(idx + "/_doc/p1");
        assertThat(((Number) doc.get("stock")).intValue()).isEqualTo(14);
        assertThat(((Number) doc.get("stockVersion")).longValue()).isEqualTo(7);

        // Event cũ (sv=5, qty=999) tới trễ -> noop, stock giữ 14.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.STOCK_SOURCE,
                EsUpdateScripts.stockParams("kho-a", 999, 5, Instant.ofEpochMilli(1L)), null));
        assertThat(((Number) getSource(idx + "/_doc/p1").get("stock")).intValue()).isEqualTo(14);

        // Nhóm product không động đậy.
        assertThat(getSource(idx + "/_doc/p1").get("name")).isEqualTo("X");
        assertThat(((Number) getSource(idx + "/_doc/p1").get("productVersion")).longValue()).isEqualTo(2);
    }

    @Test
    void bothScripts_supportUpsertOnMissingDoc() throws Exception {
        String idx = "scripts-upsert";
        put(idx, "{}");

        post(idx + "/_update/p-new?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE,
                EsUpdateScripts.productParams("N", "d", "s", "n", "b", "b",
                        List.of(), 9.0, "c", 3, Instant.ofEpochMilli(1700000000000L)),
                Map.of("pid", "p-new", "productVersion", 3)));
        assertThat(getSource(idx + "/_doc/p-new").get("pid")).isEqualTo("p-new");

        post(idx + "/_update/s-new?refresh", updateBody(EsUpdateScripts.STOCK_SOURCE,
                EsUpdateScripts.stockParams("kho-a", 2, 4, Instant.ofEpochMilli(1700000001000L)),
                Map.of("pid", "s-new", "stock", 2, "stockVersion", 4)));
        assertThat(getSource(idx + "/_doc/s-new").get("pid")).isEqualTo("s-new");
    }

    @Test
    void deleteScript_setsTombstoneAndGuardsStaleDelete() throws Exception {
        String idx = "scripts-delete";
        put(idx, "{}");
        put(idx + "/_doc/p1?refresh", JSON.writeValueAsString(Map.of(
                "name", "Live", "productVersion", 100)));

        // Delete pv=200 (>= productVersion 100) -> tombstone.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.DELETE_SOURCE,
                EsUpdateScripts.deleteParams(200L, Instant.ofEpochMilli(200L)), null));
        Map<String, Object> doc = getSource(idx + "/_doc/p1");
        assertThat(((Number) doc.get("deleted_at")).longValue()).isEqualTo(200L);
        assertThat(((Number) doc.get("productVersion")).longValue()).isEqualTo(200L);

        // Delete cũ (pv=150) đến sau -> skip, tombstone giữ nguyên.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.DELETE_SOURCE,
                EsUpdateScripts.deleteParams(150L, Instant.ofEpochMilli(150L)), null));
        assertThat(((Number) getSource(idx + "/_doc/p1").get("deleted_at")).longValue())
                .isEqualTo(200L);
    }

    @Test
    void softDelete_staleStaysHiddenNewerResurrects() throws Exception {
        String idx = "scripts-tombstone";
        put(idx, "{}");
        put(idx + "/_doc/p1?refresh", JSON.writeValueAsString(Map.of(
                "name", "Live", "productVersion", 100,
                "stock", 3, "stockVersion", 5,
                "stockByWarehouse", List.of(Map.of("warehouseId", "kho-a", "qty", 3, "inStock", true)))));

        // Xóa ở pv=200.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.DELETE_SOURCE,
                EsUpdateScripts.deleteParams(200L, Instant.ofEpochMilli(200L)), null));

        // Event product cũ (pv=150) đến sau delete -> vẫn ẩn, không hồi sinh.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE,
                EsUpdateScripts.productParams("STALE", "d", "s", "n", null, null,
                        List.of(), 1.0, "c", 150L, Instant.ofEpochMilli(150L)), null));
        Map<String, Object> doc = getSource(idx + "/_doc/p1");
        assertThat(doc.get("name")).isEqualTo("Live");
        assertThat(((Number) doc.get("deleted_at")).longValue()).isEqualTo(200L);

        // Event stock (kể cả mới) trên doc đã xóa -> skip, tồn không đổi.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.STOCK_SOURCE,
                EsUpdateScripts.stockParams("kho-a", 99, 300L, Instant.ofEpochMilli(300L)), null));
        assertThat(((Number) getSource(idx + "/_doc/p1").get("stock")).intValue()).isEqualTo(3);

        // Event product mới hơn (pv=250, tái tạo thật) -> hồi sinh: đủ field mới,
        // deleted_at clear.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE,
                EsUpdateScripts.productParams("Back", "d", "s", "n", null, null,
                        List.of(), 9.0, "c", 250L, Instant.ofEpochMilli(250L)), null));
        doc = getSource(idx + "/_doc/p1");
        assertThat(doc.get("name")).isEqualTo("Back");
        assertThat(doc).doesNotContainKey("deleted_at");
    }

    @Test
    void softDelete_stringTombstoneFromUpsert_stillGuardsAndResurrects() throws Exception {
        // Tombstone do upsert SDE tạo (Instant ghi dạng ISO string, không phải millis).
        String idx = "scripts-tombstone-str";
        put(idx, "{}");
        put(idx + "/_doc/p1?refresh", JSON.writeValueAsString(Map.of(
                "name", "Live", "productVersion", 1700000000000L,
                "deleted_at", "2023-11-14T22:13:20.000Z")));

        // Stale (pv nhỏ hơn) -> skip.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE,
                EsUpdateScripts.productParams("STALE", "d", "s", "n", null, null,
                        List.of(), 1.0, "c", 1699999999999L, Instant.ofEpochMilli(1699999999999L)), null));
        assertThat(getSource(idx + "/_doc/p1").get("name")).isEqualTo("Live");

        // Mới hơn -> hồi sinh, clear deleted_at.
        post(idx + "/_update/p1?refresh", updateBody(EsUpdateScripts.PRODUCT_SOURCE,
                EsUpdateScripts.productParams("Back", "d", "s", "n", null, null,
                        List.of(), 9.0, "c", 1700000000001L, Instant.ofEpochMilli(1700000000001L)), null));
        Map<String, Object> doc = getSource(idx + "/_doc/p1");
        assertThat(doc.get("name")).isEqualTo("Back");
        assertThat(doc).doesNotContainKey("deleted_at");
    }

    // ---- HTTP helpers (REST thuần để test đúng source Painless production) ----

    private static String updateBody(String source, Map<String, Object> params, Map<String, Object> upsert)
            throws Exception {
        var root = JSON.createObjectNode();
        var script = root.putObject("script");
        script.put("lang", "painless");
        script.put("source", source);
        script.set("params", JSON.valueToTree(params));
        if (upsert != null) {
            root.set("upsert", JSON.valueToTree(upsert));
        }
        return JSON.writeValueAsString(root);
    }

    private static void put(String path, String body) throws Exception {
        var resp = HTTP.send(HttpRequest.newBuilder(URI.create(base + "/" + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).as("PUT " + path + " -> " + resp.body()).isLessThan(300);
    }

    private static void post(String path, String body) throws Exception {
        var resp = HTTP.send(HttpRequest.newBuilder(URI.create(base + "/" + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).as("POST " + path + " -> " + resp.body()).isLessThan(300);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> getSource(String path) throws Exception {
        var resp = HTTP.send(HttpRequest.newBuilder(URI.create(base + "/" + path))
                .timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).as("GET " + path).isEqualTo(200);
        return (Map<String, Object>) JSON.readValue(resp.body(), Map.class).get("_source");
    }
}
