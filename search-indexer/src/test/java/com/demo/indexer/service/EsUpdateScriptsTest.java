package com.demo.indexer.service;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit test cho {@link EsUpdateScripts} — chỉ assert script + params,
 * không cần Elasticsearch thật.
 */
class EsUpdateScriptsTest {

    @Test
    void productScript_skipsWhenStaleAfterDelete() {
        assertThat(EsUpdateScripts.PRODUCT_SOURCE).contains("deleted_at");
    }

    @Test
    void productScript_resurrectsWhenNewerAfterDelete() {
        // Guard 2 nhánh: stale (pv <= deleted_at, cả dạng millis lẫn ISO string
        // do upsert SDE ghi) thì skip; mới hơn thì apply + clear deleted_at.
        assertThat(EsUpdateScripts.PRODUCT_SOURCE).contains("params.pvIso");
        assertThat(EsUpdateScripts.PRODUCT_SOURCE).contains("remove('deleted_at')");
    }

    @Test
    void deleteScript_setsTombstoneGuardedByProductVersion() {
        assertThat(EsUpdateScripts.DELETE_SOURCE).contains("deleted_at");
        assertThat(EsUpdateScripts.DELETE_SOURCE).contains("productVersion");
        assertThat(EsUpdateScripts.DELETE_SOURCE).contains("params.pv");
    }

    @Test
    void stockScript_skipsWhenDeleted() {
        assertThat(EsUpdateScripts.STOCK_SOURCE).contains("deleted_at");
    }

    @Test
    void deleteParams_buildsAllKeys() {
        Map<String, Object> p = EsUpdateScripts.deleteParams(
                1700000005000L, Instant.ofEpochMilli(1700000005000L));
        assertThat(p).containsEntry("pv", 1700000005000L);
        assertThat(p).containsEntry("updatedAt", 1700000005000L);
    }

    @Test
    void productParams_includesIsoFormOfPvForStringTombstoneCompare() {
        Map<String, Object> p = EsUpdateScripts.productParams(
                "Ten", "Mo ta", "s", "n", null, null,
                List.of(), 0.0, null, 1700000000000L,
                Instant.ofEpochMilli(1700000000000L));
        // SDE ghi Instant upsert dạng ISO string nên script cần bản ISO của pv
        // để so sánh từ điển khi deleted_at là chuỗi.
        assertThat(p.get("pvIso")).isEqualTo("2023-11-14T22:13:20.000Z");
    }

    @Test
    void productScript_guardsByProductVersion() {
        String src = EsUpdateScripts.productScript(Map.of()).inline().source();
        assertThat(src).contains("productVersion");
        assertThat(src).contains("params.pv");
    }

    @Test
    void stockScript_mergesWarehouseEntry() {
        String src = EsUpdateScripts.stockScript().inline().source();
        assertThat(src).contains("stockByWarehouse");
        assertThat(src).contains("stockVersion");
    }

    @Test
    void productScript_setsProductFieldsOnly() {
        String src = EsUpdateScripts.productScript(Map.of()).inline().source();
        assertThat(src).contains("params.pv");
        // Nhóm product-fields phải được cập nhật đủ...
        assertThat(src).contains("ctx._source.name = params.name");
        assertThat(src).contains("ctx._source.description = params.description");
        assertThat(src).contains("ctx._source.searchText = params.searchText");
        assertThat(src).contains("ctx._source.nameNoaccent = params.nameNoaccent");
        assertThat(src).contains("ctx._source.brand = params.brand");
        assertThat(src).contains("ctx._source.brand_text = params.brand_text");
        assertThat(src).contains("ctx._source.attributes = params.attributes");
        assertThat(src).contains("ctx._source.price = params.price");
        assertThat(src).contains("ctx._source.category = params.category");
        assertThat(src).contains("ctx._source.productVersion = params.pv");
        assertThat(src).contains("ctx._source.updatedAt = params.updatedAt");
        // ...và KHÔNG chạm nhóm stock.
        assertThat(src).doesNotContain("stockByWarehouse");
        assertThat(src).doesNotContain("stockVersion");
        assertThat(src).doesNotContain("ctx._source.stock");
    }

    @Test
    void stockScript_guardsByStockVersionAndSumsTotal() {
        String src = EsUpdateScripts.stockScript().inline().source();
        assertThat(src).contains("params.sv");
        assertThat(src).contains("params.warehouseId");
        assertThat(src).contains("params.qty");
        assertThat(src).contains("ctx._source.stock = ");
        assertThat(src).contains("ctx._source.stockVersion = params.sv");
        assertThat(src).contains("ctx._source.updatedAt = params.updatedAt");
        // ...và KHÔNG chạm nhóm product.
        assertThat(src).doesNotContain("productVersion");
        assertThat(src).doesNotContain("params.pv");
    }

    @Test
    void productScript_usesPainlessLang() {
        assertThat(EsUpdateScripts.productScript(Map.of()).inline().lang()).isEqualTo("painless");
        assertThat(EsUpdateScripts.stockScript().inline().lang()).isEqualTo("painless");
    }

    @Test
    void productParams_buildsAllKeysWithDefaults() {
        Map<String, Object> p = EsUpdateScripts.productParams(
                "Ten", "Mo ta", "Ten Mo ta", "Ten Mo ta", "sony", "sony",
                List.of(), null, "audio", 123L, Instant.ofEpochMilli(1000L));
        assertThat(p).containsKeys("name", "description", "searchText", "nameNoaccent",
                "brand", "brand_text", "attributes", "price", "category", "pv", "updatedAt");
        assertThat(p.get("pv")).isEqualTo(123L);
        // price thiếu → giữ 0 như ProductIndexService hiện tại, attributes null → rỗng.
        assertThat(p.get("price")).isEqualTo(0.0);
        assertThat(p.get("attributes")).isEqualTo(List.of());
    }

    @Test
    void productScript_convertsRealParamsToJsonData() {
        Map<String, Object> p = EsUpdateScripts.productParams(
                "Ten", "Mo ta", "Ten Mo ta", "Ten Mo ta", "sony", "sony",
                List.of(Map.of("k", "v")), 10.5, "audio", 123L,
                Instant.ofEpochMilli(1000L));
        var script = EsUpdateScripts.productScript(p);
        assertThat(script.inline().params().keySet()).containsExactlyInAnyOrderElementsOf(p.keySet());
    }

    @Test
    void stockParams_buildsAllKeys() {
        Map<String, Object> p = EsUpdateScripts.stockParams("kho-hcm", 5, 456L,
                Instant.ofEpochMilli(2000L));
        assertThat(p).containsEntry("warehouseId", "kho-hcm");
        assertThat(p).containsEntry("qty", 5);
        assertThat(p).containsEntry("sv", 456L);
        assertThat(p).containsEntry("updatedAt", 2000L);
    }
}
