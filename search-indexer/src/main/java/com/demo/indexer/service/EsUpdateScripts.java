package com.demo.indexer.service;

import co.elastic.clients.elasticsearch._types.Script;
import co.elastic.clients.json.JsonData;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Sinh Painless {@link Script} + params cho update Elasticsearch theo nhóm trường.
 * <p>
 * - Helper thuần static, không gọi ES nên unit-test được: tách riêng để
 *   {@code ProductIndexService} (task 2) chỉ lo gọi {@code client.update} với
 *   {@code retry_on_conflict=3} + upsert doc đầy đủ.
 * - Mỗi nguồn CDC giữ version riêng ({@code productVersion}/{@code stockVersion}):
 *   script product chỉ chạm nhóm product-fields, script stock chỉ chạm nhóm stock,
 *   event cũ (replay/out-of-order) không ghi đè bản mới hơn.
 * - Hai event cùng {@code ts_ms} (cùng ms): arrival sau thắng — guard dùng so sánh
 *   nghiêm ngặt phía "cũ hơn thì bỏ" ({@code params < current} → return), bằng nhau
 *   vẫn ghi (last-write-wins), không skip.
 */
public final class EsUpdateScripts {

    private EsUpdateScripts() {
    }

    /**
     * Guard + cập nhật nhóm product-fields (name, description, searchText,
     * nameNoaccent, brand, brand_text, attributes, price, category) cùng
     * {@code productVersion} + {@code updatedAt}. KHÔNG chạm nhóm stock.
     * <p>
     * Soft-delete: doc đang ẩn ({@code deleted_at} != null) thì event cũ
     * ({@code pv <= deleted_at}) bị skip — không hồi sinh; event mới hơn
     * (tái tạo thật) thì apply fields + clear {@code deleted_at}.
     * {@code deleted_at} có 2 dạng trong _source: millis (script ghi) và
     * ISO string (upsert SDE ghi Instant) nên guard so sánh theo đúng kiểu
     * ({@code pvIso} là bản ISO-millis của pv, so từ điển an toàn vì cùng
     * format UTC cố định).
     */
    static final String PRODUCT_SOURCE = """
            def del = ctx._source.deleted_at;
            boolean hidden = false;
            if (del != null) {
              if (del instanceof String) {
                hidden = params.pvIso.compareTo((String) del) <= 0;
              } else {
                hidden = params.pv <= del;
              }
            }
            if (!hidden && params.pv >= (ctx._source.productVersion == null ? -1 : ctx._source.productVersion)) {
              ctx._source.name = params.name;
              ctx._source.description = params.description;
              ctx._source.searchText = params.searchText;
              ctx._source.nameNoaccent = params.nameNoaccent;
              ctx._source.brand = params.brand;
              ctx._source.brand_text = params.brand_text;
              ctx._source.attributes = params.attributes;
              ctx._source.price = params.price;
              ctx._source.category = params.category;
              ctx._source.productVersion = params.pv;
              ctx._source.updatedAt = params.updatedAt;
              ctx._source.remove('deleted_at');
            }
            """;

    /**
     * Soft-delete: set {@code deleted_at = pv} (kèm bump {@code productVersion}
     * lên pv để delete cũ đến sau tự rớt guard, không cần so thêm deleted_at).
     * Delete cũ hơn update mới nhất ({@code pv < productVersion}) thì skip —
     * không xóa nhầm dữ liệu mới.
     */
    static final String DELETE_SOURCE = """
            if (params.pv >= (ctx._source.productVersion == null ? -1 : ctx._source.productVersion)) {
              ctx._source.deleted_at = params.pv;
              ctx._source.productVersion = params.pv;
              ctx._source.updatedAt = params.updatedAt;
            }
            """;

    /**
     * Guard + gộp entry tồn theo {@code params.warehouseId} vào
     * {@code stockByWarehouse}, {@code stock = sum(qty)}, cùng
     * {@code stockVersion} + {@code updatedAt}. KHÔNG chạm nhóm product.
     * <p>
     * Soft-delete: doc đang ẩn thì skip luôn (kể cả event mới) — tồn của
     * hàng đã xóa là vô nghĩa, chỉ product event mới hơn mới được resurrect.
     */
    static final String STOCK_SOURCE = """
            if (ctx._source.deleted_at == null && params.sv >= (ctx._source.stockVersion == null ? -1 : ctx._source.stockVersion)) {
              if (ctx._source.stockByWarehouse == null) {
                ctx._source.stockByWarehouse = new ArrayList();
              }
              boolean found = false;
              long total = 0;
              for (def entry : ctx._source.stockByWarehouse) {
                if (entry.warehouseId == params.warehouseId) {
                  entry.qty = params.qty;
                  entry.inStock = params.qty > 0;
                  found = true;
                }
                total += entry.qty;
              }
              if (!found) {
                ctx._source.stockByWarehouse.add(['warehouseId': params.warehouseId, 'qty': params.qty, 'inStock': params.qty > 0]);
                total += params.qty;
              }
              ctx._source.stock = total;
              ctx._source.stockVersion = params.sv;
              ctx._source.updatedAt = params.updatedAt;
            }
            """;

    /** Script cập nhật nhóm product-fields với guard {@code params.pv}. */
    public static Script productScript(Map<String, Object> params) {
        return Script.of(b -> b.inline(i -> i
                .lang("painless")
                .source(PRODUCT_SOURCE)
                .params(toJsonParams(params))));
    }

    /** Script gộp tồn kho theo kho với guard {@code params.sv}. */
    public static Script stockScript() {
        return Script.of(b -> b.inline(i -> i
                .lang("painless")
                .source(STOCK_SOURCE)));
    }

    /** Script soft-delete: set tombstone {@code deleted_at} (guard {@code params.pv}). */
    public static Script deleteScript(Map<String, Object> params) {
        return Script.of(b -> b.inline(i -> i
                .lang("painless")
                .source(DELETE_SOURCE)
                .params(toJsonParams(params))));
    }

    /**
     * Params cho script product. Chuẩn hóa theo đúng luật hiện tại của
     * {@code ProductIndexService}: price thiếu → 0, attributes null → rỗng
     * (không null), {@code updatedAt} lưu epoch-milli.
     */
    public static Map<String, Object> productParams(String name, String description,
            String searchText, String nameNoaccent, String brand, String brandText,
            List<Map<String, String>> attributes, Double price, String category,
            long productVersion, Instant updatedAt) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("name", name);
        p.put("description", description);
        p.put("searchText", searchText);
        p.put("nameNoaccent", nameNoaccent);
        p.put("brand", brand);
        p.put("brand_text", brandText);
        p.put("attributes", attributes == null ? List.of() : attributes);
        p.put("price", price == null ? 0.0 : price);
        p.put("category", category);
        p.put("pv", productVersion);
        p.put("pvIso", isoMillis(productVersion));
        p.put("updatedAt", updatedAt == null ? Instant.now().toEpochMilli() : updatedAt.toEpochMilli());
        return p;
    }

    /**
     * Params cho script stock. {@code warehouseId} trống → kho mặc định
     * {@code "kho-chinh"} (giống luật {@code warehouseOf} hiện tại).
     */
    public static Map<String, Object> stockParams(String warehouseId, int qty,
            long stockVersion, Instant updatedAt) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("warehouseId", warehouseId == null || warehouseId.isBlank() ? "kho-chinh" : warehouseId);
        p.put("qty", qty);
        p.put("sv", stockVersion);
        p.put("updatedAt", updatedAt == null ? Instant.now().toEpochMilli() : updatedAt.toEpochMilli());
        return p;
    }

    /**
     * Params cho script delete. {@code updatedAt} lưu epoch-milli (giống
     * product/stock params hiện tại).
     */
    public static Map<String, Object> deleteParams(long productVersion, Instant updatedAt) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("pv", productVersion);
        p.put("updatedAt", updatedAt == null ? Instant.now().toEpochMilli() : updatedAt.toEpochMilli());
        return p;
    }

    /**
     * Bản ISO-8601 UTC millis của epoch-milli (VD {@code 2023-11-14T22:13:20.000Z}),
     * khớp đúng format SDE ghi {@code Instant} khi upsert — để guard Painless so
     * từ điển khi {@code deleted_at} trong _source là chuỗi. Millis luôn 3 chữ
     * số nên thứ tự từ điển == thứ tự thời gian.
     */
    static String isoMillis(long epochMilli) {
        return DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                .withZone(ZoneOffset.UTC)
                .format(Instant.ofEpochMilli(epochMilli));
    }

    /** Đổi params {@code Object} sang {@code JsonData} cho ES Java client. */
    private static Map<String, JsonData> toJsonParams(Map<String, Object> params) {
        Map<String, JsonData> out = new LinkedHashMap<>();
        if (params != null) {
            params.forEach((k, v) -> out.put(k, v == null ? JsonData.of(jakarta.json.JsonValue.NULL) : JsonData.of(v)));
        }
        return out;
    }
}
