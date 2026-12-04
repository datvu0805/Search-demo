package com.demo.product.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.demo.product.dto.CursorPage;
import com.demo.product.search.ProductDoc;
import com.demo.product.search.SearchParams;
import com.demo.product.search.SearchQueryBuilder;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tìm kiếm phân trang bằng cursor PIT + search_after (học từ catalog e-commerce).
 * <p>
 * - Mở Point-In-Time 2 phút trên alias {@code products-read}: các trang sau nhìn
 *   cùng 1 snapshot, thêm/sửa/xóa giữa chừng không làm trùng/lệch trang.
 * - Cursor là base64url JSON {@code {pit, after, qh}}: {@code after} là sort-values
 *   của bản ghi cuối, {@code qh} là hash bộ lọc để chống dùng nhầm cursor của
 *   query khác. Hết trang thì đóng PIT (PIT quên đóng cũng tự hết hạn sau 2 phút).
 * - Lấy {@code size+1} để biết còn trang nữa không (probe hasMore).
 */
@Service
public class CursorSearchService {

    private static final Logger log = LoggerFactory.getLogger(CursorSearchService.class);

    static final int MAX_SIZE = 50;
    private static final String INDEX = "products-read";
    private static final String KEEP_ALIVE = "2m";

    private final ElasticsearchClient client;
    private final ObjectMapper mapper;

    public CursorSearchService(ElasticsearchClient client, ObjectMapper mapper) {
        this.client = client;
        this.mapper = mapper;
    }

    public CursorPage search(String q, String category, String brand,
                             BigDecimal minPrice, BigDecimal maxPrice,
                             Boolean inStock, String warehouseId,
                             String attrs,
                             String sort, int size, String cursor) {
        int safeSize = Math.min(Math.max(size, 1), MAX_SIZE);
        java.util.Map<String, String> attrMap;
        try {
            attrMap = com.demo.product.dto.Facets.parseAttrs(attrs);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
        final java.util.Map<String, String> attrFinal = attrMap;
        String queryHash = queryHash(q, category, brand, minPrice, maxPrice, inStock, warehouseId, attrs, sort);

        String pitId;
        List<FieldValue> after = null;
        if (cursor == null || cursor.isBlank()) {
            pitId = openPit();
        } else {
            CursorData data = decodeCursor(cursor);
            if (!data.qh().equals(queryHash)) {
                closeQuietly(data.pit());
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "cursor khong thuoc query nay (doi filter/sort thi bo cursor di, lay trang dau)");
            }
            pitId = data.pit();
            after = data.after();
        }
        final String pit = pitId;
        final List<FieldValue> searchAfter = after;

        List<Hit<Map>> hits;
        com.demo.product.dto.Facets facets;
        try {
            var resp = client.search(s -> {
                var b = s.pit(p -> p.id(pit).keepAlive(k -> k.time(KEEP_ALIVE)))
                        .query(qb -> buildQuery(qb, q, category, brand,
                                minPrice, maxPrice, inStock, warehouseId, attrFinal))
                        .size(safeSize + 1);
                applySort(b, sort, q);
                addFacetAggs(b);
                if (searchAfter != null) {
                    b.searchAfter(searchAfter);
                }
                return b;
            }, Map.class);
            hits = resp.hits().hits();
            facets = com.demo.product.dto.Facets.parse(resp.aggregations());
        } catch (ResponseStatusException e) {
            throw e;
        } catch (Exception e) {
            closeQuietly(pit);
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                    "ES loi khi search cursor: " + e.getMessage(), e);
        }

        boolean hasMore = hits.size() > safeSize;
        List<Hit<Map>> page = hasMore ? hits.subList(0, safeSize) : hits;
        List<ProductDoc> items = new ArrayList<>(page.size());
        for (Hit<Map> h : page) {
            items.add(toDoc(h.id(), h.source()));
        }
        String nextCursor = null;
        if (hasMore) {
            Hit<Map> last = page.get(page.size() - 1);
            nextCursor = encodeCursor(pit, plainValues(last.sort()), queryHash);
        } else {
            closeQuietly(pit);
        }
        return new CursorPage(items, nextCursor, hasMore, facets);
    }

    // ===== Query DSL (cùng shape với ProductSearchService) =====

    private static co.elastic.clients.util.ObjectBuilder<
                    co.elastic.clients.elasticsearch._types.query_dsl.Query>
            buildQuery(
                    co.elastic.clients.elasticsearch._types.query_dsl.Query.Builder qb,
                    String q, String category, String brand,
                    BigDecimal minPrice, BigDecimal maxPrice,
                    Boolean inStock, String warehouseId,
                    java.util.Map<String, String> attrMap) {
        SearchParams params = new SearchParams(q, category, brand,
                minPrice, maxPrice, inStock, warehouseId, attrMap);
        SearchQueryBuilder.applyQuery(qb, params);
        return qb;
    }

    /** Terms facet brand/category + nested attributes, cùng shape ProductSearchService. */
    private static void addFacetAggs(
            co.elastic.clients.elasticsearch.core.SearchRequest.Builder b) {
        SearchQueryBuilder.facetAggregations().forEach(b::aggregations);
    }

    private static void applySort(
            co.elastic.clients.elasticsearch.core.SearchRequest.Builder b,
            String sort, String q) {
        boolean hasQuery = q != null && !q.isBlank();
        if ((sort == null || sort.isBlank() || "score".equals(sort)) && hasQuery) {
            b.sort(so -> so.score(ss -> ss.order(SortOrder.Desc)));
            b.sort(so -> so.field(ff -> ff.field("pid").order(SortOrder.Asc)));
            return;
        }
        if (sort == null || sort.isBlank() || "score".equals(sort) || "newest".equals(sort)) {
            b.sort(so -> so.field(ff -> ff.field("updatedAt").order(SortOrder.Desc)));
        } else if ("price_asc".equals(sort)) {
            b.sort(so -> so.field(ff -> ff.field("price").order(SortOrder.Asc)));
        } else if ("price_desc".equals(sort)) {
            b.sort(so -> so.field(ff -> ff.field("price").order(SortOrder.Desc)));
        } else if ("bestseller".equals(sort)) {
            b.sort(so -> so.field(ff -> ff.field("stock").order(SortOrder.Desc)));
        } else {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "sort khong ho tro: " + sort);
        }
        b.sort(so -> so.field(ff -> ff.field("pid").order(SortOrder.Asc)));
    }

    // ===== PIT + cursor =====

    private String openPit() {
        try {
            return client.openPointInTime(o -> o.index(INDEX).keepAlive(k -> k.time(KEEP_ALIVE))).id();
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                    "ES loi khi mo PIT: " + e.getMessage(), e);
        }
    }

    private void closeQuietly(String pitId) {
        if (pitId == null) {
            return;
        }
        try {
            client.closePointInTime(c -> c.id(pitId));
        } catch (Exception e) {
            log.debug("dong PIT that bai (se tu het han): {}", e.getMessage());
        }
    }

    private record CursorData(String pit, List<FieldValue> after, String qh) {
    }

    private CursorData decodeCursor(String cursor) {
        try {
            byte[] json = Base64.getUrlDecoder().decode(cursor);
            Map<String, Object> map = mapper.readValue(json,
                    new TypeReference<Map<String, Object>>() {
                    });
            String pit = String.valueOf(map.get("pit"));
            String qh = String.valueOf(map.get("qh"));
            @SuppressWarnings("unchecked")
            List<Object> rawAfter = (List<Object>) map.get("after");
            if (pit == null || pit.isBlank() || qh == null || rawAfter == null || rawAfter.isEmpty()) {
                throw new IllegalArgumentException("cursor thieu pit/after/qh");
            }
            List<FieldValue> after = new ArrayList<>(rawAfter.size());
            for (Object v : rawAfter) {
                after.add(toFieldValue(v));
            }
            return new CursorData(pit, after, qh);
        } catch (ResponseStatusException e) {
            throw e;
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "cursor sai dinh dang (lay nextCursor tu response truoc)", e);
        }
    }

    private String encodeCursor(String pit, List<Object> after, String queryHash) {
        try {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("v", 1);
            map.put("pit", pit);
            map.put("after", after);
            map.put("qh", queryHash);
            byte[] json = mapper.writeValueAsBytes(map);
            return Base64.getUrlEncoder().withoutPadding().encodeToString(json);
        } catch (Exception e) {
            throw new IllegalStateException("Khong ma hoa duoc cursor", e);
        }
    }

    private static FieldValue toFieldValue(Object v) {
        if (v instanceof String s) {
            return FieldValue.of(s);
        }
        if (v instanceof Boolean b) {
            return FieldValue.of(b);
        }
        if (v instanceof Number n) {
            return FieldValue.of(n.doubleValue());
        }
        if (v == null) {
            return FieldValue.of("null");
        }
        return FieldValue.of(String.valueOf(v));
    }

    private static List<Object> plainValues(List<FieldValue> sort) {
        List<Object> out = new ArrayList<>(sort.size());
        for (FieldValue fv : sort) {
            if (fv.isString()) {
                out.add(fv.stringValue());
            } else if (fv.isLong()) {
                out.add(fv.longValue());
            } else if (fv.isDouble()) {
                out.add(fv.doubleValue());
            } else if (fv.isBoolean()) {
                out.add(fv.booleanValue());
            } else if (fv.isNull()) {
                out.add(null);
            } else {
                out.add(fv.toString());
            }
        }
        return out;
    }

    private String queryHash(String q, String category, String brand,
                             BigDecimal minPrice, BigDecimal maxPrice,
                             Boolean inStock, String warehouseId, String attrs, String sort) {
        String canonical = String.join("|",
                norm(q), norm(category), norm(brand),
                minPrice == null ? "" : minPrice.toPlainString(),
                maxPrice == null ? "" : maxPrice.toPlainString(),
                String.valueOf(inStock), norm(warehouseId), norm(attrs), norm(sort));
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new IllegalStateException("Khong hash duoc query", e);
        }
    }

    private static String norm(String s) {
        return s == null ? "" : s.strip();
    }

    /** _id của ES không nằm trong _source nên phải set từ hit id (template SDE tự làm, client thô thì mình làm). */
    private ProductDoc toDoc(String hitId, Map<String, Object> source) {
        ProductDoc doc = source == null
                ? new ProductDoc()
                : mapper.convertValue(source, ProductDoc.class);
        if (hitId != null) {
            doc.setId(hitId);
        } else if (doc.getId() == null && source != null && source.get("id") != null) {
            doc.setId(String.valueOf(source.get("id")));
        }
        return doc;
    }
}
