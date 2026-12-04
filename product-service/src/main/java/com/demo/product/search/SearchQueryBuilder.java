package com.demo.product.search;

import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery;
import co.elastic.clients.elasticsearch._types.query_dsl.Operator;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch._types.query_dsl.TextQueryType;
import co.elastic.clients.json.JsonData;
import com.demo.product.dto.Facets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Dựng query/filter/agg search dùng chung cho cả search thường
 * (ProductSearchService) và search cursor PIT (CursorSearchService).
 * <p>
 * Khối bool-should chuyển nguyên từ ProductSearchService (giữ clause recall
 * synonym riêng vì AND + synonym_graph triệt tiêu nhau), cộng thêm clause
 * model-exact (query-time, không đổi mapping v2):
 * <ul>
 *   <li>model-exact match_phrase name ^15, phrase name ^6, phrase searchText ^3,
 *       pid term ^10, brand_text ^2;</li>
 *   <li>query shape giữ: bool should + minimum_should_match=1, precision
 *       best_fields AND + fuzz AUTO, synonym recall OR riêng, filter giữ nguyên;</li>
 *   <li>sort tie-break pid; attrs AND theo cặp; facet brand/category/attributes size 20.</li>
 * </ul>
 */
public final class SearchQueryBuilder {

    private static final Logger log = LoggerFactory.getLogger(SearchQueryBuilder.class);

    /** Token mã model kiểu "xm5", "ip15promax" (giữ thứ tự, distinct, lowercase). */
    private static final Pattern MODEL_TOKEN =
            Pattern.compile("[a-z]+\\d+[a-z0-9-]*", Pattern.CASE_INSENSITIVE);

    private SearchQueryBuilder() {
    }

    /**
     * Helper dựng sẵn Query hoàn chỉnh từ params — dùng cho test và cho service
     * nào cần Query độc lập. Service nào dựng trong lambda
     * ({@code .query(qb -> ...)}) thì gọi {@link #applyQuery} rồi return qb.
     */
    public static Query buildQuery(SearchParams p) {
        Query.Builder qb = new Query.Builder();
        applyQuery(qb, p);
        return qb.build();
    }

    /** Gắn bool query (should + filter) vào builder có sẵn. */
    public static void applyQuery(Query.Builder qb, SearchParams p) {
        String q = p.q();
        if (q == null || q.isBlank()) {
            BoolQuery.Builder bool = new BoolQuery.Builder()
                    .filter(f -> f.matchAll(m -> m));
            addFilters(bool, p);
            Facets.addAttrsFilters(bool, p.attrMap());
            qb.bool(bool.build());
            return;
        }
        String keyword = q.strip();
        BoolQuery.Builder bool = new BoolQuery.Builder()
                // 1. Precision: khớp từ gộp + bỏ dấu + từng từ + mô tả, fuzz AUTO.
                .should(s -> s.multiMatch(mm -> mm
                        .fields("name^3", "searchText", "nameNoaccent^2",
                                "name.standard", "description", "description.standard")
                        .query(keyword)
                        .fuzziness("AUTO")
                        .operator(Operator.And)
                        .type(TextQueryType.BestFields)))
                // 2. Recall synonym (search_analyzer vi_search, operator OR).
                .should(s -> s.multiMatch(mm -> mm
                        .fields("name^3", "searchText", "description")
                        .query(keyword)
                        .operator(Operator.Or)
                        .type(TextQueryType.BestFields)))
                // 3. Khớp nguyên cụm tên/mô tả gộp.
                .should(s -> s.matchPhrase(mp -> mp.field("name").query(keyword).boost(6.0f)))
                .should(s -> s.matchPhrase(mp -> mp.field("searchText").query(keyword).boost(3.0f)))
                // 4. Thương hiệu cùng tên được cộng điểm.
                .should(s -> s.match(m -> m.field("brand_text").query(keyword).boost(2.0f)))
                .minimumShouldMatch("1");
        // 5. Model-exact: mỗi token mã model cộng điểm phrase trên name (query-time).
        for (String token : modelTokens(keyword)) {
            String t = token;
            bool.should(s -> s.matchPhrase(mp -> mp.field("name").query(t).boost(15.0f)));
        }
        // 6. Mã sản phẩm exact (q dạng "5" / "SP-5").
        String pidTerm = pidLike(keyword);
        if (pidTerm != null) {
            String pid = pidTerm;
            bool.should(s -> s.term(t -> t.field("pid").value(FieldValue.of(pid)).boost(10.0f)));
        }
        addFilters(bool, p);
        Facets.addAttrsFilters(bool, p.attrMap());
        qb.bool(bool.build());
    }

    /** Gắn mọi filter (category/brand/price/inStock/warehouse) vào bool (không ảnh hưởng điểm). */
    public static void addFilters(BoolQuery.Builder bool, SearchParams p) {
        if (p.category() != null && !p.category().isBlank()) {
            String c = p.category().strip();
            bool.filter(f -> f.term(t -> t.field("category").value(FieldValue.of(c))));
        }
        if (p.brand() != null && !p.brand().isBlank()) {
            String b = p.brand().strip();
            bool.filter(f -> f.term(t -> t.field("brand").value(FieldValue.of(b))));
        }
        if (p.minPrice() != null || p.maxPrice() != null) {
            bool.filter(f -> f.range(r -> {
                var rb = r.field("price");
                if (p.minPrice() != null) {
                    rb.gte(JsonData.of(p.minPrice().doubleValue()));
                }
                if (p.maxPrice() != null) {
                    rb.lte(JsonData.of(p.maxPrice().doubleValue()));
                }
                return rb;
            }));
        }
        if (Boolean.TRUE.equals(p.inStock())) {
            if (p.warehouseId() != null && !p.warehouseId().isBlank()) {
                String w = p.warehouseId().strip();
                bool.filter(f -> f.nested(n -> n.path("stockByWarehouse")
                        .query(nq -> nq.bool(nb -> nb
                                .filter(ff -> ff.term(t -> t.field("stockByWarehouse.warehouseId")
                                        .value(FieldValue.of(w))))
                                .filter(ff -> ff.term(t -> t.field("stockByWarehouse.inStock")
                                        .value(FieldValue.of(true))))))));
            } else {
                bool.filter(f -> f.range(r -> r.field("stock")
                        .gt(JsonData.of(0))));
            }
        } else if (p.warehouseId() != null && !p.warehouseId().isBlank()) {
            // Có chọn kho nhưng không lọc còn hàng: vẫn giới hạn trong kho đó thì
            // ý nghĩa mờ — bỏ qua warehouseId để tránh trả rỗng khó hiểu.
            log.debug("bo qua warehouseId vi inStock=false");
        }
        // Xóa mềm: hàng đã xóa (deleted_at set) không bao giờ ra kết quả đọc.
        // Task 1 resurrect xóa key khỏi _source (không để null) nên
        // must_not exists là đủ — khớp guard Painless phía indexer.
        bool.mustNot(m -> m.exists(e -> e.field("deleted_at")));
    }

    /** Terms facet brand/category + nested attributes (size 20) cho UI lọc. */
    public static Map<String, Aggregation> facetAggregations() {
        Map<String, Aggregation> out = new LinkedHashMap<>();
        out.put("brand", Aggregation.of(a -> a.terms(t -> t.field("brand").size(20))));
        out.put("category", Aggregation.of(a -> a.terms(t -> t.field("category").size(20))));
        Aggregation valuesAgg = Aggregation.of(
                a3 -> a3.terms(t -> t.field("attributes.value").size(20)));
        Aggregation namesAgg = Aggregation.of(
                a2 -> a2.terms(t -> t.field("attributes.name").size(20))
                        .aggregations(Map.of("values", valuesAgg)));
        out.put("attributes", Aggregation.of(
                a -> a.nested(n -> n.path("attributes"))
                        .aggregations(Map.of("names", namesAgg))));
        return out;
    }

    /**
     * Tách token mã model khỏi keyword ("tai nghe sony xm5" -> ["xm5"]).
     * Distinct, giữ thứ tự xuất hiện, lowercase.
     */
    public static List<String> modelTokens(String keyword) {
        if (keyword == null || keyword.isBlank()) {
            return List.of();
        }
        Matcher m = MODEL_TOKEN.matcher(keyword);
        Set<String> out = new LinkedHashSet<>();
        while (m.find()) {
            out.add(m.group().toLowerCase(Locale.ROOT));
        }
        return new ArrayList<>(out);
    }

    /**
     * Query dạng mã sản phẩm ("5", "SP-5", "sp-12") -> pid chuẩn để term exact.
     * Không phải dạng mã -> null (bỏ clause pid).
     */
    public static String pidLike(String keyword) {
        if (keyword == null) {
            return null;
        }
        String k = keyword.strip().toUpperCase();
        if (k.startsWith("SP-")) {
            k = k.substring(3);
        }
        return k.matches("\\d+") ? k : null;
    }
}
