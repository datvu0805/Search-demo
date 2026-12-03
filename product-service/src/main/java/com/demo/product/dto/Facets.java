package com.demo.product.dto;

import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Facet đếm cho UI lọc (kiểu e-commerce): brand/category dạng terms,
 * attributes dạng nested {tên thuộc tính -> {giá trị -> số lượng}}.
 */
public record Facets(
        Map<String, Long> brand,
        Map<String, Long> category,
        Map<String, Map<String, Long>> attributes) {

    public static Facets empty() {
        return new Facets(Map.of(), Map.of(), Map.of());
    }

    /** Parse aggregation response (dùng chung cho cả search thường và cursor PIT). */
    public static Facets parse(Map<String, Aggregate> aggs) {
        if (aggs == null) {
            return empty();
        }
        return new Facets(
                termsCount(aggs.get("brand")),
                termsCount(aggs.get("category")),
                nestedAttributes(aggs.get("attributes")));
    }

    private static Map<String, Long> termsCount(Aggregate agg) {
        Map<String, Long> out = new LinkedHashMap<>();
        if (agg != null && agg.isSterms()) {
            for (var b : agg.sterms().buckets().array()) {
                out.put(b.key().stringValue(), b.docCount());
            }
        }
        return out;
    }

    private static Map<String, Map<String, Long>> nestedAttributes(Aggregate agg) {
        Map<String, Map<String, Long>> out = new LinkedHashMap<>();
        if (agg == null || !agg.isNested()) {
            return out;
        }
        Aggregate names = agg.nested().aggregations().get("names");
        if (names == null || !names.isSterms()) {
            return out;
        }
        for (var nb : names.sterms().buckets().array()) {
            String name = nb.key().stringValue();
            Aggregate values = nb.aggregations().get("values");
            Map<String, Long> vals = new LinkedHashMap<>();
            if (values != null && values.isSterms()) {
                for (var vb : values.sterms().buckets().array()) {
                    vals.put(vb.key().stringValue(), vb.docCount());
                }
            }
            out.put(name, vals);
        }
        return out;
    }

    /**
     * Parse param attrs "size:M,color:do" thành map (AND: phải khớp mọi cặp).
     * Sai format -> IllegalArgumentException để controller trả 400.
     */
    public static Map<String, String> parseAttrs(String attrs) {
        Map<String, String> out = new LinkedHashMap<>();
        if (attrs == null || attrs.isBlank()) {
            return out;
        }
        for (String pair : attrs.split(",")) {
            String[] kv = pair.split(":", 2);
            if (kv.length != 2 || kv[0].isBlank() || kv[1].isBlank()) {
                throw new IllegalArgumentException(
                        "attrs phai dang 'size:M,color:do', nhan duoc: '" + pair.strip() + "'");
            }
            out.put(kv[0].strip(), kv[1].strip());
        }
        return out;
    }

    /** Gắn filter AND cho từng cặp attrs vào bool query (dùng chung 2 service). */
    public static void addAttrsFilters(
            co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder bool,
            Map<String, String> attrs) {
        for (var e : attrs.entrySet()) {
            String name = e.getKey();
            String value = e.getValue();
            bool.filter(f -> f.nested(n -> n
                    .path("attributes")
                    .query(nq -> nq.bool(nb -> nb
                            .filter(ff -> ff.term(t -> t.field("attributes.name")
                                    .value(co.elastic.clients.elasticsearch._types.FieldValue.of(name))))
                            .filter(ff -> ff.term(t -> t.field("attributes.value")
                                    .value(co.elastic.clients.elasticsearch._types.FieldValue.of(value))))))));
        }
    }
}
