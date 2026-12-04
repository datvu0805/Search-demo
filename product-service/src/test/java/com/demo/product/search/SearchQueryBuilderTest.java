package com.demo.product.search;

import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import jakarta.json.stream.JsonGenerator;
import org.junit.jupiter.api.Test;

import java.io.StringWriter;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SearchQueryBuilderTest {

    private static SearchParams params(String q) {
        return new SearchParams(q, null, null, null, null, null, null, Map.of());
    }

    private static String toJson(Query q) {
        JacksonJsonpMapper mapper = new JacksonJsonpMapper();
        StringWriter sw = new StringWriter();
        try (JsonGenerator gen = mapper.jsonProvider().createGenerator(sw)) {
            q.serialize(gen, mapper);
        } catch (Exception e) {
            throw new IllegalStateException("khong serialize duoc query", e);
        }
        return sw.toString();
    }

    @Test
    void modelQuery_containsModelExactClause() {
        Query q = SearchQueryBuilder.buildQuery(params("tai nghe sony xm5"));
        String json = toJson(q);
        assertThat(json).contains("xm5");
        // clause match_phrase trên name có boost 15
        assertThat(json).contains("match_phrase");
        assertThat(json).contains("\"boost\":15");
    }

    @Test
    void pidQuery_containsPidTermBoost10() {
        Query q = SearchQueryBuilder.buildQuery(params("SP-12"));
        String json = toJson(q);
        assertThat(json).contains("\"pid\"");
        assertThat(json).contains("\"boost\":10");
    }

    @Test
    void deletedDocs_excludedByDefaultFilter() {
        // Hàng đã xóa (deleted_at set) không được ra kết quả: must_not exists deleted_at.
        String json = toJson(SearchQueryBuilder.buildQuery(params("phone")));
        assertThat(json).contains("deleted_at");
        assertThat(json).contains("must_not");
    }

    @Test
    void deletedDocs_excludedOnBlankQueryToo() {
        // q trống = match-all cho trang admin cũng phải lọc hàng xóa.
        String json = toJson(SearchQueryBuilder.buildQuery(params("  ")));
        assertThat(json).contains("deleted_at");
        assertThat(json).contains("must_not");
    }
}
