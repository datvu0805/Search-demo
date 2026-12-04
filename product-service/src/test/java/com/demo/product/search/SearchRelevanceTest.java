package com.demo.product.search;

import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.json.stream.JsonGenerator;
import org.junit.jupiter.api.Test;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.client.elc.NativeQueryBuilder;

import java.io.InputStream;
import java.io.StringWriter;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Khóa chống lệch rank (Task 3): đọc {@code search-relevance-cases.json},
 * với mỗi case build query qua {@link SearchQueryBuilder} rồi assert clause
 * kỳ vọng tồn tại với đúng boost chốt:
 * model-exact ^15, phrase name ^6, phrase searchText ^3, pid ^10, brand_text ^2.
 * Cộng test chéo: cùng params cho cả hai shape (NativeQuery của
 * ProductSearchService và java-client SearchRequest của CursorSearchService)
 * đều chứa cùng core query JSON.
 */
class SearchRelevanceTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static SearchParams params(String q) {
        return new SearchParams(q, null, null, null, null, null, null, Map.of());
    }

    static String toJson(Query q) {
        JacksonJsonpMapper mapper = new JacksonJsonpMapper();
        StringWriter sw = new StringWriter();
        try (JsonGenerator gen = mapper.jsonProvider().createGenerator(sw)) {
            q.serialize(gen, mapper);
        } catch (Exception e) {
            throw new IllegalStateException("khong serialize duoc query", e);
        }
        return sw.toString();
    }

    private static List<Map<String, String>> loadCases() {
        try (InputStream in = SearchRelevanceTest.class.getResourceAsStream(
                "/search-relevance-cases.json")) {
            assertThat(in).as("thieu file search-relevance-cases.json").isNotNull();
            return JSON.readValue(in, new TypeReference<List<Map<String, String>>>() {
            });
        } catch (Exception e) {
            throw new IllegalStateException("khong doc duoc search-relevance-cases.json", e);
        }
    }

    /** match_phrase trên đúng field với đúng query và boost (không phụ thuộc thứ tự key trong JSON). */
    private static void assertPhraseClause(String json, String field, String query,
                                           String boost, String q, String label) {
        Pattern p = Pattern.compile("\"match_phrase\"\\s*:\\s*\\{\\s*\"" + field + "\"\\s*:\\s*\\{"
                + "(?=[^\\}]*\"query\"\\s*:\\s*\"" + Pattern.quote(query) + "\")"
                + "(?=[^\\}]*\"boost\"\\s*:\\s*" + boost + ")"
                + "[^\\}]*\\}");
        assertThat(json).as("q=<%s>: thieu %s", q, label)
                .matches(s -> p.matcher(s).find());
    }

    /** model-exact phải là match_phrase trên đúng field {@code name} với boost 15. */
    private static void assertModelExact(String json, String token, String q) {
        assertPhraseClause(json, "name", token, "15", q,
                "model-exact match_phrase name ^15 cho token <" + token + ">");
    }

    private static void assertPidTerm(String json, String pid, String q) {
        Pattern p = Pattern.compile("\"term\"\\s*:\\s*\\{\\s*\"pid\"[^\\}]*"
                + "\"boost\"\\s*:\\s*10");
        assertThat(json).as("q=<%s>: thieu pid term ^10 cho pid <%s>", q, pid)
                .matches(s -> p.matcher(s).find());
        assertThat(json).as("q=<%s>: pid term thieu gia tri <%s>", q, pid)
                .contains("\"value\":\"" + pid + "\"");
    }

    private static void assertPhraseBoosts(String json, String phrase, String q) {
        assertPhraseClause(json, "name", phrase, "6", q, "phrase name ^6");
        assertPhraseClause(json, "searchText", phrase, "3", q, "phrase searchText ^3");
    }

    @Test
    void relevanceCases_holdExpectedClauses() {
        List<Map<String, String>> cases = loadCases();
        assertThat(cases.size()).as("can >= 8 relevance cases").isGreaterThanOrEqualTo(8);
        for (Map<String, String> c : cases) {
            String q = c.get("q");
            String json = toJson(SearchQueryBuilder.buildQuery(params(q)));
            if (c.get("expectModel") != null) {
                assertModelExact(json, c.get("expectModel"), q);
            }
            if (c.get("expectPid") != null) {
                assertPidTerm(json, c.get("expectPid"), q);
            }
            if (c.get("expectPhrase") != null) {
                assertPhraseBoosts(json, c.get("expectPhrase"), q);
            }
            // brand_text ^2 và fuzz AUTO luôn có với mọi q non-blank.
            assertThat(json).as("q=<%s>: thieu brand_text ^2", q)
                    .matches(s -> Pattern.compile("\"brand_text\"[^\\}]*\"boost\"\\s*:\\s*2[^0-9]")
                            .matcher(s).find());
            assertThat(json).as("q=<%s>: thieu fuzziness AUTO", q).contains("AUTO");
        }
    }

    @Test
    void deletedRow_neverSurfacesInQuery() {
        // Hàng đã xóa (deleted_at set) không ra kết quả với mọi q:
        // core query luôn mang must_not exists deleted_at, boost chốt giữ nguyên.
        String json = toJson(SearchQueryBuilder.buildQuery(params("phone")));
        assertThat(json).contains("deleted_at");
        assertThat(json).contains("must_not");
        assertPhraseBoosts(json, "phone", "phone");
    }

    @Test
    void crossShape_nativeQueryAndSearchRequest_shareCoreQueryJson() {        SearchParams p = params("tai nghe sony xm5");

        NativeQueryBuilder nb = NativeQuery.builder();
        nb.withQuery(qb -> {
            SearchQueryBuilder.applyQuery(qb, p);
            return qb;
        });
        NativeQuery nativeQuery = nb.build();

        SearchRequest request = new SearchRequest.Builder()
                .query(qb -> {
                    SearchQueryBuilder.applyQuery(qb, p);
                    return qb;
                })
                .build();

        String viaNative = toJson(nativeQuery.getQuery());
        String viaClient = toJson(request.query());
        assertThat(viaClient).as("hai shape phai embed cung core query JSON").isEqualTo(viaNative);
        // Smoke: core chung chứa clause model-exact trên field name.
        assertModelExact(viaNative, "xm5", p.q());
    }
}
