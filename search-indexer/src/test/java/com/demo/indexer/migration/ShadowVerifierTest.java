package com.demo.indexer.migration;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Task 4 (soft-delete-live-switch): ShadowVerifier chay N query mau tren
 * ca 2 alias, diff top-N pid; lech -> fail, chan switch.
 */
class ShadowVerifierTest {

    private static ShadowVerifier verifier(Map<String, List<String>> byIndex,
                                           Set<String> tombstoned,
                                           List<String> queries) {
        ShadowVerifier.TopPidSearcher searcher = (index, q, topN) ->
                byIndex.getOrDefault(index + "|" + q, List.of()).stream().limit(topN).toList();
        ShadowVerifier.TombstoneResolver resolver = (index, ids) -> tombstoned;
        return new ShadowVerifier(searcher, resolver, queries);
    }

    @Test
    void matchingTop5_passes() throws Exception {
        ShadowVerifier v = verifier(
                Map.of("products-write|tai nghe sony xm5", List.of("1", "2", "3", "4", "5"),
                        "products-v3|tai nghe sony xm5", List.of("1", "2", "3", "4", "5")),
                Set.of(), List.of("tai nghe sony xm5"));

        ShadowVerifier.ShadowReport report = v.verify("products-write", "products-v3");

        assertThat(report.passed()).isTrue();
        assertThat(report.mismatches()).isEmpty();
        assertThat(report.total()).isEqualTo(1);
    }

    @Test
    void mismatchedTop5_failsAndKeepsQuery() throws Exception {
        ShadowVerifier v = verifier(
                Map.of("products-write|wh-1000xm5", List.of("1", "2", "3", "4", "5"),
                        "products-v3|wh-1000xm5", List.of("1", "2", "3", "4", "9")),
                Set.of(), List.of("wh-1000xm5"));

        ShadowVerifier.ShadowReport report = v.verify("products-write", "products-v3");

        assertThat(report.passed()).isFalse();
        assertThat(report.mismatches()).hasSize(1);
        assertThat(report.mismatches().get(0).query()).isEqualTo("wh-1000xm5");
        assertThat(report.mismatches().get(0).sourceTop()).containsExactly("1", "2", "3", "4", "5");
        assertThat(report.mismatches().get(0).targetTop()).containsExactly("1", "2", "3", "4", "9");
    }

    @Test
    void deletedPseudoLabel_keptInFieldsNotDropped() throws Exception {
        // Pid "9" rot khoi target-top vi la tombstone: fields[] phai GIU
        // label "deleted" (cung voi "missing"/"extra"), khong duoc loc mat.
        ShadowVerifier v = verifier(
                Map.of("products-write|SP-12", List.of("12", "13"),
                        "products-v3|SP-12", List.of("13", "14")),
                Set.of("12"), List.of("SP-12"));

        ShadowVerifier.ShadowReport report = v.verify("products-write", "products-v3");

        assertThat(report.passed()).isFalse();
        List<String> fields = report.mismatches().get(0).fields();
        assertThat(fields).contains("deleted");
        assertThat(fields).contains("extra");
    }

    @Test
    void missingNonDeletedLabelledMissing() {
        List<String> fields = ShadowVerifier.diffFields(
                List.of("7", "8"), List.of("8", "9"), Set.of());

        assertThat(fields).contains("missing");
        assertThat(fields).doesNotContain("deleted");
    }

    @Test
    void defaults_shadow20QueriesDiffTop5Pid() {
        assertThat(ShadowVerifier.queryLimit()).isEqualTo(20);
        assertThat(ShadowVerifier.topN()).isEqualTo(5);
    }

    @Test
    void loadQueries_readsCopiedRelevanceCases() {
        List<String> queries = ShadowVerifier.loadQueries();

        assertThat(queries).isNotEmpty();
        assertThat(queries).contains("tai nghe sony xm5");
    }

    @Test
    void emptyQueryList_failsClosed() {
        ShadowVerifier v = verifier(Map.of(), Set.of(), List.of());

        assertThatThrownBy(() -> v.verify("products-write", "products-v3"))
                .isInstanceOf(IllegalStateException.class);
    }
}
