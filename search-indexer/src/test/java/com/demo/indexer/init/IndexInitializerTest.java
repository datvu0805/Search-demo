package com.demo.indexer.init;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.IndexOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Task 1 (versioned-index-backfill): version mục tiêu đọc từ env
 * {@code ES_INDEX_VERSION}, mặc định {@code "2"} (ở yên v2, không bump).
 * <p>
 * Env không set được từ unit test nên chỉ cover default + mapping tên index;
 * case override env verify bằng tay (khởi động indexer với ES_INDEX_VERSION=x).
 */
@ExtendWith(MockitoExtension.class)
class IndexInitializerTest {

    @Mock
    ElasticsearchOperations es;

    @Mock
    ElasticsearchClient client;

    @Test
    void resolveTargetVersion_defaultsToV2WhenEnvUnset() {
        // CI/dev không set ES_INDEX_VERSION -> ở yên v2.
        if (System.getenv("ES_INDEX_VERSION") == null) {
            assertThat(IndexInitializer.resolveTargetVersion()).isEqualTo("2");
        }
    }

    @Test
    void indexNameFor_normalizesVPrefix() {
        assertThat(IndexInitializer.indexNameFor("v3")).isEqualTo("products-v3");
        assertThat(IndexInitializer.indexNameFor("3")).isEqualTo("products-v3");
    }

    @Test
    void mappingResourceFor_prefersVersionedFileFallsBackToLegacy() {
        assertThat(IndexInitializer.mappingResourceFor("3")).isEqualTo("es/products-mapping-v3.json");
        assertThat(IndexInitializer.mappingResourceFor("v3")).isEqualTo("es/products-mapping-v3.json");
        assertThat(IndexInitializer.mappingResourceFor("2")).isEqualTo("es/products-mapping.json");
    }

    @Test
    void indexNameFor_buildsVersionedName() {
        assertThat(IndexInitializer.indexNameFor("2")).isEqualTo("products-v2");
        assertThat(IndexInitializer.indexNameFor("3")).isEqualTo("products-v3");
    }

    @Test
    void aliases_haveExpectedNames() {
        assertThat(IndexInitializer.READ_ALIAS).isEqualTo("products-read");
        assertThat(IndexInitializer.WRITE_ALIAS).isEqualTo("products-write");
    }

    @Test
    void buildAliasSwitchActions_removesEverywhereBeforeAddingTarget() {
        // Alias dang kep o v1 + index test cu: phai go het truoc khi gan target.
        var actions = IndexInitializer.buildAliasSwitchActions(
                new java.util.LinkedHashSet<>(
                        java.util.List.of("products", "products-v9", "products-v2-test")),
                "products-v2");

        var all = actions.getActions();
        // 3 index cu x 2 alias = 6 Remove, sau do 2 Add vao target.
        assertThat(all).hasSize(8);
        assertThat(all.subList(0, 6)).allMatch(
                a -> a instanceof org.springframework.data.elasticsearch.core.index.AliasAction.Remove);
        assertThat(all.subList(6, 8)).allMatch(
                a -> a instanceof org.springframework.data.elasticsearch.core.index.AliasAction.Add);
        var removed = new java.util.HashSet<String>();
        for (var a : all.subList(0, 6)) {
            removed.add(a.getParameters().getIndices()[0] + "|" + a.getParameters().getAliases()[0]);
        }
        assertThat(removed).containsExactlyInAnyOrder(
                "products|products-read", "products|products-write",
                "products-v9|products-read", "products-v9|products-write",
                "products-v2-test|products-read", "products-v2-test|products-write");
        for (var a : all.subList(6, 8)) {
            assertThat(a.getParameters().getIndices()).containsExactly("products-v2");
        }
        assertThat(all.subList(6, 8).stream()
                .map(a -> a.getParameters().getAliases()[0]).toList())
                .containsExactlyInAnyOrder("products-read", "products-write");
    }

    @Test
    void buildAliasSwitchActions_skipsRemoveWhenAlreadyOnTarget() {
        var actions = IndexInitializer.buildAliasSwitchActions(
                java.util.Set.of("products-v2"), "products-v2");
        // Da o target: chi 2 Add (idempotent), khong Remove.
        assertThat(actions.getActions()).hasSize(2);
        assertThat(actions.getActions()).allMatch(
                a -> a instanceof org.springframework.data.elasticsearch.core.index.AliasAction.Add);
    }

    @Test
    void run_completesWhenReindexFails() {
        // Reindex nổ (transient ES hiccup lúc deploy) -> run() degrade-and-continue:
        // KHÔNG ném, startup tiếp tục phục vụ trên alias cũ.
        IndexOperations indexOps = mock(IndexOperations.class);
        when(es.indexOps(any(IndexCoordinates.class))).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(true);
        try {
            when(client.reindex(any(java.util.function.Function.class)))
                    .thenThrow(new RuntimeException("transient ES hiccup"));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        assertDoesNotThrow(() -> new IndexInitializer(es, client).run(null));
    }
}
