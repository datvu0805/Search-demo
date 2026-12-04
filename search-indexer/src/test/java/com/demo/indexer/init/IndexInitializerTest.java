package com.demo.indexer.init;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task 1 (versioned-index-backfill): version mục tiêu đọc từ env
 * {@code ES_INDEX_VERSION}, mặc định {@code "2"} (ở yên v2, không bump).
 * <p>
 * Env không set được từ unit test nên chỉ cover default + mapping tên index;
 * case override env verify bằng tay (khởi động indexer với ES_INDEX_VERSION=x).
 */
class IndexInitializerTest {

    @Test
    void resolveTargetVersion_defaultsToV2WhenEnvUnset() {
        // CI/dev không set ES_INDEX_VERSION -> ở yên v2.
        if (System.getenv("ES_INDEX_VERSION") == null) {
            assertThat(IndexInitializer.resolveTargetVersion()).isEqualTo("2");
        }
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
}
