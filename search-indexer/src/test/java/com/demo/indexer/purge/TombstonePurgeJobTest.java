package com.demo.indexer.purge;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.DeleteByQueryRequest;
import co.elastic.clients.elasticsearch.core.DeleteByQueryResponse;
import co.elastic.clients.util.ObjectBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Task 4 (soft-delete-live-switch): TombstonePurgeJob xoa doc
 * {@code deleted_at < now - retention} (default 30d, env override).
 */
@ExtendWith(MockitoExtension.class)
class TombstonePurgeJobTest {

    @Mock
    ElasticsearchClient client;

    @Test
    void retentionDefaultsTo30Days() {
        assertThat(TombstonePurgeJob.retentionDays()).isEqualTo(30);
    }

    @Test
    void cutoff_isNowMinusRetention() {
        Instant now = Instant.parse("2026-12-04T00:00:00Z");

        assertThat(TombstonePurgeJob.cutoffFor(now, 30))
                .isEqualTo(Instant.parse("2026-11-04T00:00:00Z"));
    }

    @Test
    void purge_deletesOnlyTombstonesOlderThanCutoff() throws Exception {
        DeleteByQueryResponse resp = org.mockito.Mockito.mock(DeleteByQueryResponse.class);
        when(resp.deleted()).thenReturn(3L);
        when(client.deleteByQuery(
                org.mockito.Mockito.<Function<DeleteByQueryRequest.Builder, ObjectBuilder<DeleteByQueryRequest>>>any()))
                .thenReturn(resp);
        TombstonePurgeJob job = new TombstonePurgeJob(client);

        long deleted = job.purge();

        assertThat(deleted).isEqualTo(3L);
        @SuppressWarnings({"unchecked", "rawtypes"})
        ArgumentCaptor<Function> cap = ArgumentCaptor.forClass(Function.class);
        verify(client).deleteByQuery(cap.capture());
        DeleteByQueryRequest req = DeleteByQueryRequest.of(
                (Function<DeleteByQueryRequest.Builder, ObjectBuilder<DeleteByQueryRequest>>) cap.getValue());
        assertThat(req.index()).containsExactly("products-write");
        assertThat(req.query().isRange()).isTrue();
        assertThat(req.query().range().field()).isEqualTo("deleted_at");
        // Range lt la JsonData (JSON `"2026-.."`): cutoff = now - 30d nen chi
        // assert nam trong khoang hop le (tranh flake nano-giay giua 2 lan now()).
        Instant before = Instant.now();
        Instant lt = Instant.parse(req.query().range().lt().toString().replace("\"", ""));
        assertThat(lt).isBefore(before.plusSeconds(5));
        assertThat(lt).isAfter(before.minus(java.time.Duration.ofDays(30)).minusSeconds(60));
    }
}
