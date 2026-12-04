package com.demo.indexer.migration;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.UpdateRequest;
import com.demo.indexer.dlq.DlqService;
import com.demo.indexer.document.ProductDocument;
import com.demo.indexer.init.IndexInitializer;
import com.demo.indexer.service.ProductIndexService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.IndexOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Task 3 (soft-delete-live-switch): MigrationService dual-write + verify +
 * cutover + rollback; ProductIndexService fan-out moi write sang target.
 */
@ExtendWith(MockitoExtension.class)
class MigrationServiceTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Mock
    ElasticsearchOperations es;
    @Mock
    ElasticsearchClient client;
    @Mock
    IndexInitializer initializer;
    @Mock
    DlqService dlqService;
    @Mock
    IndexOperations indexOps;

    MigrationService service;
    ProductIndexService pis;

    @BeforeEach
    void setUp() {
        service = spy(new MigrationService(initializer, es, client, dlqService));
        service.setVerifyIntervalMs(0);
        lenient().when(es.indexOps(any(IndexCoordinates.class))).thenReturn(indexOps);
        lenient().when(indexOps.exists()).thenReturn(false);
        pis = new ProductIndexService(es, client);
        pis.setMigrationService(service);
    }

    private void stubVerifySuccess() {
        doReturn(0L).when(service).currentLag();
        doReturn(10L).when(service).countOf(IndexInitializer.WRITE_ALIAS);
        doReturn(10L).when(service).countOf("products-v3");
    }

    private void stubVerifyLagBlocked() {
        doReturn(9999L).when(service).currentLag();
        lenient().doReturn(10L).when(service).countOf(anyString());
    }

    private void stubShadowPass() {
        ShadowVerifier shadow = new ShadowVerifier(
                (index, q, topN) -> List.of("A"),
                (index, ids) -> java.util.Set.of(),
                List.of("tai nghe sony xm5"));
        service.setShadowVerifier(shadow);
    }

    private static ObjectNode productPayload() {
        ObjectNode after = JSON.createObjectNode();
        after.put("id", "7");
        after.put("name", "Tai nghe Sony");
        after.put("brand", "sony");
        after.put("price", 100);
        after.put("category", "audio");
        after.put("updatedAt", 1700000000000L);
        ObjectNode payload = JSON.createObjectNode();
        payload.put("op", "c");
        payload.set("after", after);
        payload.put("ts_ms", 1700000000000L);
        return payload;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private List<String> updatedIndices() throws Exception {
        ArgumentCaptor<UpdateRequest> cap = ArgumentCaptor.forClass(UpdateRequest.class);
        verify(client, times(2)).update(cap.capture(), eq(ProductDocument.class));
        return cap.getAllValues().stream().map(r -> (String) r.index()).toList();
    }

    @Test
    void versionNormalize_startV3TargetsProductsV3AndSwitches() throws Exception {
        stubVerifySuccess();
        stubShadowPass();

        MigrationService.MigrationStatus st = service.start("v3");

        assertThat(st.state()).isEqualTo(MigrationService.State.DONE);
        assertThat(st.targetIndex()).isEqualTo("products-v3");
        verify(initializer).switchAliasesTo("products-v3");
        // Switch xong tat dual-write.
        assertThat(service.getDualWriteTarget()).isNull();
    }

    @Test
    void highLag_doesNotSwitchAndKeepsDualWriteOn() throws Exception {
        stubVerifyLagBlocked();

        MigrationService.MigrationStatus st = service.start("3");

        assertThat(st.state()).isEqualTo(MigrationService.State.FAILED);
        verify(initializer, never()).switchAliasesTo(anyString());
        // Giu dual-write de target tiep tuc bat kip; operator sua lag roi start lai.
        assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");
    }

    @Test
    void dualWriteOn_productDeleteInventoryEventsGoToBothIndices() throws Exception {
        stubVerifyLagBlocked();
        service.start("3");
        assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");

        // Product event -> 2 index.
        pis.applyProductEvent(productPayload());
        assertThat(updatedIndices()).containsExactlyInAnyOrder("products-write", "products-v3");

        // Delete event (tombstone) -> 2 index.
        clearInvocations(client);
        ObjectNode before = JSON.createObjectNode();
        before.put("id", "7");
        ObjectNode del = JSON.createObjectNode();
        del.put("op", "d");
        del.set("before", before);
        del.put("ts_ms", 1700000005000L);
        pis.applyProductEvent(del);
        assertThat(updatedIndices()).containsExactlyInAnyOrder("products-write", "products-v3");

        // Inventory event -> 2 index.
        clearInvocations(client);
        ObjectNode invAfter = JSON.createObjectNode();
        invAfter.put("product_id", "7");
        invAfter.put("quantity", 5);
        invAfter.put("warehouse_id", "kho-hcm");
        ObjectNode inv = JSON.createObjectNode();
        inv.put("op", "c");
        inv.set("after", invAfter);
        inv.put("ts_ms", 1700000001000L);
        pis.applyInventoryEvent(inv);
        assertThat(updatedIndices()).containsExactlyInAnyOrder("products-write", "products-v3");

        // Toggle off (abort) -> chi con 1 index.
        clearInvocations(client);
        service.abort();
        pis.applyProductEvent(productPayload());
        ArgumentCaptor<UpdateRequest> cap = ArgumentCaptor.forClass(UpdateRequest.class);
        verify(client, times(1)).update(cap.capture(), eq(ProductDocument.class));
        assertThat(cap.getValue().index()).isEqualTo("products-write");
    }

    @Test
    void abort_clearsDualWriteAndMarksAborted() throws Exception {
        stubVerifyLagBlocked();
        service.start("3");
        assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");

        MigrationService.MigrationStatus st = service.abort();

        assertThat(st.state()).isEqualTo(MigrationService.State.ABORTED);
        assertThat(service.getDualWriteTarget()).isNull();
    }

    @Test
    void rollback_switchesAliasesBackToV2() throws Exception {
        lenient().when(indexOps.exists()).thenReturn(true);

        MigrationService.MigrationStatus st = service.rollback("2");

        assertThat(st.state()).isEqualTo(MigrationService.State.ROLLED_BACK);
        assertThat(st.targetIndex()).isEqualTo("products-v2");
        verify(initializer).switchAliasesTo("products-v2");
        assertThat(service.getDualWriteTarget()).isNull();
    }

    @Test
    void concurrentAbort_midRunTerminatesAbortedPromptly() throws Exception {
        // start block lâu trong verify (lag rớt + sleep dài); abort từ thread
        // khác phải vào được ngay (không kẹt sau monitor của start) và start
        // kết thúc ABORTED promptly thay vì chạy hết full run.
        stubVerifyLagBlocked();
        service.setVerifyIntervalMs(30_000);
        AtomicReference<MigrationService.MigrationStatus> result = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                result.set(service.start("3"));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        t.start();
        long deadline = System.currentTimeMillis() + 10_000;
        while (service.getDualWriteTarget() == null && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");

        long abortAt = System.currentTimeMillis();
        MigrationService.MigrationStatus abortStatus = service.abort();
        assertThat(System.currentTimeMillis() - abortAt).isLessThan(2_000);
        assertThat(abortStatus.state()).isEqualTo(MigrationService.State.ABORTED);

        t.join(10_000);
        assertThat(t.isAlive()).isFalse();
        assertThat(result.get().state()).isEqualTo(MigrationService.State.ABORTED);
        assertThat(service.getDualWriteTarget()).isNull();
        assertThat(service.status().state()).isEqualTo(MigrationService.State.ABORTED);
    }

    @Test
    void abort_afterDoneIsNoOp() throws Exception {
        stubVerifySuccess();
        stubShadowPass();
        MigrationService.MigrationStatus done = service.start("v3");
        assertThat(done.state()).isEqualTo(MigrationService.State.DONE);

        MigrationService.MigrationStatus st = service.abort();

        assertThat(st.state()).isEqualTo(MigrationService.State.DONE);
        assertThat(service.status().message()).isEqualTo(done.message());
    }

    @Test
    void rollback_whileInProgressIsRefused() throws Exception {
        stubVerifyLagBlocked();
        service.setVerifyIntervalMs(30_000);
        AtomicReference<MigrationService.MigrationStatus> result = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                result.set(service.start("3"));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        t.start();
        try {
            long deadline = System.currentTimeMillis() + 10_000;
            while (service.getDualWriteTarget() == null && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");

            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalStateException.class, () -> service.rollback("2"));
            verify(initializer, never()).switchAliasesTo(anyString());
        } finally {
            service.abort();
            t.join(10_000);
        }
        assertThat(t.isAlive()).isFalse();
        assertThat(result.get().state()).isEqualTo(MigrationService.State.ABORTED);
    }

    @Test
    void shadowMismatch_blocksSwitchAndKeepsDualWriteOn() throws Exception {
        stubVerifySuccess();
        ShadowVerifier shadow = new ShadowVerifier(
                (index, q, topN) -> index.equals("products-v3") ? List.of("X") : List.of("Y"),
                (index, ids) -> java.util.Set.of(),
                List.of("tai nghe sony xm5"));
        service.setShadowVerifier(shadow);

        MigrationService.MigrationStatus st = service.start("3");

        assertThat(st.state()).isEqualTo(MigrationService.State.FAILED);
        assertThat(st.message()).containsIgnoringCase("shadow");
        verify(initializer, never()).switchAliasesTo(anyString());
        assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");
    }

    @Test
    void absentShadowVerifier_blocksSwitchAndKeepsDualWriteOn() throws Exception {
        // Fail-closed: khong set ShadowVerifier bean -> verify FAILED, CHAN switch,
        // GIU dual-write (truoc day fail-open: skip + switch).
        stubVerifySuccess();

        MigrationService.MigrationStatus st = service.start("3");

        assertThat(st.state()).isEqualTo(MigrationService.State.FAILED);
        assertThat(st.message()).containsIgnoringCase("shadow-verifier");
        verify(initializer, never()).switchAliasesTo(anyString());
        assertThat(service.getDualWriteTarget()).isEqualTo("products-v3");
    }

    @Test
    void lagReport_mapsToStatusShape() {
        // Shape Task 4 drive end-to-end: state/version/target/dualWrite/lag/counts/message.
        lenient().when(dlqService.lag()).thenReturn(
                new DlqService.LagReport(Map.of("dbserver1.public.products", 4L), 1L));

        MigrationService.MigrationStatus st = service.status();

        assertThat(st.state()).isEqualTo(MigrationService.State.IDLE);
        assertThat(st.dualWriteTarget()).isNull();
        assertThat(st.message()).isNotBlank();
    }
}
