package com.demo.indexer.backfill;

import com.demo.inventory.grpc.InventoryProto;
import com.demo.inventory.grpc.InventoryServiceGrpc;
import com.demo.product.grpc.ProductProto;
import com.demo.product.grpc.ProductServiceGrpc;
import com.demo.indexer.init.IndexInitializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.IndexOperations;
import org.springframework.data.elasticsearch.core.document.Document;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Task 3 (versioned-index-backfill): dry-run stream 3 product + bulk stock,
 * dem dung 3 va KHONG goi ES write.
 */
@ExtendWith(MockitoExtension.class)
class BackfillRunnerTest {

    @Mock
    ElasticsearchOperations es;
    @Mock
    ProductServiceGrpc.ProductServiceBlockingStub productStub;
    @Mock
    InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub;
    @Mock
    IndexInitializer initializer;

    private static ProductProto.ProductMessage msg(long id, String name, double price) {
        return ProductProto.ProductMessage.newBuilder()
                .setId(id)
                .setName(name)
                .setDescription("mo ta " + name)
                .setPrice(price)
                .setCategory("audio")
                .setBrand("sony")
                .setAttributes("{\"color\":\"den\"}")
                .setUpdatedAtMillis(1700000000000L + id)
                .build();
    }

    private void stubStream3() {
        when(productStub.streamProducts(any(ProductProto.StreamRequest.class)))
                .thenReturn(List.of(msg(1, "Loa A", 100), msg(2, "Loa B", 200), msg(3, "Loa C", 300)).iterator())
                .thenReturn(List.<ProductProto.ProductMessage>of().iterator());
        when(inventoryStub.getStocks(any(InventoryProto.GetStocksRequest.class)))
                .thenReturn(InventoryProto.GetStocksResponse.newBuilder()
                        .addEntries(InventoryProto.StockEntry.newBuilder()
                                .setProductId(1).setQuantity(5).setWarehouseId("kho-hcm").build())
                        .addEntries(InventoryProto.StockEntry.newBuilder()
                                .setProductId(2).setQuantity(0).setWarehouseId("").build())
                        .addEntries(InventoryProto.StockEntry.newBuilder()
                                .setProductId(3).setQuantity(7).setWarehouseId("kho-hn").build())
                        .build());
    }

    @Test
    void dryRun_countsThreeAndNeverWritesEs() {
        stubStream3();
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        BackfillRunner.BackfillResult result = runner.execute(0L, true, "products-v2-test");

        assertThat(result.streamed()).isEqualTo(3);
        assertThat(result.written()).isZero();
        assertThat(result.lastId()).isEqualTo(3L);
        verify(es, never()).save(anyList(), any(IndexCoordinates.class));
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void realRun_writesBulkOnceToTargetIndex() {
        stubStream3();
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        BackfillRunner.BackfillResult result = runner.execute(0L, false, "products-v2-test");

        assertThat(result.streamed()).isEqualTo(3);
        assertThat(result.written()).isEqualTo(3);
        ArgumentCaptor<List> docs = ArgumentCaptor.forClass(List.class);
        verify(es, times(1)).save(docs.capture(), any(IndexCoordinates.class));
        assertThat(docs.getValue()).hasSize(3);
    }

    @Test
    void targetIndexFor_normalizesVersionPrefix() {
        assertThat(BackfillRunner.targetIndexFor("v2-test")).isEqualTo("products-v2-test");
        assertThat(BackfillRunner.targetIndexFor("2-test")).isEqualTo("products-v2-test");
    }

    @Test
    void ensureTargetIndex_delegatesCreationToSharedBuilder() throws Exception {
        IndexOperations ops = mock(IndexOperations.class);
        when(es.indexOps(IndexCoordinates.of("products-v2-test"))).thenReturn(ops);
        when(ops.exists()).thenReturn(false);
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        runner.ensureTargetIndex("products-v2-test", "2-test");

        // Tao index di qua IndexInitializer (builder chung co synonym-env override),
        // khong tu doc raw settings JSON trong runner.
        verify(initializer, times(1)).createVersionedIndex("2-test");
        verify(ops, never()).create(anyMap(), any(Document.class));
    }

    @Test
    void ensureTargetIndex_normalizesLeadingVSoCreateMatchesWriteTarget() throws Exception {
        // BACKFILL_TARGET_VERSION=v2-test: tao index phai resolve ve dung
        // target se ghi (products-v2-test), khong phai products-vv2-test.
        IndexOperations ops = mock(IndexOperations.class);
        when(es.indexOps(IndexCoordinates.of("products-v2-test"))).thenReturn(ops);
        when(ops.exists()).thenReturn(false);
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        runner.ensureTargetIndex(BackfillRunner.targetIndexFor("v2-test"), "v2-test");

        assertThat(BackfillRunner.targetIndexFor("2-test")).isEqualTo("products-v2-test");
        verify(initializer, times(1)).createVersionedIndex("2-test");
    }

    @Test
    void ensureTargetIndex_skipsCreationWhenTargetExists() throws Exception {
        IndexOperations ops = mock(IndexOperations.class);
        when(es.indexOps(IndexCoordinates.of("products-v2-test"))).thenReturn(ops);
        when(ops.exists()).thenReturn(true);
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        runner.ensureTargetIndex("products-v2-test", "2-test");

        verify(initializer, never()).createVersionedIndex(any());
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void realRun_batchesBulkWritesByFiveHundred() {
        // 1200 doc stream qua 12 page 100 -> bulk 500/500/200.
        when(productStub.streamProducts(any(ProductProto.StreamRequest.class)))
                .thenAnswer(inv -> {
                    long last = inv.getArgument(0, ProductProto.StreamRequest.class).getLastId();
                    if (last >= 1200) {
                        return List.of().iterator();
                    }
                    List<ProductProto.ProductMessage> page = new ArrayList<>();
                    for (long id = last + 1; id <= Math.min(last + 100, 1200); id++) {
                        page.add(msg(id, "Sp " + id, id));
                    }
                    return page.iterator();
                });
        when(inventoryStub.getStocks(any(InventoryProto.GetStocksRequest.class)))
                .thenReturn(InventoryProto.GetStocksResponse.newBuilder().build());
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        BackfillRunner.BackfillResult result = runner.execute(0L, false, "products-v2-test");

        assertThat(result.streamed()).isEqualTo(1200);
        assertThat(result.written()).isEqualTo(1200);
        assertThat(result.lastId()).isEqualTo(1200L);
        ArgumentCaptor<List> docs = ArgumentCaptor.forClass(List.class);
        verify(es, times(3)).save(docs.capture(), any(IndexCoordinates.class));
        assertThat(docs.getAllValues()).hasSize(3);
        assertThat(docs.getAllValues().get(0)).hasSize(500);
        assertThat(docs.getAllValues().get(1)).hasSize(500);
        assertThat(docs.getAllValues().get(2)).hasSize(200);
    }

    @Test
    void dryRun_neverWritesEsEvenPastBulkThreshold() {
        when(productStub.streamProducts(any(ProductProto.StreamRequest.class)))
                .thenAnswer(inv -> {
                    long last = inv.getArgument(0, ProductProto.StreamRequest.class).getLastId();
                    if (last >= 600) {
                        return List.of().iterator();
                    }
                    List<ProductProto.ProductMessage> page = new ArrayList<>();
                    for (long id = last + 1; id <= Math.min(last + 100, 600); id++) {
                        page.add(msg(id, "Sp " + id, id));
                    }
                    return page.iterator();
                });
        when(inventoryStub.getStocks(any(InventoryProto.GetStocksRequest.class)))
                .thenReturn(InventoryProto.GetStocksResponse.newBuilder().build());
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub, initializer);

        BackfillRunner.BackfillResult result = runner.execute(0L, true, "products-v2-test");

        assertThat(result.streamed()).isEqualTo(600);
        assertThat(result.written()).isZero();
        verify(es, never()).save(anyList(), any(IndexCoordinates.class));
    }
}
