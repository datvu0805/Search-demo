package com.demo.indexer.backfill;

import com.demo.inventory.grpc.InventoryProto;
import com.demo.inventory.grpc.InventoryServiceGrpc;
import com.demo.product.grpc.ProductProto;
import com.demo.product.grpc.ProductServiceGrpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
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
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub);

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
        BackfillRunner runner = new BackfillRunner(es, productStub, inventoryStub);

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
}
