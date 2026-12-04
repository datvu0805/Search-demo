package com.demo.inventory.grpc;

import com.demo.inventory.entity.Inventory;
import com.demo.inventory.service.InventoryService;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit test cho {@link InventoryGrpcService#getStocks} (mock InventoryService,
 * không cần DB/gRPC live — Step 2 của task-2-brief).
 */
class InventoryGrpcServiceTest {

    /** StreamObserver giả: gom response + ghi nhận completed. */
    private static class CollectingObserver implements StreamObserver<InventoryProto.GetStocksResponse> {
        final List<InventoryProto.GetStocksResponse> responses = new ArrayList<>();
        boolean completed;

        @Override
        public void onNext(InventoryProto.GetStocksResponse value) {
            responses.add(value);
        }

        @Override
        public void onError(Throwable t) {
            throw new IllegalStateException("observer loi", t);
        }

        @Override
        public void onCompleted() {
            completed = true;
        }
    }

    private static Inventory inventory(long productId, int qty, String warehouseId) {
        Inventory inv = new Inventory();
        inv.setProductId(productId);
        inv.setQuantity(qty);
        inv.setWarehouseId(warehouseId);
        return inv;
    }

    @Test
    void getStocks_3Id_traDungQty_thieuHangVe0() {
        InventoryService service = mock(InventoryService.class);
        when(service.getByProductIds(anyList())).thenReturn(List.of(
                inventory(1L, 5, "kho-chinh"),
                inventory(2L, 0, "kho-chinh")));
        // product 3 chưa từng nhập kho → service không trả về

        InventoryGrpcService server = new InventoryGrpcService(service);
        CollectingObserver out = new CollectingObserver();
        server.getStocks(InventoryProto.GetStocksRequest.newBuilder()
                .addProductIds(1L).addProductIds(2L).addProductIds(3L).build(), out);

        assertThat(out.completed).isTrue();
        assertThat(out.responses).hasSize(1);
        List<InventoryProto.StockEntry> entries = out.responses.get(0).getEntriesList();
        assertThat(entries).hasSize(3);
        assertThat(entries.get(0).getProductId()).isEqualTo(1L);
        assertThat(entries.get(0).getQuantity()).isEqualTo(5);
        assertThat(entries.get(0).getWarehouseId()).isEqualTo("kho-chinh");
        assertThat(entries.get(1).getProductId()).isEqualTo(2L);
        assertThat(entries.get(1).getQuantity()).isZero();
        // id thiếu: quantity 0 + warehouse rỗng (client dùng kho mặc định)
        assertThat(entries.get(2).getProductId()).isEqualTo(3L);
        assertThat(entries.get(2).getQuantity()).isZero();
        assertThat(entries.get(2).getWarehouseId()).isEmpty();
    }

    @Test
    void getStocks_requestRong_traRong() {
        InventoryService service = mock(InventoryService.class);
        when(service.getByProductIds(anyList())).thenReturn(List.of());

        CollectingObserver out = new CollectingObserver();
        new InventoryGrpcService(service).getStocks(
                InventoryProto.GetStocksRequest.getDefaultInstance(), out);

        assertThat(out.completed).isTrue();
        assertThat(out.responses.get(0).getEntriesList()).isEmpty();
    }
}
