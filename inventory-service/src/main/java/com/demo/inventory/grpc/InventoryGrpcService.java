package com.demo.inventory.grpc;

import com.demo.inventory.service.InventoryService;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;

/**
 * gRPC server cung cấp tồn kho cho các service khác — chỉ nhận request, nghiệp vụ ở {@link InventoryService}.
 * <p>
 * - product-service gọi khi cần hiển thị tồn kho kèm sản phẩm.
 * - search-indexer gọi khi enrich document ES (đảm bảo số tồn mới nhất,
 *   phòng khi event CDC inventory đến trễ hơn event product).
 * <p>
 * - Message dùng qua outer class {@code InventoryProto} (do java_outer_classname trong .proto).
 */
@GrpcService
public class InventoryGrpcService extends InventoryServiceGrpc.InventoryServiceImplBase {

    private final InventoryService service;

    public InventoryGrpcService(InventoryService service) {
        this.service = service;
    }

    @Override
    public void getStock(InventoryProto.GetStockRequest request,
                         StreamObserver<InventoryProto.StockResponse> observer) {
        int qty = service.getQuantityOrZero(request.getProductId());
        InventoryProto.StockResponse resp = InventoryProto.StockResponse.newBuilder()
                .setProductId(request.getProductId())
                .setQuantity(qty)
                .build();
        observer.onNext(resp);
        observer.onCompleted();
    }

    /**
     * Tra bulk tồn kho (backfill DB → ES batch 100 id/lần).
     * <p>
     * - Trả 1 entry cho MỌI product_id được hỏi (giữ thứ tự request):
     *   chưa từng nhập kho → quantity 0 + warehouse rỗng (client dùng kho
     *   mặc định {@code kho-chinh}), cùng ngữ nghĩa với {@code getStock}.
     */
    @Override
    public void getStocks(InventoryProto.GetStocksRequest request,
                          StreamObserver<InventoryProto.GetStocksResponse> observer) {
        java.util.Map<Long, com.demo.inventory.entity.Inventory> found = new java.util.HashMap<>();
        for (com.demo.inventory.entity.Inventory inv : service.getByProductIds(request.getProductIdsList())) {
            found.put(inv.getProductId(), inv);
        }
        InventoryProto.GetStocksResponse.Builder resp = InventoryProto.GetStocksResponse.newBuilder();
        for (long pid : request.getProductIdsList()) {
            com.demo.inventory.entity.Inventory inv = found.get(pid);
            InventoryProto.StockEntry.Builder e = InventoryProto.StockEntry.newBuilder()
                    .setProductId(pid);
            if (inv != null) {
                e.setQuantity(inv.getQuantity());
                if (inv.getWarehouseId() != null) {
                    e.setWarehouseId(inv.getWarehouseId());
                }
            }
            resp.addEntries(e.build());
        }
        observer.onNext(resp.build());
        observer.onCompleted();
    }
}
