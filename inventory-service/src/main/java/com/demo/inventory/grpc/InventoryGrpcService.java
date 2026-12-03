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
}
