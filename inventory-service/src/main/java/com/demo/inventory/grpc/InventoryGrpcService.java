package com.demo.inventory.grpc;

import com.demo.inventory.repository.InventoryRepository;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;

/**
 * gRPC server cung cấp tồn kho cho các service khác.
 * <p>
 * - product-service gọi khi cần hiển thị tồn kho kèm sản phẩm.
 * - search-indexer gọi khi enrich document ES (đảm bảo số tồn mới nhất,
 *   phòng khi event CDC inventory đến trễ hơn event product).
 * <p>
 * - Message dùng qua outer class {@code InventoryProto} (do java_outer_classname trong .proto).
 */
@GrpcService
public class InventoryGrpcService extends InventoryServiceGrpc.InventoryServiceImplBase {

    private final InventoryRepository repository;

    public InventoryGrpcService(InventoryRepository repository) {
        this.repository = repository;
    }

    @Override
    public void getStock(InventoryProto.GetStockRequest request,
                         StreamObserver<InventoryProto.StockResponse> observer) {
        // Tìm tồn kho, không có thì coi như hết hàng (0) để search vẫn hiển thị được.
        int qty = repository.findById(request.getProductId())
                .map(inv -> inv.getQuantity())
                .orElse(0);
        InventoryProto.StockResponse resp = InventoryProto.StockResponse.newBuilder()
                .setProductId(request.getProductId())
                .setQuantity(qty)
                .build();
        observer.onNext(resp);
        observer.onCompleted();
    }
}
