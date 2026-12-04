package com.demo.product.grpc;

import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;
import org.springframework.data.domain.PageRequest;

import java.util.List;

/**
 * gRPC server quét bảng products cho backfill DB → ES (Task 2,
 * versioned-index-backfill).
 * <p>
 * - search-indexer gọi {@code StreamProducts} lặp lại với con trỏ
 *   {@code last_id} tăng dần để lấy toàn bộ bảng theo keyset id ASC,
 *   thay vì đọc lại CDC từ đầu khi build index versioned mới (Task 3).
 * - Message dùng qua outer class {@code ProductProto} (do java_outer_classname
 *   trong product.proto), cùng pattern với {@code InventoryProto}.
 */
@GrpcService
public class ProductGrpcService extends ProductServiceGrpc.ProductServiceImplBase {

    /** Trần page_size để 1 response không ôm quá nhiều RAM/timeout. */
    static final int MAX_PAGE_SIZE = 500;
    /** page_size mặc định khi client gửi 0/âm. */
    static final int DEFAULT_PAGE_SIZE = 100;

    private final ProductRepository repository;

    public ProductGrpcService(ProductRepository repository) {
        this.repository = repository;
    }

    @Override
    public void streamProducts(ProductProto.StreamRequest request,
                               StreamObserver<ProductProto.ProductMessage> observer) {
        int size = request.getPageSize() <= 0
                ? DEFAULT_PAGE_SIZE
                : Math.min(request.getPageSize(), MAX_PAGE_SIZE);
        List<Product> rows = repository.findByIdGreaterThanOrderByIdAsc(
                request.getLastId(), PageRequest.of(0, size));
        for (Product p : rows) {
            observer.onNext(toMessage(p));
        }
        observer.onCompleted();
    }

    /** Map entity → message (proto3 string không null được nên null → ""). */
    static ProductProto.ProductMessage toMessage(Product p) {
        ProductProto.ProductMessage.Builder b = ProductProto.ProductMessage.newBuilder()
                .setId(p.getId() == null ? 0 : p.getId())
                .setName(p.getName() == null ? "" : p.getName())
                .setDescription(p.getDescription() == null ? "" : p.getDescription())
                .setPrice(p.getPrice() == null ? 0 : p.getPrice().doubleValue())
                .setCategory(p.getCategory() == null ? "" : p.getCategory())
                .setBrand(p.getBrand() == null ? "" : p.getBrand())
                .setAttributes(p.getAttributes() == null ? "" : p.getAttributes());
        if (p.getUpdatedAt() != null) {
            b.setUpdatedAtMillis(p.getUpdatedAt().toEpochMilli());
        }
        return b.build();
    }
}
