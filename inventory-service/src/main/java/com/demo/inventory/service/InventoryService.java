package com.demo.inventory.service;

import com.demo.inventory.entity.Inventory;
import com.demo.inventory.repository.InventoryRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/**
 * Nghiệp vụ tồn kho (WRITE-SIDE).
 * <p>
 * - Controller REST và gRPC server chỉ delegate, không chứa nghiệp vụ.
 * - Thay đổi ở đây đi qua CDC → Kafka → search-indexer → ES sau vài giây.
 */
@Service
public class InventoryService {

    /** Kho mặc định khi client không chỉ định (seed + dữ liệu cũ đều về đây). */
    public static final String DEFAULT_WAREHOUSE = "kho-chinh";

    private final InventoryRepository repository;

    public InventoryService(InventoryRepository repository) {
        this.repository = repository;
    }

    /** Nhập/cập nhật tồn kho (ghi đè số lượng hiện tại). */
    @Transactional
    public Inventory upsertStock(Long productId, int quantity) {
        return upsertStock(productId, quantity, null);
    }

    /** Nhập/cập nhật tồn kho cho 1 kho cụ thể (null = kho mặc định). */
    @Transactional
    public Inventory upsertStock(Long productId, int quantity, String warehouseId) {
        Inventory inv = repository.findById(productId).orElseGet(() -> {
            Inventory n = new Inventory();
            n.setProductId(productId);
            return n;
        });
        inv.setQuantity(quantity);
        if (warehouseId != null && !warehouseId.isBlank()) {
            inv.setWarehouseId(warehouseId.strip());
        } else if (inv.getWarehouseId() == null || inv.getWarehouseId().isBlank()) {
            inv.setWarehouseId(DEFAULT_WAREHOUSE);
        }
        return repository.save(inv);
    }

    /** Xem tồn kho (404 nếu chưa từng nhập kho cho productId này). */
    @Transactional(readOnly = true)
    public Inventory getByProductId(Long productId) {
        return repository.findById(productId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Chua co ton kho cho san pham " + productId));
    }

    /** Tồn hiện tại, chưa từng nhập thì coi như hết hàng (0). */
    @Transactional(readOnly = true)
    public int getQuantityOrZero(Long productId) {
        return repository.findById(productId).map(Inventory::getQuantity).orElse(0);
    }

    /** Tra bulk nhiều product 1 lần (backfill gRPC batch 100 id). */
    @Transactional(readOnly = true)
    public java.util.List<Inventory> getByProductIds(java.util.List<Long> productIds) {
        if (productIds == null || productIds.isEmpty()) {
            return java.util.List.of();
        }
        return repository.findAllById(productIds);
    }
}
