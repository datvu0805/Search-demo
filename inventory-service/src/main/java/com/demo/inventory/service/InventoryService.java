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

    private final InventoryRepository repository;

    public InventoryService(InventoryRepository repository) {
        this.repository = repository;
    }

    /** Nhập/cập nhật tồn kho (ghi đè số lượng hiện tại). */
    @Transactional
    public Inventory upsertStock(Long productId, int quantity) {
        Inventory inv = repository.findById(productId).orElseGet(() -> {
            Inventory n = new Inventory();
            n.setProductId(productId);
            return n;
        });
        inv.setQuantity(quantity);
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
}
