package com.demo.inventory.controller;

import com.demo.inventory.entity.Inventory;
import com.demo.inventory.repository.InventoryRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.web.bind.annotation.*;

/**
 * REST tối thiểu để demo nhập/xuất kho.
 * <p>
 * - POST /api/inventory : nhập hoặc cập nhật tồn kho 1 sản phẩm.
 * - Thay đổi ở đây sẽ đi qua CDC -> Kafka -> search-indexer -> ES,
 *   nên search sẽ thấy số tồn mới sau vài giây.
 */
@RestController
@RequestMapping("/api/inventory")
public class InventoryController {

    private final InventoryRepository repository;

    public InventoryController(InventoryRepository repository) {
        this.repository = repository;
    }

    /** Body nhập kho: tồn của sản phẩm nào, số lượng bao nhiêu. */
    public record StockRequest(@NotNull Long productId, @Min(0) int quantity) {
    }

    /** Nhập/cập nhật tồn kho (ghi đè số lượng hiện tại). */
    @PostMapping
    public Inventory upsert(@Valid @RequestBody StockRequest req) {
        Inventory inv = repository.findById(req.productId()).orElseGet(() -> {
            Inventory n = new Inventory();
            n.setProductId(req.productId());
            return n;
        });
        inv.setQuantity(req.quantity());
        return repository.save(inv);
    }

    /** Xem tồn kho hiện tại trong DB (để đối chiếu với ES). */
    @GetMapping("/{productId}")
    public Inventory byDb(@PathVariable("productId") Long productId) {
        return repository.findById(productId).orElseThrow();
    }
}
