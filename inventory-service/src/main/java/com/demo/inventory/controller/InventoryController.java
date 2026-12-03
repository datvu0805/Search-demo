package com.demo.inventory.controller;

import com.demo.inventory.entity.Inventory;
import com.demo.inventory.service.InventoryService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.web.bind.annotation.*;

/**
 * REST tối thiểu để demo nhập/xuất kho — chỉ nhận request, nghiệp vụ ở {@link InventoryService}.
 */
@RestController
@RequestMapping("/api/inventory")
public class InventoryController {

    private final InventoryService service;

    public InventoryController(InventoryService service) {
        this.service = service;
    }

    /** Body nhập kho: tồn của sản phẩm nào, số lượng bao nhiêu, ở kho nào. */
    public record StockRequest(@NotNull Long productId, @Min(0) int quantity, String warehouseId) {
        public StockRequest(@NotNull Long productId, @Min(0) int quantity) {
            this(productId, quantity, null);
        }
    }

    /** Nhập/cập nhật tồn kho (ghi đè số lượng hiện tại). */
    @PostMapping
    public Inventory upsert(@Valid @RequestBody StockRequest req) {
        return service.upsertStock(req.productId(), req.quantity(), req.warehouseId());
    }

    /** Xem tồn kho hiện tại trong DB (để đối chiếu với ES). */
    @GetMapping("/{productId}")
    public Inventory byDb(@PathVariable("productId") Long productId) {
        return service.getByProductId(productId);
    }
}
