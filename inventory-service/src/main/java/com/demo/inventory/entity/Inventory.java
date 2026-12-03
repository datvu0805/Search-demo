package com.demo.inventory.entity;

import jakarta.persistence.*;
import java.time.Instant;

/**
 * Bảng inventory trong DB riêng của inventory-service (WRITE-MODEL của kho).
 * <p>
 * - Mỗi dòng là tồn kho của 1 productId (không join DB với product-service,
 *   đúng chuẩn microservice: mỗi service 1 DB).
 * - Thay đổi bảng này cũng được Debezium bắt qua CDC để search-indexer cập nhật ES.
 */
@Entity
@Table(name = "inventory")
public class Inventory {

    /** Dùng luôn productId làm khóa chính để join dễ với product. */
    @Id
    private Long productId;

    /** Số lượng tồn. */
    private int quantity;

    /**
     * Mã kho của dòng tồn này (kiểu e-commerce: stockByWarehouse).
     * Demo hiện tại mỗi product 1 kho; cấu trúc ES đã là nested để sau này
     * tách khóa chính composite (productId + warehouseId) mà không đổi mapping.
     */
    private String warehouseId;

    private Instant updatedAt;

    @PrePersist
    @PreUpdate
    void stamp() {
        updatedAt = Instant.now();
    }

    public Long getProductId() { return productId; }
    public void setProductId(Long productId) { this.productId = productId; }
    public int getQuantity() { return quantity; }
    public void setQuantity(int quantity) { this.quantity = quantity; }
    public String getWarehouseId() { return warehouseId; }
    public void setWarehouseId(String warehouseId) { this.warehouseId = warehouseId; }
    public Instant getUpdatedAt() { return updatedAt; }
}
