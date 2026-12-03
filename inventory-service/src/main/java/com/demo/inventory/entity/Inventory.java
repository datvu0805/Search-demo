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
    public Instant getUpdatedAt() { return updatedAt; }
}
