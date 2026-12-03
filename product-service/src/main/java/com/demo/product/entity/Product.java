package com.demo.product.entity;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Bảng products trong Postgres (WRITE-MODEL).
 * <p>
 * - Đây là "nguồn sự thật" cho thông tin sản phẩm.
 * - Debezium sẽ đọc WAL của bảng này rồi bắn event lên Kafka,
 *   search-indexer nghe rồi đẩy sang Elasticsearch (READ-MODEL).
 * - Vì vậy API search KHÔNG query bảng này.
 */
@Entity
@Table(name = "products")
public class Product {

    /** Khóa chính tự tăng, cũng là document _id trên Elasticsearch. */
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Tên sản phẩm, search full-text trên ES. */
    @Column(nullable = false)
    private String name;

    /** Mô tả chi tiết, search full-text trên ES. */
    @Column(columnDefinition = "TEXT")
    private String description;

    /** Giá bán, dùng filter khoảng giá. */
    @Column(nullable = false)
    private BigDecimal price;

    /** Danh mục, dùng filter exact-match (keyword). */
    private String category;

    /** Thương hiệu, dùng filter exact-match (keyword) — học từ search-service e-commerce. */
    private String brand;

    /**
     * Thuộc tính biến thể dạng JSON map, ví dụ {@code {"size":"M","color":"do"}}.
     * Nullable: ngành hàng không có biến thể thì null. Debezium bắn nguyên
     * string sang Kafka, search-indexer parse thành nested {@code attributes}.
     */
    @Column(columnDefinition = "TEXT")
    private String attributes;

    /** Thời điểm cập nhật, dùng để xử lý event đến trễ (chỉ nhận event mới hơn). */
    private Instant updatedAt;

    @PrePersist
    @PreUpdate
    void stamp() {
        updatedAt = Instant.now();
    }

    // ===== Getter/Setter giữ đơn giản cho demo (không dùng Lombok để dễ đọc) =====
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }
    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }
    public String getBrand() { return brand; }
    public void setBrand(String brand) { this.brand = brand; }
    public String getAttributes() { return attributes; }
    public void setAttributes(String attributes) { this.attributes = attributes; }
    public Instant getUpdatedAt() { return updatedAt; }
}
