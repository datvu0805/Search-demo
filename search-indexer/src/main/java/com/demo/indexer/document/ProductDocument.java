package com.demo.indexer.document;

import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;
import org.springframework.data.elasticsearch.annotations.InnerField;
import org.springframework.data.elasticsearch.annotations.MultiField;

import java.time.Instant;

/**
 * Document sản phẩm trên Elasticsearch (READ-MODEL).
 * <p>
 * - Được search-indexer ghi vào mỗi khi có event CDC từ Kafka.
 * - API search của product-service query vào index này, không query Postgres.
 * - Field updatedAt dùng để bỏ qua event cũ đến trễ (giữ idempotent).
 */
@Document(indexName = "products")
public class ProductDocument {

    /** Dùng chung id với Postgres để upsert dễ dàng. */
    @Id
    private String id;

    /**
     * Tên: search full-text tiếng Việt (CocCoc tokenizer, khớp từ gộp) +
     * sub-field `standard` tách từ thường (khớp từng từ đơn, gõ không dấu vẫn ra).
     */
    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_fold"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String name;

    /** Mô tả: tương tự name (gộp + từng từ). */
    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_fold"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String description;

    /** Giá: filter khoảng giá + sort. */
    @Field(type = FieldType.Double)
    private Double price;

    /** Danh mục: filter exact-match. */
    @Field(type = FieldType.Keyword)
    private String category;

    /** Tồn kho: enrich từ inventory-service qua gRPC. */
    @Field(type = FieldType.Integer)
    private Integer stock;

    /** Thời điểm cập nhật gần nhất, để so sánh event mới/cũ. */
    @Field(type = FieldType.Date)
    private Instant updatedAt;

    // Getter/Setter
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public Double getPrice() { return price; }
    public void setPrice(Double price) { this.price = price; }
    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }
    public Integer getStock() { return stock; }
    public void setStock(Integer stock) { this.stock = stock; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
