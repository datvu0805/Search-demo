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
 * - Học từ e-commerce search-service: thêm {@code searchText} (gộp
 *   name + description để tăng recall), {@code nameNoaccent} (bản bỏ dấu
 *   dự phòng khi query không dấu), {@code brand} (filter), và
 *   {@code productVersion}/{@code stockVersion} (guard chống event cũ
 *   ghi đè khi replay 2 nguồn product/inventory độc lập).
 */
@Document(indexName = "products-v2")
public class ProductDocument {

    /** Dùng chung id với Postgres để upsert dễ dàng. */
    @Id
    private String id;

    /**
     * Bản copy id dạng keyword để sort tie-break (ES cấm sort trực tiếp
     * trên _id vì cần fielddata). Học từ e-commerce: họ sort theo
     * productId keyword, không bao giờ sort _id.
     */
    @Field(type = FieldType.Keyword)
    private String pid;

    /**
     * Tên: search full-text tiếng Việt (CocCoc tokenizer, khớp từ gộp) +
     * sub-field `standard` tách từ thường (khớp từng từ đơn, gõ không dấu vẫn ra).
     */
    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_search"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String name;

    /** Mô tả: tương tự name (gộp + từng từ). */
    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_search"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String description;

    /** Gộp name + description: tăng recall kiểu e-commerce (searchText). */
    @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_search")
    private String searchText;

    /** Bản tên bỏ dấu (dự phòng khi query không dấu). */
    @Field(type = FieldType.Text, analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")
    private String nameNoaccent;

    /** Thương hiệu: filter exact-match. */
    @Field(type = FieldType.Keyword)
    private String brand;

    /** Thương hiệu dạng text để tính điểm brand (query match brand_text^2). */
    @Field(name = "brand_text", type = FieldType.Text, analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")
    private String brandText;

    /** Biến thể size/color (nested name/value), parse từ cột attributes JSON của Postgres. */
    @Field(type = FieldType.Nested)
    private java.util.List<java.util.Map<String, String>> attributes;

    /** Giá: filter khoảng giá + sort. */
    @Field(type = FieldType.Double)
    private Double price;

    /** Danh mục: filter exact-match. */
    @Field(type = FieldType.Keyword)
    private String category;

    /** Tồn kho: enrich từ inventory-service qua gRPC. */
    @Field(type = FieldType.Integer)
    private Integer stock;

    /**
     * Tồn theo từng kho (nested, kiểu e-commerce): mỗi entry
     * {warehouseId, qty, inStock}. Tổng stock = tổng qty các entry.
     */
    @Field(type = FieldType.Nested)
    private java.util.List<java.util.Map<String, Object>> stockByWarehouse;

    /** Version guard 2 nguồn: event product cũ hơn thì bỏ qua. */
    @Field(type = FieldType.Long)
    private Long productVersion;

    /** Version guard 2 nguồn: event inventory cũ hơn thì bỏ qua. */
    @Field(type = FieldType.Long)
    private Long stockVersion;

    /** Thời điểm cập nhật gần nhất, để so sánh event mới/cũ. */
    @Field(type = FieldType.Date)
    private Instant updatedAt;

    /**
     * Soft-delete (tombstone trong doc, mapping v3): null = đang bán;
     * có giá trị = thời điểm xóa (epoch millis của event delete).
     * Read-path lọc doc có field này; script Painless chặn event cũ
     * hồi sinh và chỉ cho event mới hơn resurrect.
     */
    @Field(name = "deleted_at", type = FieldType.Date)
    private Instant deletedAt;

    // Getter/Setter
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getPid() { return pid; }
    public void setPid(String pid) { this.pid = pid; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public String getSearchText() { return searchText; }
    public void setSearchText(String searchText) { this.searchText = searchText; }
    public String getNameNoaccent() { return nameNoaccent; }
    public void setNameNoaccent(String nameNoaccent) { this.nameNoaccent = nameNoaccent; }
    public String getBrand() { return brand; }
    public void setBrand(String brand) { this.brand = brand; }
    public String getBrandText() { return brandText; }
    public void setBrandText(String brandText) { this.brandText = brandText; }
    public java.util.List<java.util.Map<String, String>> getAttributes() { return attributes; }
    public void setAttributes(java.util.List<java.util.Map<String, String>> attributes) { this.attributes = attributes; }
    public Double getPrice() { return price; }
    public void setPrice(Double price) { this.price = price; }
    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }
    public Integer getStock() { return stock; }
    public void setStock(Integer stock) { this.stock = stock; }
    public java.util.List<java.util.Map<String, Object>> getStockByWarehouse() { return stockByWarehouse; }
    public void setStockByWarehouse(java.util.List<java.util.Map<String, Object>> stockByWarehouse) {
        this.stockByWarehouse = stockByWarehouse;
    }
    public Long getProductVersion() { return productVersion; }
    public void setProductVersion(Long productVersion) { this.productVersion = productVersion; }
    public Long getStockVersion() { return stockVersion; }
    public void setStockVersion(Long stockVersion) { this.stockVersion = stockVersion; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
    public Instant getDeletedAt() { return deletedAt; }
    public void setDeletedAt(Instant deletedAt) { this.deletedAt = deletedAt; }
}
