package com.demo.product.search;

import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;
import org.springframework.data.elasticsearch.annotations.InnerField;
import org.springframework.data.elasticsearch.annotations.MultiField;

import java.time.Instant;

/**
 * Read-model sản phẩm phía product-service (chỉ để ĐỌC từ Elasticsearch).
 * <p>
 * - Ánh xạ alias "products-read" do search-indexer ghi qua CDC.
 * - Tách khỏi entity Product (write-model Postgres) đúng tinh thần CQRS:
 *   sửa field ở đây không ảnh hưởng DB, và ngược lại.
 * - Học từ e-commerce: thêm searchText (gộp name + description),
 *   nameNoaccent (bản bỏ dấu), brand (filter) và version guard.
 */
@Document(indexName = "products-read")
public class ProductDoc {

    @Id
    private String id;

    /** Copy id dạng keyword để sort tie-break (ES cấm sort trực tiếp _id). */
    @Field(type = FieldType.Keyword)
    private String pid;

    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_search"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String name;

    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_search"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String description;

    @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_search")
    private String searchText;

    @Field(type = FieldType.Text, analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")
    private String nameNoaccent;

    @Field(type = FieldType.Keyword)
    private String brand;

    @Field(name = "brand_text", type = FieldType.Text, analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")
    private String brandText;

    @Field(type = FieldType.Nested)
    private java.util.List<java.util.Map<String, String>> attributes;

    @Field(type = FieldType.Double)
    private Double price;

    @Field(type = FieldType.Keyword)
    private String category;

    @Field(type = FieldType.Integer)
    private Integer stock;

    /** Tồn theo từng kho (nested): {warehouseId, qty, inStock}. */
    @Field(type = FieldType.Nested)
    private java.util.List<java.util.Map<String, Object>> stockByWarehouse;

    @Field(type = FieldType.Long)
    private Long productVersion;

    @Field(type = FieldType.Long)
    private Long stockVersion;

    @Field(type = FieldType.Date)
    private Instant updatedAt;

    /** Tombstone xóa mềm: có giá trị = hàng đã xóa, bị lọc khỏi mọi đường đọc. */
    @Field(name = "deleted_at", type = FieldType.Date)
    private Instant deletedAt;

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
