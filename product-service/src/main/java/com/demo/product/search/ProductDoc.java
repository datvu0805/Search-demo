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
 * - Ánh xạ index "products" do search-indexer ghi qua CDC.
 * - Tách khỏi entity Product (write-model Postgres) đúng tinh thần CQRS:
 *   sửa field ở đây không ảnh hưởng DB, và ngược lại.
 */
@Document(indexName = "products")
public class ProductDoc {

    @Id
    private String id;

    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_fold"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String name;

    @MultiField(mainField = @Field(type = FieldType.Text, analyzer = "vi_fold", searchAnalyzer = "vi_fold"),
            otherFields = {@InnerField(suffix = "standard", type = FieldType.Text,
                    analyzer = "vi_standard_fold", searchAnalyzer = "vi_standard_fold")})
    private String description;

    @Field(type = FieldType.Double)
    private Double price;

    @Field(type = FieldType.Keyword)
    private String category;

    @Field(type = FieldType.Integer)
    private Integer stock;

    @Field(type = FieldType.Date)
    private Instant updatedAt;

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
