package com.demo.catalog.entity;

import jakarta.persistence.*;

/**
 * Danh mục sản phẩm (master data).
 * <p>
 * - {@code slug} là khóa nghiệp vụ: product-service lưu đúng slug này vào
 *   field category (filter exact-match trên ES).
 * - {@code parentSlug} cho cây 2 cấp demo (null = gốc). Đủ cho demo;
 *   cần cây sâu thì thay bằng materialized path như catalog e-commerce.
 */
@Entity
@Table(name = "categories", uniqueConstraints = @UniqueConstraint(columnNames = "slug"))
public class Category {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String slug;

    @Column(nullable = false)
    private String name;

    private String parentSlug;

    private int sortOrder;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getSlug() { return slug; }
    public void setSlug(String slug) { this.slug = slug; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getParentSlug() { return parentSlug; }
    public void setParentSlug(String parentSlug) { this.parentSlug = parentSlug; }
    public int getSortOrder() { return sortOrder; }
    public void setSortOrder(int sortOrder) { this.sortOrder = sortOrder; }
}
