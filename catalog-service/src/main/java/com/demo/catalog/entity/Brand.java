package com.demo.catalog.entity;

import jakarta.persistence.*;

/**
 * Thương hiệu (master data).
 * <p>
 * - {@code slug} là khóa nghiệp vụ: product-service lưu vào field brand.
 */
@Entity
@Table(name = "brands", uniqueConstraints = @UniqueConstraint(columnNames = "slug"))
public class Brand {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String slug;

    @Column(nullable = false)
    private String name;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getSlug() { return slug; }
    public void setSlug(String slug) { this.slug = slug; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
}
