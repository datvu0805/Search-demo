package com.demo.catalog.service;

import com.demo.catalog.entity.Brand;
import com.demo.catalog.entity.Category;
import com.demo.catalog.repository.BrandRepository;
import com.demo.catalog.repository.CategoryRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

/**
 * Nghiệp vụ master data danh mục + thương hiệu.
 * <p>
 * - Slug trùng thì 409 (fail-fast để product-service không lưu rác).
 * - {@link #validate} cho product-service gọi kiểm tra trước khi ghi SP.
 */
@Service
public class CatalogService {

    private final CategoryRepository categories;
    private final BrandRepository brands;

    public CatalogService(CategoryRepository categories, BrandRepository brands) {
        this.categories = categories;
        this.brands = brands;
    }

    @Transactional(readOnly = true)
    public List<Category> listCategories() {
        return categories.findAllByOrderBySortOrderAscIdAsc();
    }

    @Transactional(readOnly = true)
    public List<Brand> listBrands() {
        return brands.findAllByOrderByNameAsc();
    }

    /** Kết quả kiểm tra slug cho product-service (bỏ trống = không kiểm tra). */
    public record Validation(boolean categoryValid, boolean brandValid) {
    }

    @Transactional(readOnly = true)
    public Validation validate(String categorySlug, String brandSlug) {
        boolean categoryValid = categorySlug == null || categorySlug.isBlank()
                || categories.findBySlug(categorySlug.strip()).isPresent();
        boolean brandValid = brandSlug == null || brandSlug.isBlank()
                || brands.findBySlug(brandSlug.strip()).isPresent();
        return new Validation(categoryValid, brandValid);
    }

    @Transactional
    public Category createCategory(String slug, String name, String parentSlug, int sortOrder) {
        String s = slug.strip().toLowerCase();
        categories.findBySlug(s).ifPresent(c -> {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Danh muc da ton tai: " + s);
        });
        Category c = new Category();
        c.setSlug(s);
        c.setName(name.strip());
        c.setParentSlug(parentSlug == null || parentSlug.isBlank() ? null : parentSlug.strip());
        c.setSortOrder(sortOrder);
        return categories.save(c);
    }

    @Transactional
    public Brand createBrand(String slug, String name) {
        String s = slug.strip().toLowerCase();
        brands.findBySlug(s).ifPresent(b -> {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Thuong hieu da ton tai: " + s);
        });
        Brand b = new Brand();
        b.setSlug(s);
        b.setName(name.strip());
        return brands.save(b);
    }
}
