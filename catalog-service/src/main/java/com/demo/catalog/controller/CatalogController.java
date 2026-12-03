package com.demo.catalog.controller;

import com.demo.catalog.entity.Brand;
import com.demo.catalog.entity.Category;
import com.demo.catalog.service.CatalogService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST master data: UI + product-service gọi sang.
 * <p>
 * - GET danh sách: đổ dropdown filter (search) và form (admin).
 * - GET /validate: product-service kiểm tra slug trước khi ghi SP.
 */
@RestController
@RequestMapping("/api/catalog")
public class CatalogController {

    private final CatalogService service;

    public CatalogController(CatalogService service) {
        this.service = service;
    }

    @GetMapping("/categories")
    public List<Category> categories() {
        return service.listCategories();
    }

    @GetMapping("/brands")
    public List<Brand> brands() {
        return service.listBrands();
    }

    /** product-service gọi để fail-fast khi slug lạ (trả 2 cờ riêng để báo lỗi rõ). */
    @GetMapping("/validate")
    public Map<String, Boolean> validate(
            @RequestParam(value = "category", required = false) String category,
            @RequestParam(value = "brand", required = false) String brand) {
        var v = service.validate(category, brand);
        return Map.of("categoryValid", v.categoryValid(), "brandValid", v.brandValid());
    }

    public record CategoryRequest(
            @NotBlank String slug, @NotBlank String name,
            String parentSlug, int sortOrder) {
    }

    @PostMapping("/categories")
    public Category createCategory(@Valid @RequestBody CategoryRequest req) {
        return service.createCategory(req.slug(), req.name(), req.parentSlug(), req.sortOrder());
    }

    public record BrandRequest(@NotBlank String slug, @NotBlank String name) {
    }

    @PostMapping("/brands")
    public Brand createBrand(@Valid @RequestBody BrandRequest req) {
        return service.createBrand(req.slug(), req.name());
    }
}
