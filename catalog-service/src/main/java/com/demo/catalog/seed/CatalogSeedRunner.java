package com.demo.catalog.seed;

import com.demo.catalog.entity.Brand;
import com.demo.catalog.entity.Category;
import com.demo.catalog.repository.BrandRepository;
import com.demo.catalog.repository.CategoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Seed master data demo (chỉ chạy khi cả 2 bảng còn trống).
 * <p>
 * - Slug phải khớp với {@code SeedRunner} bên product-service và
 *   {@code SEARCH_SYNONYMS_LINES} (không tự ý đổi slug cũ).
 */
@Component
public class CatalogSeedRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(CatalogSeedRunner.class);

    private final CategoryRepository categories;
    private final BrandRepository brands;

    public CatalogSeedRunner(CategoryRepository categories, BrandRepository brands) {
        this.categories = categories;
        this.brands = brands;
    }

    @Override
    public void run(String... args) {
        if (categories.count() == 0) {
            List<Category> cats = List.of(
                    cat("dien-tu", "Điện tử", null, 1),
                    cat("thoi-trang", "Thời trang", null, 2),
                    cat("sach", "Sách", null, 3),
                    cat("gia-dung", "Gia dụng", null, 4),
                    cat("dien-thoai", "Điện thoại", "dien-tu", 11),
                    cat("laptop", "Laptop", "dien-tu", 12),
                    cat("ao-quan", "Áo quần", "thoi-trang", 21),
                    cat("giay-dep", "Giày dép", "thoi-trang", 22));
            categories.saveAll(cats);
            log.info("[seed] Da tao {} danh muc demo", cats.size());
        }
        if (brands.count() == 0) {
            List<Brand> bs = List.of(
                    brand("apple", "Apple"),
                    brand("samsung", "Samsung"),
                    brand("xiaomi", "Xiaomi"),
                    brand("nike", "Nike"),
                    brand("adidas", "Adidas"),
                    brand("viet-brand", "Viet Brand"));
            brands.saveAll(bs);
            log.info("[seed] Da tao {} thuong hieu demo", bs.size());
        }
    }

    private static Category cat(String slug, String name, String parent, int order) {
        Category c = new Category();
        c.setSlug(slug);
        c.setName(name);
        c.setParentSlug(parent);
        c.setSortOrder(order);
        return c;
    }

    private static Brand brand(String slug, String name) {
        Brand b = new Brand();
        b.setSlug(slug);
        b.setName(name);
        return b;
    }
}
