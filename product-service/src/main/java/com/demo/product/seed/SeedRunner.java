package com.demo.product.seed;

import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Seed ~500 sản phẩm demo lúc khởi động (chỉ chạy khi bảng còn trống).
 * <p>
 * - Để `docker compose up` lần đầu đã có dữ liệu search ngay, không cần nhập tay.
 * - ID tự tăng từ 1..500, khớp với {@code InventorySeedRunner} bên
 *   inventory-service (tồn kho seed cho cùng dải productId).
 */
@Component
public class SeedRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(SeedRunner.class);
    private static final int COUNT = 500;

    private final ProductRepository repository;

    public SeedRunner(ProductRepository repository) {
        this.repository = repository;
    }

    @Override
    public void run(String... args) {
        if (repository.count() > 0) {
            return;
        }
        String[] prefixes = {"Điện thoại", "Laptop", "Tai nghe", "Áo thun", "Giày sneaker",
                "Sách", "Bàn phím", "Chuột", "Balo", "Đồng hồ"};
        String[] categories = {"dien-tu", "thoi-trang", "sach", "gia-dung"};
        String[] descs = {"Hàng chính hãng, bảo hành 12 tháng", "Mẫu mới, bán chạy nhất tháng",
                "Giá tốt cho sinh viên", "Bản giới hạn, số lượng có hạn", "Nhập khẩu trực tiếp"};
        String[] brands = {"apple", "samsung", "xiaomi", "nike", "adidas", "viet-brand"};
        String[] sizes = {"S", "M", "L", "XL"};
        String[] colors = {"do", "den", "trang", "xanh", "vang"};

        Random rd = new Random(42); // seed cố định để dữ liệu ổn định giữa các lần demo
        List<Product> batch = new ArrayList<>(COUNT);
        for (int i = 1; i <= COUNT; i++) {
            Product p = new Product();
            String name = prefixes[rd.nextInt(prefixes.length)] + " Demo " + i;
            p.setName(name);
            p.setDescription(descs[rd.nextInt(descs.length)] + " (mã " + i + ")");
            p.setPrice(BigDecimal.valueOf(50_000 + rd.nextInt(50_000_000)).setScale(0, RoundingMode.HALF_UP));
            p.setCategory(categories[rd.nextInt(categories.length)]);
            p.setBrand(brands[rd.nextInt(brands.length)]);
            // Ngành thời trang có biến thể size/color để demo facet + lọc attrs.
            if (name.startsWith("Áo thun") || name.startsWith("Giày sneaker")) {
                p.setCategory("thoi-trang");
                p.setAttributes("{\"size\":\"" + sizes[rd.nextInt(sizes.length)]
                        + "\",\"color\":\"" + colors[rd.nextInt(colors.length)] + "\"}");
            }
            batch.add(p);
        }
        repository.saveAll(batch);
        log.info("[seed] Da tao {} san pham demo", COUNT);
    }
}
