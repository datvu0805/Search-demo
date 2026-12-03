package com.demo.inventory.seed;

import com.demo.inventory.entity.Inventory;
import com.demo.inventory.repository.InventoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Seed tồn kho demo (chỉ chạy khi bảng còn trống).
 * <p>
 * - Giả định dải productId 1..500 do {@code SeedRunner} bên product-service tạo
 *   (2 DB độc lập, khớp nhau bằng productId theo thiết kế microservice).
 *   Lần `docker compose up` đầu tiên cả 2 DB đều trống nên seed song song vẫn khớp.
 */
@Component
public class InventorySeedRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(InventorySeedRunner.class);
    private static final int COUNT = 500;

    private final InventoryRepository repository;

    public InventorySeedRunner(InventoryRepository repository) {
        this.repository = repository;
    }

    @Override
    public void run(String... args) {
        if (repository.count() > 0) {
            return;
        }
        Random rd = new Random(42);
        List<Inventory> batch = new ArrayList<>(COUNT);
        for (long id = 1; id <= COUNT; id++) {
            Inventory inv = new Inventory();
            inv.setProductId(id);
            inv.setQuantity(rd.nextInt(100)); // 0..99, có cả hết hàng để demo filter inStock
            inv.setWarehouseId(com.demo.inventory.service.InventoryService.DEFAULT_WAREHOUSE);
            batch.add(inv);
        }
        repository.saveAll(batch);
        log.info("[seed] Da tao ton kho cho {} san pham demo", COUNT);
    }
}
