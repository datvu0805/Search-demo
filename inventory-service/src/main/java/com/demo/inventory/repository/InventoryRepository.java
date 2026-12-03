package com.demo.inventory.repository;

import com.demo.inventory.entity.Inventory;
import org.springframework.data.jpa.repository.JpaRepository;

/** Repository kho hàng, khóa chính là productId. */
public interface InventoryRepository extends JpaRepository<Inventory, Long> {
}
