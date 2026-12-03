package com.demo.product.dto;

/**
 * Trạng thái đồng bộ cho demo phỏng vấn: PG (nguồn sự thật) vs ES (read-model).
 */
public record SyncStatus(long pgCount, long esCount, long lag) {
}
