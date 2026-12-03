package com.demo.product.dto;

import java.util.Map;

/**
 * Trạng thái đồng bộ cho demo phỏng vấn: PG (nguồn sự thật) vs ES (read-model).
 * <p>
 * - lag: chênh count PG-ES (eventual consistency, event đang trên đường).
 * - consumerLag: lag thật của group search-indexer trên từng topic CDC
 *   (endOffset - committed, -1 = không đọc được). Lấy từ search-indexer /api/dlq/lag.
 * - dlqPending: tồn đọng DLQ (-1 = không đọc được).
 */
public record SyncStatus(long pgCount, long esCount, long lag,
        Map<String, Long> consumerLag, long dlqPending) {
}
