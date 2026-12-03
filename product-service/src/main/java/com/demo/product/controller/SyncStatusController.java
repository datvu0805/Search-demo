package com.demo.product.controller;

import com.demo.product.repository.ProductRepository;
import org.springframework.data.elasticsearch.NoSuchIndexException;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Endpoint quan sát độ trễ đồng bộ cho demo phỏng vấn.
 * <p>
 * - So sánh số dòng Postgres (nguồn sự thật) với số doc Elasticsearch (read-model).
 * - Chênh lệch = số event CDC đang nằm trên đường Kafka → ES (eventual consistency).
 * - UI hiện con số này thành badge "đang đồng bộ N bản ghi".
 */
@RestController
@RequestMapping("/api/health")
public class SyncStatusController {

    private final ProductRepository repository;
    private final ElasticsearchOperations es;

    public SyncStatusController(ProductRepository repository, ElasticsearchOperations es) {
        this.repository = repository;
        this.es = es;
    }

    public record SyncStatus(long pgCount, long esCount, long lag) {
    }

    @GetMapping("/sync-status")
    public SyncStatus syncStatus() {
        long pg = repository.count();
        var matchAll = NativeQuery.builder().withQuery(q -> q.matchAll(m -> m)).build();
        long esCount;
        try {
            esCount = es.count(matchAll, com.demo.product.search.ProductDoc.class);
        } catch (NoSuchIndexException e) {
            esCount = 0; // index chưa có = chưa đồng bộ bản ghi nào
        }
        return new SyncStatus(pg, esCount, pg - esCount);
    }
}
