package com.demo.product.service;

import com.demo.product.dto.SyncStatus;
import com.demo.product.repository.ProductRepository;
import com.demo.product.search.ProductDoc;
import org.springframework.data.elasticsearch.NoSuchIndexException;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.stereotype.Service;

/**
 * Nghiệp vụ quan sát độ trễ đồng bộ cho demo phỏng vấn.
 * <p>
 * - So sánh số dòng Postgres (nguồn sự thật) với số doc Elasticsearch (read-model).
 * - Chênh lệch = số event CDC đang nằm trên đường Kafka → ES (eventual consistency).
 */
@Service
public class SyncStatusService {

    private final ProductRepository repository;
    private final ElasticsearchOperations es;

    public SyncStatusService(ProductRepository repository, ElasticsearchOperations es) {
        this.repository = repository;
        this.es = es;
    }

    public SyncStatus getStatus() {
        long pg = repository.count();
        var matchAll = NativeQuery.builder().withQuery(q -> q.matchAll(m -> m)).build();
        long esCount;
        try {
            esCount = es.count(matchAll, ProductDoc.class);
        } catch (NoSuchIndexException e) {
            esCount = 0; // index chưa có = chưa đồng bộ bản ghi nào
        }
        return new SyncStatus(pg, esCount, pg - esCount);
    }
}
