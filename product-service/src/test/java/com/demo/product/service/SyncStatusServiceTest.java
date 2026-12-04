package com.demo.product.service;

import com.demo.product.dto.ReconcileReport;
import com.demo.product.dto.ReconcileReport.FieldMismatch;
import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import com.demo.product.search.ProductDoc;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.MultiGetItem;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.data.elasticsearch.core.query.Query;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Task 4: reconcile mẫu ngẫu nhiên + chi tiết field lệch.
 */
@ExtendWith(MockitoExtension.class)
class SyncStatusServiceTest {

    @Mock
    ProductRepository repository;

    @Mock
    ElasticsearchOperations es;

    SyncStatusService service;

    Instant now = Instant.parse("2026-12-04T10:00:00Z");

    @BeforeEach
    void setUp() {
        service = spy(new SyncStatusService(repository, es));
    }

    private Product pgProduct(long id, String price) {
        Product p = new Product();
        p.setId(id);
        p.setPrice(new BigDecimal(price));
        p.setCategory("phone");
        p.setBrand("acme");
        // Product.updatedAt không có setter (do @PrePersist stamp) -> set qua reflection
        org.springframework.test.util.ReflectionTestUtils.setField(p, "updatedAt", now);
        return p;
    }

    private ProductDoc esDoc(String id, Double price, Integer stock) {
        ProductDoc d = new ProductDoc();
        d.setId(id);
        d.setPrice(price);
        d.setCategory("phone");
        d.setBrand("acme");
        d.setStock(stock);
        d.setUpdatedAt(now);
        return d;
    }

    /** Khớp mock chung: 1 product trong PG, doc ES cho multiGet, inventory trả về stock khớp. */
    private void stubReconcile(Product p, ProductDoc d, Integer inventoryQty) {
        when(repository.count()).thenReturn(1L);
        when(repository.findAll(any(Pageable.class))).thenReturn(new PageImpl<>(List.of(p)));
        when(es.count(any(Query.class), eq(ProductDoc.class))).thenReturn(1L);
        when(es.multiGet(any(Query.class), eq(ProductDoc.class), any(IndexCoordinates.class)))
                .thenReturn(List.of(MultiGetItem.of(d, null)));
        doReturn(inventoryQty).when(service).fetchStock(String.valueOf(p.getId()));
    }

    @Test
    void reconcile_reportsMismatchedFields() {
        // pg product price 100, es doc price 120, stock khớp
        Product p = pgProduct(7, "100");
        ProductDoc d = esDoc("7", 120.0, 5);
        stubReconcile(p, d, 5);
        ReconcileReport r = service.reconcile(10);
        assertThat(r.mismatchedProductIds()).contains("7");
        assertThat(r.details()).extracting(FieldMismatch::productId).contains("7");
        assertThat(r.details().stream()
                .filter(fm -> fm.productId().equals("7"))
                .findFirst().orElseThrow().fields()).containsExactly("price");
    }

    @Test
    void reconcile_reportsStockMismatchOnly() {
        // mọi field khớp, chỉ tồn inventory (8) khác ES (5)
        Product p = pgProduct(7, "100");
        ProductDoc d = esDoc("7", 100.0, 5);
        stubReconcile(p, d, 8);
        ReconcileReport r = service.reconcile(10);
        assertThat(r.mismatchedProductIds()).containsExactly("7");
        assertThat(r.details()).hasSize(1);
        assertThat(r.details().get(0).fields()).containsExactly("stock");
    }

    @Test
    void reconcile_reportsNestedStockTotalMismatchOnly() {
        // stock khớp inventory, nhưng tổng stockByWarehouse (6+2=8) khác stock (10)
        Product p = pgProduct(7, "100");
        ProductDoc d = esDoc("7", 100.0, 10);
        d.setStockByWarehouse(List.of(Map.of("qty", 6), Map.of("qty", 2)));
        stubReconcile(p, d, 10);
        ReconcileReport r = service.reconcile(10);
        assertThat(r.mismatchedProductIds()).containsExactly("7");
        assertThat(r.details()).hasSize(1);
        assertThat(r.details().get(0).fields()).containsExactly("stockTotal");
    }

    @Test
    void reconcile_ignoresUpdatedAtSkewOnly() {
        // updatedAt lệch (ES bị inventory event ghi đè bằng capture time) nhưng
        // mọi field so sánh khớp -> KHÔNG tính là lệch.
        Product p = pgProduct(7, "100");
        ProductDoc d = esDoc("7", 100.0, 5);
        d.setUpdatedAt(now.plusSeconds(60));
        stubReconcile(p, d, 5);
        ReconcileReport r = service.reconcile(10);
        assertThat(r.mismatchedProductIds()).isEmpty();
        assertThat(r.details()).isEmpty();
    }

    @Test
    void reconcile_allMatch_reportsNoDetails() {
        Product p = pgProduct(7, "100");
        ProductDoc d = esDoc("7", 100.0, 5);
        stubReconcile(p, d, 5);
        ReconcileReport r = service.reconcile(10);
        assertThat(r.mismatchedProductIds()).isEmpty();
        assertThat(r.details()).isEmpty();
        assertThat(r.checked()).isEqualTo(1);
    }
}
