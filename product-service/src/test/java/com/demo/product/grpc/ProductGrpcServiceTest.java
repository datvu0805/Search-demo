package com.demo.product.grpc;

import com.demo.product.entity.Product;
import com.demo.product.repository.ProductRepository;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.domain.Pageable;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit test cho paging logic của {@link ProductGrpcService} (mock repository,
 * không cần DB/gRPC live — Step 2 của task-2-brief).
 */
class ProductGrpcServiceTest {

    /** StreamObserver giả: gom message + ghi nhận completed. */
    private static class CollectingObserver implements StreamObserver<ProductProto.ProductMessage> {
        final List<ProductProto.ProductMessage> messages = new ArrayList<>();
        boolean completed;

        @Override
        public void onNext(ProductProto.ProductMessage value) {
            messages.add(value);
        }

        @Override
        public void onError(Throwable t) {
            throw new IllegalStateException("observer loi", t);
        }

        @Override
        public void onCompleted() {
            completed = true;
        }
    }

    private static Product product(long id, String name) {
        Product p = new Product();
        p.setId(id);
        p.setName(name);
        p.setDescription("mo ta " + name);
        p.setPrice(new BigDecimal("100.5"));
        p.setCategory("cat-1");
        p.setBrand("brand-1");
        p.setAttributes("{\"size\":\"M\"}");
        return p;
    }

    @Test
    void streamProducts_traDuField_1ProductMau() {
        ProductRepository repo = mock(ProductRepository.class);
        Product p = product(7L, "adapter-test");
        when(repo.findByIdGreaterThanOrderByIdAsc(eq(0L), any(Pageable.class)))
                .thenReturn(List.of(p));

        ProductGrpcService server = new ProductGrpcService(repo);
        CollectingObserver out = new CollectingObserver();
        server.streamProducts(ProductProto.StreamRequest.newBuilder()
                .setLastId(0).setPageSize(100).build(), out);

        assertThat(out.completed).isTrue();
        assertThat(out.messages).hasSize(1);
        ProductProto.ProductMessage m = out.messages.get(0);
        assertThat(m.getId()).isEqualTo(7L);
        assertThat(m.getName()).isEqualTo("adapter-test");
        assertThat(m.getDescription()).isEqualTo("mo ta adapter-test");
        assertThat(m.getPrice()).isEqualTo(100.5);
        assertThat(m.getCategory()).isEqualTo("cat-1");
        assertThat(m.getBrand()).isEqualTo("brand-1");
        assertThat(m.getAttributes()).isEqualTo("{\"size\":\"M\"}");
        assertThat(m.getUpdatedAtMillis()).isGreaterThanOrEqualTo(0L);
    }

    @Test
    void streamProducts_pageTheoIdAsc_pageSizeCap500() {
        ProductRepository repo = mock(ProductRepository.class);
        when(repo.findByIdGreaterThanOrderByIdAsc(eq(10L), any(Pageable.class)))
                .thenReturn(List.of());

        ProductGrpcService server = new ProductGrpcService(repo);
        CollectingObserver out = new CollectingObserver();
        server.streamProducts(ProductProto.StreamRequest.newBuilder()
                .setLastId(10).setPageSize(10000).build(), out);

        assertThat(out.completed).isTrue();
        assertThat(out.messages).isEmpty();
        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repo).findByIdGreaterThanOrderByIdAsc(eq(10L), pageable.capture());
        assertThat(pageable.getValue().getPageSize()).isEqualTo(500);
    }

    @Test
    void streamProducts_pageSizeAm_dungDefault100() {
        ProductRepository repo = mock(ProductRepository.class);
        when(repo.findByIdGreaterThanOrderByIdAsc(eq(0L), any(Pageable.class)))
                .thenReturn(List.of());

        new ProductGrpcService(repo).streamProducts(ProductProto.StreamRequest.newBuilder()
                .setLastId(0).setPageSize(0).build(), new CollectingObserver());

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repo).findByIdGreaterThanOrderByIdAsc(eq(0L), pageable.capture());
        assertThat(pageable.getValue().getPageSize()).isEqualTo(100);
    }

    @Test
    void toMessage_nullFieldVeDefaultProto3() {
        Product p = new Product();
        p.setId(3L);
        ProductProto.ProductMessage m = ProductGrpcService.toMessage(p);
        assertThat(m.getId()).isEqualTo(3L);
        assertThat(m.getName()).isEmpty();
        assertThat(m.getAttributes()).isEmpty();
        assertThat(m.getPrice()).isZero();
        assertThat(m.getUpdatedAtMillis()).isZero();
    }

    @Test
    void toMessage_updatedAtMapSangMillis() throws Exception {
        Product p = product(9L, "x");
        Instant now = Instant.now();
        // updatedAt không có setter (chỉ @PrePersist set khi persist) → set qua reflection
        java.lang.reflect.Field f = Product.class.getDeclaredField("updatedAt");
        f.setAccessible(true);
        f.set(p, now);
        ProductProto.ProductMessage m = ProductGrpcService.toMessage(p);
        assertThat(m.getUpdatedAtMillis()).isEqualTo(now.toEpochMilli());
    }
}
