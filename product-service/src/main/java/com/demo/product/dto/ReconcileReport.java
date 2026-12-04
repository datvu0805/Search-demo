package com.demo.product.dto;

import java.util.List;

/**
 * Kết quả đối soát read-model (học từ e-commerce ReconcileReport):
 * đếm tổng 2 bên + so mẫu chi tiết từng field để bắt lệch âm thầm.
 */
public record ReconcileReport(
        long pgTotal,
        long esTotal,
        long gap,
        int checked,
        List<String> mismatchedProductIds,
        List<FieldMismatch> details) {

    /**
     * Chi tiết field lệch của một product (kiểu e-commerce mismatch breakdown).
     * Thêm cộng tương thích: JSON chỉ thêm field {@code details}, FE cũ vẫn parse được.
     */
    public record FieldMismatch(String productId, List<String> fields) {
    }
}
