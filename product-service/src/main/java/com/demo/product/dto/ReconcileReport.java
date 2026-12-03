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
        List<String> mismatchedProductIds) {
}
