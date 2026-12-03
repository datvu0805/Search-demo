package com.demo.indexer.error;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;

/**
 * Phân loại lỗi khi ghi ES: tạm thời (retry + backoff) hay cứng (DLQ ngay).
 * <p>
 * - Tạm thời: mất kết nối, timeout, ES quá tải (429), lỗi gateway (502/503/504).
 * - Cứng: còn lại (payload sai, mapping sai, ...) — retry cũng vô ích.
 * - Spring Data ES thường bọc lỗi gốc nhiều lớp nên phải lội hết chuỗi cause.
 */
public final class EsErrorClassifier {

    private EsErrorClassifier() {
    }

    /** true = nên retry có backoff; false = đẩy thẳng DLQ. */
    public static boolean isTransient(Throwable e) {
        if (e instanceof com.fasterxml.jackson.core.JsonProcessingException
                || e instanceof IllegalArgumentException) {
            return false; // payload sai, dữ liệu sai kiểu: retry cũng vô ích
        }
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ConnectException || t instanceof SocketTimeoutException) {
                return true;
            }
            if (t instanceof ElasticsearchException ese) {
                int status = ese.status();
                if (status == 429 || status == 502 || status == 503 || status == 504) {
                    return true;
                }
                return false; // 4xx khác (vd 400 mapping) = lỗi cứng
            }
        }
        // Lỗi I/O generic khác cũng coi là tạm thời; còn lại (parse, validation) là cứng.
        return e instanceof IOException;
    }

    /**
     * true = doc không tồn tại trên ES (404): case lành tính, bỏ qua, không retry/DLQ.
     * <p>
     * SDE ném {@code ResourceNotFoundException} ("[id]: document missing") khi update/delete
     * doc chưa có — loại này KHÔNG chứa status 404 của client trong cause chain nên phải
     * bắt riêng (đã verify qua DLQ header thực tế).
     */
    public static boolean isNotFound(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof org.springframework.data.elasticsearch.ResourceNotFoundException) {
                return true;
            }
            if (t instanceof ElasticsearchException ese && ese.status() == 404) {
                return true;
            }
        }
        return false;
    }
}
