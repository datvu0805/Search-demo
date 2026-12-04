package com.demo.indexer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Điểm khởi động search-indexer.
 * <p>
 * - Không mở REST public, chỉ chạy consumer Kafka + client ES + client gRPC.
 * - Chạy xong là cầu nối hoàn chỉnh: DB thay đổi -> vài giây sau search thấy.
 * - {@code @EnableScheduling} cho {@code TombstonePurgeJob} (Task 4).
 */
@EnableScheduling
@SpringBootApplication
public class SearchIndexerApplication {
    public static void main(String[] args) {
        SpringApplication.run(SearchIndexerApplication.class, args);
    }
}
