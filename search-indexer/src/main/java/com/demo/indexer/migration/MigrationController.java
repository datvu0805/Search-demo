package com.demo.indexer.migration;

import org.springframework.web.bind.annotation.*;

/**
 * Endpoint vận hành migration live-switch (nội bộ, kiểu {@code DlqController}).
 * <p>
 * - POST /api/migration/start?version=3 : chạy full flow (tạo index, dual-write,
 *   backfill, verify, switch).
 * - GET /api/migration/status : trạng thái hiện tại (Task 4 poll endpoint này).
 * - POST /api/migration/abort : hủy, tắt dual-write ngay.
 * - POST /api/migration/rollback?version=2 : switch alias về index cũ.
 */
@RestController
@RequestMapping("/api/migration")
public class MigrationController {

    private final MigrationService service;

    public MigrationController(MigrationService service) {
        this.service = service;
    }

    @PostMapping("/start")
    public MigrationService.MigrationStatus start(
            @RequestParam("version") String version) throws Exception {
        return service.start(version);
    }

    @GetMapping("/status")
    public MigrationService.MigrationStatus status() {
        return service.status();
    }

    @PostMapping("/abort")
    public MigrationService.MigrationStatus abort() {
        return service.abort();
    }

    @PostMapping("/rollback")
    public MigrationService.MigrationStatus rollback(
            @RequestParam("version") String version) throws Exception {
        return service.rollback(version);
    }
}
