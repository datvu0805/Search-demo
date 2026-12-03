package com.demo.product.controller;

import com.demo.product.dto.ReconcileReport;
import com.demo.product.dto.SyncStatus;
import com.demo.product.service.SyncStatusService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Endpoint quan sát độ trễ đồng bộ — chỉ nhận request, nghiệp vụ ở {@link SyncStatusService}.
 */
@RestController
@RequestMapping("/api/health")
public class SyncStatusController {

    private final SyncStatusService syncService;

    public SyncStatusController(SyncStatusService syncService) {
        this.syncService = syncService;
    }

    @GetMapping("/sync-status")
    public SyncStatus syncStatus() {
        return syncService.getStatus();
    }

    /**
     * Đối soát mẫu PG vs ES (kiểu e-commerce /admin/reconcile):
     * đếm tổng + so chi tiết price/category/brand của N bản ghi mới nhất.
     */
    @GetMapping("/reconcile")
    public ReconcileReport reconcile(
            @RequestParam(value = "sampleSize", defaultValue = "100") int sampleSize) {
        return syncService.reconcile(sampleSize);
    }
}
