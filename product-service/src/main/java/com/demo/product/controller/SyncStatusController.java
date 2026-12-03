package com.demo.product.controller;

import com.demo.product.dto.SyncStatus;
import com.demo.product.service.SyncStatusService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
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
}
