package com.demo.indexer.dlq;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.web.bind.annotation.*;

/**
 * Endpoint vận hành DLQ (dùng nội bộ/demo, không public ra ngoài).
 * <p>
 * - GET /api/dlq/stats : số retry, số vào DLQ, số tồn đọng, số đã replay.
 * - POST /api/dlq/replay?max=100 : bắn lại message DLQ mới về topic gốc.
 */
@RestController
@RequestMapping("/api/dlq")
public class DlqController {

    private final DlqService service;
    private final MeterRegistry registry;

    public DlqController(DlqService service, MeterRegistry registry) {
        this.service = service;
        this.registry = registry;
    }

    @GetMapping("/stats")
    public DlqService.DlqStats stats() {
        return service.stats(registry);
    }

    @PostMapping("/replay")
    public DlqService.ReplayResult replay(
            @RequestParam(value = "max", defaultValue = "100") int max) {
        return service.replay(Math.min(Math.max(max, 1), 1000));
    }

    /**
     * Lag consumer của group search-indexer trên 2 topic CDC + tồn đọng DLQ.
     * product-service /api/health/sync-status gọi sang để gộp vào SyncStatus.
     */
    @GetMapping("/lag")
    public DlqService.LagReport lag() {
        return service.lag();
    }
}
