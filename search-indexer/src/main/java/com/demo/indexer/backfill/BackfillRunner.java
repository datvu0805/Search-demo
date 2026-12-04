package com.demo.indexer.backfill;

import com.demo.indexer.document.ProductDocument;
import com.demo.indexer.init.IndexInitializer;
import com.demo.inventory.grpc.InventoryProto;
import com.demo.inventory.grpc.InventoryServiceGrpc;
import com.demo.product.grpc.ProductProto;
import com.demo.product.grpc.ProductServiceGrpc;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Backfill versioned index tu product-service (Task 3).
 * <p>
 * - Chi chay voi profile {@code backfill}; khong cat alias that trong task nay.
 * - Luong: stream product theo keyset ({@code id > last_id} ASC, page 100) ->
 *   lay stock bulk 100 id/call -> ghi bulk ES 500 doc/lan vao target index
 *   (hoac chi dem khi dry-run). Log checkpoint {@code last_id} moi batch de resume.
 * - Env: {@code BACKFILL_TARGET_VERSION} (mac dinh {@code "2-test"}),
 *   {@code BACKFILL_DRY_RUN} ({@code true} mac dinh, chi {@code "false"} moi ghi),
 *   {@code BACKFILL_FROM_ID} (checkpoint resume, mac dinh 0).
 */
@Component
@Profile("backfill")
public class BackfillRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(BackfillRunner.class);

    /** Page size stream product (khop default server Task 2). */
    static final int PAGE_SIZE = 100;
    /** So id toi da moi call GetStocks bulk (Task 2). */
    static final int STOCK_BATCH = 100;
    /** So doc toi da moi lan ghi bulk ES (page stream van 100). */
    static final int BULK_SIZE = 500;

    /**
     * Target that khong bao gio duoc ghi that trong task nay (alias/prod that).
     * Real-run vao cac target nay bi chan fail-loud.
     */
    private static final Set<String> PROTECTED_TARGETS =
            Set.of("products", "products-v2", "products-read", "products-write");

    private final ElasticsearchOperations es;
    private final IndexInitializer initializer;

    @GrpcClient("product-service")
    private ProductServiceGrpc.ProductServiceBlockingStub productStub;

    @GrpcClient("inventory-service")
    private InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub;

    private final ObjectMapper mapper = new ObjectMapper();

    @Autowired
    public BackfillRunner(ElasticsearchOperations es, IndexInitializer initializer) {
        this(es, null, null, initializer);
    }

    /** Test/dung tay: truyen thang stub (Spring dung @GrpcClient fields khi chay that). */
    public BackfillRunner(ElasticsearchOperations es,
                          ProductServiceGrpc.ProductServiceBlockingStub productStub,
                          InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub,
                          IndexInitializer initializer) {
        this.es = es;
        this.productStub = productStub;
        this.inventoryStub = inventoryStub;
        this.initializer = initializer;
    }

    /** Ket qua 1 lan backfill: so doc stream / so doc da ghi / checkpoint cuoi. */
    public record BackfillResult(long streamed, long written, long lastId) {
    }

    /**
     * Chuan hoa version thanh ten index: cat tien to {@code v} roi prefix
     * {@code products-v} (ca {@code "v2-test"} va {@code "2-test"} ->
     * {@code "products-v2-test"}).
     */
    public static String targetIndexFor(String version) {
        return "products-v" + normalizeVersion(version);
    }

    /**
     * Cat tien to {@code v} duy nhat mot cho: ca tao index
     * ({@code IndexInitializer.indexNameFor}, khong strip) va ghi
     * ({@code targetIndexFor}, co strip) phai resolve ve cung mot index.
     */
    static String normalizeVersion(String version) {
        String v = version == null ? "" : version.strip();
        if (v.startsWith("v") || v.startsWith("V")) {
            v = v.substring(1);
        }
        return v;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        String version = System.getenv("BACKFILL_TARGET_VERSION");
        if (version == null || version.isBlank()) {
            version = "2-test";
        }
        String target = targetIndexFor(version.strip());
        // Mac dinh dry-run (an toan): chi "false" moi ghi that.
        boolean dryRun = !"false".equalsIgnoreCase(System.getenv("BACKFILL_DRY_RUN"));
        long fromId = 0L;
        String rawFrom = System.getenv("BACKFILL_FROM_ID");
        if (rawFrom != null && !rawFrom.isBlank()) {
            try {
                fromId = Long.parseLong(rawFrom.strip());
            } catch (NumberFormatException e) {
                throw new IllegalStateException(
                        "[backfill] BACKFILL_FROM_ID khong phai so: " + rawFrom, e);
            }
        }
        if (!dryRun && PROTECTED_TARGETS.contains(target)) {
            throw new IllegalStateException("[backfill] TU CHOI ghi that vao target bao ve "
                    + target + " (task nay chi backfill index thu / dry-run)");
        }
        ensureTargetIndex(target, version.strip());
        BackfillResult r = execute(fromId, dryRun, target);
        log.info("[backfill] done target={} dryRun={} streamed={} written={} lastId={}",
                target, dryRun, r.streamed(), r.written(), r.lastId());
    }

    /**
     * Chay backfill: lap stream theo {@code last_id} den khi gap page rong.
     * Dry-run thi chi dem (KHONG goi ES write); real-run gom doc qua cac
     * page va ghi bulk {@code BULK_SIZE} doc/lan (page stream van 100).
     */
    public BackfillResult execute(long fromId, boolean dryRun, String targetIndex) {
        IndexCoordinates coords = IndexCoordinates.of(targetIndex);
        long lastId = fromId;
        long streamed = 0;
        long written = 0;
        List<ProductDocument> buffer = new ArrayList<>(BULK_SIZE);
        while (true) {
            ProductProto.StreamRequest req = ProductProto.StreamRequest.newBuilder()
                    .setLastId(lastId)
                    .setPageSize(PAGE_SIZE)
                    .build();
            List<ProductProto.ProductMessage> page = new ArrayList<>();
            productStub.streamProducts(req).forEachRemaining(page::add);
            if (page.isEmpty()) {
                break;
            }
            Map<Long, InventoryProto.StockEntry> stocks = fetchStocks(page);
            for (ProductProto.ProductMessage m : page) {
                buffer.add(toDocument(m, stocks.get(m.getId())));
            }
            if (!dryRun) {
                while (buffer.size() >= BULK_SIZE) {
                    List<ProductDocument> batch = new ArrayList<>(buffer.subList(0, BULK_SIZE));
                    es.save(batch, coords);
                    written += batch.size();
                    buffer.subList(0, BULK_SIZE).clear();
                }
            }
            streamed += page.size();
            lastId = page.get(page.size() - 1).getId();
            log.info("[backfill] batch docs={} last_id={} target={} dryRun={}",
                    page.size(), lastId, targetIndex, dryRun);
        }
        if (!dryRun && !buffer.isEmpty()) {
            es.save(buffer, coords);
            written += buffer.size();
        }
        return new BackfillResult(streamed, written, lastId);
    }

    /** Lay stock bulk theo chunk 100 id (Task 2 GetStocks). */
    private Map<Long, InventoryProto.StockEntry> fetchStocks(
            List<ProductProto.ProductMessage> page) {
        Map<Long, InventoryProto.StockEntry> out = new LinkedHashMap<>();
        for (int i = 0; i < page.size(); i += STOCK_BATCH) {
            List<Long> ids = page.subList(i, Math.min(i + STOCK_BATCH, page.size()))
                    .stream().map(ProductProto.ProductMessage::getId).toList();
            InventoryProto.GetStocksResponse resp = inventoryStub.getStocks(
                    InventoryProto.GetStocksRequest.newBuilder().addAllProductIds(ids).build());
            for (InventoryProto.StockEntry e : resp.getEntriesList()) {
                out.put(e.getProductId(), e);
            }
        }
        return out;
    }

    /** Map 1 ProductMessage + StockEntry thanh ProductDocument day du de index. */
    private ProductDocument toDocument(ProductProto.ProductMessage m,
                                       InventoryProto.StockEntry stock) {
        ProductDocument d = new ProductDocument();
        d.setId(String.valueOf(m.getId()));
        d.setPid(String.valueOf(m.getId()));
        d.setName(m.getName());
        d.setDescription(m.getDescription());
        d.setSearchText(joinNonBlank(m.getName(), m.getDescription()));
        d.setNameNoaccent(stripAccents(m.getName()));
        d.setBrand(emptyToNull(m.getBrand()));
        d.setBrandText(emptyToNull(m.getBrand()));
        d.setAttributes(parseAttributes(m.getAttributes()));
        // price ve dang proto double — chi la du lieu index, Postgres moi la source that.
        d.setPrice(m.getPrice());
        d.setCategory(emptyToNull(m.getCategory()));
        int qty = stock == null ? 0 : stock.getQuantity();
        String warehouse = (stock == null || stock.getWarehouseId() == null
                || stock.getWarehouseId().isBlank()) ? "kho-chinh" : stock.getWarehouseId();
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("warehouseId", warehouse);
        entry.put("qty", qty);
        entry.put("inStock", qty > 0);
        d.setStockByWarehouse(List.of(entry));
        d.setStock(qty);
        d.setProductVersion(m.getUpdatedAtMillis());
        d.setStockVersion(m.getUpdatedAtMillis());
        d.setUpdatedAt(Instant.ofEpochMilli(m.getUpdatedAtMillis()));
        return d;
    }

    /**
     * Dam bao target index ton tai truoc khi ghi: uy thac tao index cho
     * {@code IndexInitializer.createVersionedIndex} (builder chung, co
     * {@code SEARCH_SYNONYMS_LINES} synonym-env override).
     */
    void ensureTargetIndex(String target, String version) throws Exception {
        var ops = es.indexOps(IndexCoordinates.of(target));
        if (ops.exists()) {
            log.info("[backfill] target index {} da ton tai", target);
            return;
        }
        // Normalize ONCE: tao index phai resolve ve dung target se ghi.
        // Truyen raw "v2-test" vao createVersionedIndex -> indexNameFor (khong
        // strip) se tao "products-vv2-test" trong khi ghi vao "products-v2-test".
        initializer.createVersionedIndex(normalizeVersion(version));
        log.info("[backfill] tao target index {} (qua IndexInitializer)", target);
    }

    private static String emptyToNull(String v) {
        return (v == null || v.isBlank()) ? null : v;
    }

    private static String joinNonBlank(String... parts) {
        StringBuilder sb = new StringBuilder();
        for (String p : parts) {
            if (p != null && !p.isBlank()) {
                if (sb.length() > 0) {
                    sb.append(' ');
                }
                sb.append(p.strip());
            }
        }
        return sb.toString();
    }

    /** Bo dau tieng Viet (ban NFD + map tay d/D), giong ProductIndexService. */
    static String stripAccents(String input) {
        if (input == null) {
            return null;
        }
        String normalized = java.text.Normalizer
                .normalize(input, java.text.Normalizer.Form.NFD)
                .replaceAll("\\p{M}+", "");
        return normalized.replace('đ', 'd').replace('Đ', 'D');
    }

    /** Parse cot attributes (TEXT JSON map) thanh nested [{name,value}]. */
    private List<Map<String, String>> parseAttributes(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        try {
            Map<String, String> map = mapper.readValue(raw.strip(), new TypeReference<>() {
            });
            List<Map<String, String>> out = new ArrayList<>(map.size());
            for (var e : map.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    continue;
                }
                Map<String, String> entry = new LinkedHashMap<>();
                entry.put("name", e.getKey());
                entry.put("value", e.getValue());
                out.add(entry);
            }
            return out;
        } catch (Exception e) {
            log.warn("[backfill] parse attributes that bai, bo qua: {}", e.getMessage());
            return List.of();
        }
    }
}
