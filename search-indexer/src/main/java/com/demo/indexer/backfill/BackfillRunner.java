package com.demo.indexer.backfill;

import com.demo.indexer.document.ProductDocument;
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
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.document.Document;
import org.springframework.data.elasticsearch.core.mapping.IndexCoordinates;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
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
 *   lay stock bulk 100 id/call -> ghi bulk ES vao target index (hoac chi dem
 *   khi dry-run). Log checkpoint {@code last_id} moi batch de resume.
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

    /**
     * Target that khong bao gio duoc ghi that trong task nay (alias/prod that).
     * Real-run vao cac target nay bi chan fail-loud.
     */
    private static final Set<String> PROTECTED_TARGETS =
            Set.of("products", "products-v2", "products-read", "products-write");

    private final ElasticsearchOperations es;

    @GrpcClient("product-service")
    private ProductServiceGrpc.ProductServiceBlockingStub productStub;

    @GrpcClient("inventory-service")
    private InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub;

    private final ObjectMapper mapper = new ObjectMapper();

    @Autowired
    public BackfillRunner(ElasticsearchOperations es) {
        this(es, null, null);
    }

    /** Test/dung tay: truyen thang stub (Spring dung @GrpcClient fields khi chay that). */
    public BackfillRunner(ElasticsearchOperations es,
                          ProductServiceGrpc.ProductServiceBlockingStub productStub,
                          InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub) {
        this.es = es;
        this.productStub = productStub;
        this.inventoryStub = inventoryStub;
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
        String v = version == null ? "" : version.strip();
        if (v.startsWith("v") || v.startsWith("V")) {
            v = v.substring(1);
        }
        return "products-v" + v;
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
        ensureTargetIndex(target);
        BackfillResult r = execute(fromId, dryRun, target);
        log.info("[backfill] done target={} dryRun={} streamed={} written={} lastId={}",
                target, dryRun, r.streamed(), r.written(), r.lastId());
    }

    /**
     * Chay backfill: lap stream theo {@code last_id} den khi gap page rong.
     * Dry-run thi chi dem (KHONG goi ES write); real-run ghi bulk 1 lan/page.
     */
    public BackfillResult execute(long fromId, boolean dryRun, String targetIndex) {
        IndexCoordinates coords = IndexCoordinates.of(targetIndex);
        long lastId = fromId;
        long streamed = 0;
        long written = 0;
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
            List<ProductDocument> docs = new ArrayList<>(page.size());
            for (ProductProto.ProductMessage m : page) {
                docs.add(toDocument(m, stocks.get(m.getId())));
            }
            if (!dryRun) {
                es.save(docs, coords);
                written += docs.size();
            }
            streamed += page.size();
            lastId = page.get(page.size() - 1).getId();
            log.info("[backfill] batch docs={} last_id={} target={} dryRun={}",
                    page.size(), lastId, targetIndex, dryRun);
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
     * Dam bao target index ton tai truoc khi ghi. Khong goi thang
     * {@code IndexInitializer.createVersionedIndex} (package-visible ben package
     * {@code init}, khong goi duoc tu day ma khong sua file do) nen dung lai
     * cung resource settings/mapping de tao index tuong duong.
     */
    private void ensureTargetIndex(String target) throws Exception {
        var ops = es.indexOps(IndexCoordinates.of(target));
        if (ops.exists()) {
            log.info("[backfill] target index {} da ton tai", target);
            return;
        }
        try {
            Map<String, Object> settings = mapper.readValue(
                    readResource("es/products-settings.json"), new TypeReference<>() {
                    });
            Document mapping = Document.parse(readResource("es/products-mapping.json"));
            ops.create(settings, mapping);
        } catch (Exception e) {
            log.warn("[backfill] khong doc duoc resource mapping, tao index rong {}: {}",
                    target, e.getMessage());
            ops.create();
        }
        log.info("[backfill] tao target index {}", target);
    }

    private static String readResource(String path) throws Exception {
        try (var in = new ClassPathResource(path).getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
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
