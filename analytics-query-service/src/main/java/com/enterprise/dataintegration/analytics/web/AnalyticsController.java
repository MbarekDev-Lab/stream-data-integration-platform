package com.enterprise.dataintegration.analytics.web;

import com.enterprise.dataintegration.analytics.domain.OrderAnalyticsRecord;
import com.enterprise.dataintegration.analytics.repository.OrderAnalyticsRepository;
import com.enterprise.dataintegration.analytics.storage.ObjectStorageAnalyticsService;

import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/analytics")
public class AnalyticsController {

    private final OrderAnalyticsRepository orderAnalyticsRepository;
    private final ObjectStorageAnalyticsService objectStorageAnalyticsService;

    public AnalyticsController(OrderAnalyticsRepository orderAnalyticsRepository,
                               ObjectStorageAnalyticsService objectStorageAnalyticsService) {
        this.orderAnalyticsRepository = orderAnalyticsRepository;
        this.objectStorageAnalyticsService = objectStorageAnalyticsService;
    }

    /**
     * Order events replicated to analytics DB via Kafka Connect JDBC sink.
     */
    @GetMapping("/orders-from-db")
    public List<OrderAnalyticsDto> getOrdersFromDb(
            @RequestParam(defaultValue = "50") int limit) {
        return orderAnalyticsRepository.findAll(PageRequest.of(0, boundedLimit(limit, 100)))
                .stream()
                .map(this::toDto)
                .toList();
    }

    /**
     * Aggregations from analytics DB (same data as above, for dashboards).
     */
    @GetMapping("/orders-from-db/summary")
    public Map<String, Object> getOrdersSummaryFromDb() {
        BigDecimal totalRevenue = orderAnalyticsRepository.sumTotalAmount();
        long totalOrders = orderAnalyticsRepository.count();
        long pending = orderAnalyticsRepository.countByStatus("PENDING");
        long completed = orderAnalyticsRepository.countByStatus("COMPLETED");
        Map<String, Object> summary = new HashMap<>();
        summary.put("totalOrders", totalOrders);
        summary.put("totalRevenue", totalRevenue != null ? totalRevenue : BigDecimal.ZERO);
        summary.put("pendingCount", pending);
        summary.put("completedCount", completed);
        summary.put("source", "analytics-db (Kafka Connect JDBC Sink)");
        return summary;
    }

    /**
     * Summary of order events stored in S3 (written by Kafka Connect S3 sink).
     */
    @GetMapping("/orders-from-s3/summary")
    public ResponseEntity<ObjectStorageAnalyticsService.S3Summary> getOrdersSummaryFromS3() {
        return ResponseEntity.ok(objectStorageAnalyticsService.getSummary());
    }

    /**
     * List S3 object keys (partitioned path + file names).
     */
    @GetMapping("/orders-from-s3/keys")
    public List<String> listS3Keys() {
        return objectStorageAnalyticsService.listObjectKeys();
    }

    /**
     * Fetch content of one S3 object (e.g. a JSON file written by S3 sink).
     */
    @GetMapping("/orders-from-s3/content")
    public String getS3ObjectContent(@RequestParam String key) {
        return objectStorageAnalyticsService.getObjectContent(key);
    }

    @GetMapping("/orders-from-db/by-customer/{customerId}")
    public List<OrderAnalyticsDto> getByCustomer(@PathVariable String customerId,
                                             @RequestParam(defaultValue = "20") int limit) {
        return orderAnalyticsRepository.findByCustomerIdOrderByCreatedAtDesc(
                        customerId, PageRequest.of(0, boundedLimit(limit, 50)))
                .stream()
                .map(this::toDto)
                .toList();
    }

    private int boundedLimit(int requestedLimit, int maximum) {
        if (requestedLimit < 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be greater than zero");
        }
        return Math.min(requestedLimit, maximum);
    }

    private OrderAnalyticsDto toDto(OrderAnalyticsRecord e) {
        return new OrderAnalyticsDto(
                e.getId(),
                e.getOrderNumber(),
                e.getCustomerId(),
                e.getCustomerEmail(),
                e.getTotalAmount(),
                e.getCurrency(),
                e.getStatus(),
                e.getCreatedAt() != null ? Instant.parse(e.getCreatedAt()) : null
        );
    }

    public record OrderAnalyticsDto(
            Long id,
            String orderNumber,
            String customerId,
            String customerEmail,
            java.math.BigDecimal totalAmount,
            String currency,
            String status,
            java.time.Instant createdAt
    ) {}
}
