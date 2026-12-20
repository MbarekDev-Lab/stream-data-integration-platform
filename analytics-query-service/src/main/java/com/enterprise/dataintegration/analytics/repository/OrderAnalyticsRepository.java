package com.enterprise.dataintegration.analytics.repository;

import com.enterprise.dataintegration.analytics.domain.OrderAnalyticsRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface OrderAnalyticsRepository extends JpaRepository<OrderAnalyticsRecord, Long> {

    List<OrderAnalyticsRecord> findByCustomerIdOrderByCreatedAtDesc(String customerId, org.springframework.data.domain.Pageable pageable);

    @Query("SELECT SUM(o.totalAmount) FROM OrderAnalyticsRecord o")
    java.math.BigDecimal sumTotalAmount();

    long countByStatus(String status);
}
