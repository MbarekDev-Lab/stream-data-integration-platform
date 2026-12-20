package com.enterprise.dataintegration.analytics.web;

import com.enterprise.dataintegration.analytics.repository.OrderAnalyticsRepository;
import com.enterprise.dataintegration.analytics.storage.ObjectStorageAnalyticsService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.junit.jupiter.api.Assertions.assertEquals;

@WebMvcTest(AnalyticsController.class)
class AnalyticsControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private OrderAnalyticsRepository orderAnalyticsRepository;

    @MockBean
    private ObjectStorageAnalyticsService objectStorageAnalyticsService;

    @Test
    void rejectsZeroLimit() throws Exception {
        mockMvc.perform(get("/api/analytics/orders-from-db").param("limit", "0"))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(orderAnalyticsRepository);
    }

    @Test
    void capsAnalyticsPageSizeAtOneHundred() throws Exception {
        when(orderAnalyticsRepository.findAll(org.mockito.ArgumentMatchers.<Pageable>any())).thenReturn(Page.empty());

        mockMvc.perform(get("/api/analytics/orders-from-db").param("limit", "500"))
                .andExpect(status().isOk());

        ArgumentCaptor<Pageable> pageableCaptor = ArgumentCaptor.forClass(Pageable.class);
        verify(orderAnalyticsRepository).findAll(pageableCaptor.capture());
        assertEquals(100, pageableCaptor.getValue().getPageSize());
    }
}
