package com.enterprise.dataintegration.orders.web;

import com.enterprise.dataintegration.orders.repository.OrderRepository;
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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.junit.jupiter.api.Assertions.assertEquals;

@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private OrderRepository orderRepository;

    @Test
    void rejectsBlankStatusUpdate() throws Exception {
        mockMvc.perform(patch("/api/orders/1/status")
                        .contentType("application/json")
                        .content("""
                                {"status":" "}
                                """))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(orderRepository);
    }

    @Test
    void rejectsNegativePage() throws Exception {
        mockMvc.perform(get("/api/orders").param("page", "-1"))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(orderRepository);
    }

    @Test
    void capsPageSizeAtOneHundred() throws Exception {
        when(orderRepository.findAll(org.mockito.ArgumentMatchers.<Pageable>any())).thenReturn(Page.empty());

        mockMvc.perform(get("/api/orders").param("limit", "500"))
                .andExpect(status().isOk());

        ArgumentCaptor<Pageable> pageableCaptor = ArgumentCaptor.forClass(Pageable.class);
        verify(orderRepository).findAll(pageableCaptor.capture());
        assertEquals(100, pageableCaptor.getValue().getPageSize());
        assertEquals("id: ASC", pageableCaptor.getValue().getSort().toString());
    }
}
