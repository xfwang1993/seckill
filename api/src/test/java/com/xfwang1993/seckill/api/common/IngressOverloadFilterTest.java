package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class IngressOverloadFilterTest {
    private final PurchaseMetricsPort metrics = mock();
    private final IngressOverloadFilter filter = new IngressOverloadFilter(true, 1, 1, 1, 1, metrics);

    private static MockHttpServletRequest request() {
        return new MockHttpServletRequest("POST", "/api/v1/campaigns/1/purchases");
    }

    @Test
    void absentCookieWinsAndConsumesNoIngressToken() throws Exception {
        var response = new MockHttpServletResponse();
        filter.doFilter(request(), response, (req, res) -> fail("Auth should not be called"));
        assertThat(response.getStatus()).isEqualTo(401);
        assertThat(response.getContentAsByteArray()).isEqualTo(IngressOverloadFilter.staticUnauthenticatedBytes());
        verify(metrics).recordPurchaseRequest("rejected", "UNAUTHENTICATED");
        var authed = request();
        authed.addHeader("Cookie", "ok");
        var admitted = new MockHttpServletResponse();
        filter.doFilter(authed, admitted, (req, res) -> admitted.setStatus(202));
        assertThat(admitted.getStatus()).isEqualTo(202);
    }

    @Test
    void ingressBudgetProtectsRemoteAuthAndDependencyBackpressureStopsSubmissions() throws Exception {
        var first = request();
        first.addHeader("Cookie", "ok");
        var second = request();
        second.addHeader("Cookie", "ok");
        var rejected = new MockHttpServletResponse();
        filter.doFilter(first, new MockHttpServletResponse(), (req, res) -> filter.doFilter(second, rejected,
                (r, s) -> fail("Rejected request reached the Auth service")));
        assertThat(rejected.getStatus()).isEqualTo(503);
        assertThat(rejected.getContentAsByteArray()).isEqualTo(IngressOverloadFilter.staticSystemBusyBytes());
        filter.setBackpressureCircuitOpen(true);
        filter.doFilter(second, new MockHttpServletResponse(), (r, s) -> fail("Backpressure should shed this submit"));
    }
}
