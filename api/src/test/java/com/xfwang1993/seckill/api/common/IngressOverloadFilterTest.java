package com.xfwang1993.seckill.api.common;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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

    @Test
    void backpressureEnforcesBr21LocalValidationAndRecordsSkuFaultEvidence() throws Exception {
        filter.setBackpressureCircuitOpen(true);

        // Invalid campaignId -> 400 INVALID_PARAMETER even when backpressure is open (BR-21, T105).
        var badCampaign = new MockHttpServletRequest("POST", "/api/v1/campaigns/abc/purchases");
        badCampaign.addHeader("Cookie", "ok");
        badCampaign.setContentType(MediaType.APPLICATION_JSON_VALUE);
        badCampaign.setContent("{\"skuId\":\"sku-1\"}".getBytes(StandardCharsets.UTF_8));
        var badCampaignRes = new MockHttpServletResponse();
        filter.doFilter(badCampaign, badCampaignRes, (r, s) -> fail("should not forward"));
        assertThat(badCampaignRes.getStatus()).isEqualTo(400);
        assertThat(badCampaignRes.getContentAsString()).contains("INVALID_PARAMETER");

        // Blank skuId -> 400 INVALID_PARAMETER (BR-21, T105).
        var badSku = new MockHttpServletRequest("POST", "/api/v1/campaigns/42/purchases");
        badSku.addHeader("Cookie", "ok");
        badSku.setContentType(MediaType.APPLICATION_JSON_VALUE);
        badSku.setContent("{\"skuId\":\"   \"}".getBytes(StandardCharsets.UTF_8));
        var badSkuRes = new MockHttpServletResponse();
        filter.doFilter(badSku, badSkuRes, (r, s) -> fail("should not forward"));
        assertThat(badSkuRes.getStatus()).isEqualTo(400);

        // Valid request under backpressure -> 503 SYSTEM_BUSY + records SKU-level local fault evidence (T104).
        var valid = new MockHttpServletRequest("POST", "/api/v1/campaigns/42/purchases");
        valid.addHeader("Cookie", "ok");
        valid.setContentType(MediaType.APPLICATION_JSON_VALUE);
        valid.setContent("{\"skuId\":\"sku-hot\"}".getBytes(StandardCharsets.UTF_8));
        var validRes = new MockHttpServletResponse();
        filter.doFilter(valid, validRes, (r, s) -> fail("should shed"));
        assertThat(validRes.getStatus()).isEqualTo(503);
        verify(metrics).recordLocalFaultRejection(eq(42L), eq("sku-hot"), any());
    }

    @Test
    void nonPurchaseRoutesAreNotCountedInPurchaseRequestMetric() throws Exception {
        var m = mock(PurchaseMetricsPort.class);
        var tight = new IngressOverloadFilter(true, 1, 1, 1, 1, m);
        var browse1 = new MockHttpServletRequest("GET", "/api/v1/campaigns");
        var browse2 = new MockHttpServletRequest("GET", "/api/v1/campaigns");
        var res2 = new MockHttpServletResponse();
        tight.doFilter(browse1, new MockHttpServletResponse(), (r, s) -> tight.doFilter(browse2, res2, (r2, s2) -> {}));
        assertThat(res2.getStatus()).isEqualTo(503);
        verify(m, never()).recordPurchaseRequest(any(), any());
    }
}
