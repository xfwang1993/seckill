package com.xfwang1993.seckill.infrastructure;

import com.xfwang1993.seckill.infrastructure.order.PaymentAndChannelDeductIT;
import com.xfwang1993.seckill.infrastructure.order.TimeoutVerifyCancelIT;
import com.xfwang1993.seckill.infrastructure.purchase.ConcurrentStockDeductionIT;
import com.xfwang1993.seckill.infrastructure.purchase.DuplicatePurchaseIdempotencyIT;
import org.junit.jupiter.api.RepeatedTest;

/** Repeat all six AC-4 categories against fresh data. Each pair of payment/cancel races runs 100 times. */
class Ac4ConcurrencyRegressionSuiteIT {
    @RepeatedTest(20)
    void ac4() throws Exception {
        var stock = new ConcurrentStockDeductionIT();
        stock.resetStore();
        stock.noOversellAndIndependentCampaignStock();
        var duplicates = new DuplicatePurchaseIdempotencyIT();
        duplicates.resetStore();
        duplicates.replaysReferenceOneActiveOrder();
        var payments = new PaymentAndChannelDeductIT();
        payments.resetStore();
        payments.replayCommitsOneTransitionAndOneExternalDeduction();
        payments = new PaymentAndChannelDeductIT();
        payments.resetStore();
        payments.payVersusCancel();
        var timeouts = new TimeoutVerifyCancelIT();
        timeouts.resetStore();
        timeouts.repeatedTimeoutsRestoreExactlyOnce();
        timeouts = new TimeoutVerifyCancelIT();
        timeouts.resetStore();
        timeouts.callbackVersusTimeout();
    }
}
