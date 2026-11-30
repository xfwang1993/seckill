-- Earlier writers recorded ambiguity only on RPC errors. A crash after the gateway accepted a
-- creation could leave these outstanding orders without a payment ID or verification marker.
UPDATE seckill_order
   SET payment_rpc_ambiguous = 1, version = version + 1
 WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL AND payment_rpc_ambiguous = 0;
