package com.xfwang1993.seckill.domain.purchase;

import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

/**
 * Pure-Java stateless HMAC-SHA256 codec for non-winning/fast-fail tickets ({@code F1.<payload>.<hmac>})
 * and format router separating winning 64-bit positive numeric TSIDs from failed tickets (data-model.md §2.3, F2).
 */
public final class SignedTicketCodec {

    public static final String FAILED_PREFIX = "F1.";
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final int MAC_TRUNCATED_BYTES = 16;
    private static final Pattern WINNING_TSID_PATTERN = Pattern.compile("^[0-9]{1,20}$");
    private static final Base64.Encoder B64_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DEC = Base64.getUrlDecoder();

    // Positions are part of the persisted F1 wire format. Append new codes at the end.
    private static final List<BusinessErrorCode> FAILURE_CODES = List.of(
            BusinessErrorCode.ACTIVITY_NOT_FOUND, BusinessErrorCode.ACTIVITY_CANCELED,
            BusinessErrorCode.ACTIVITY_NOT_STARTED, BusinessErrorCode.ACTIVITY_ENDED,
            BusinessErrorCode.SKU_NOT_IN_ACTIVITY, BusinessErrorCode.OUT_OF_STOCK,
            BusinessErrorCode.PURCHASE_LIMIT_EXCEEDED);
    private static final String LEGACY_START_TIME_PREFIX = "活动尚未开始，开始时间：";
    private static final String SPEC_START_TIME_PREFIX = "活动还没开始，";
    private static final String SPEC_START_TIME_SUFFIX = " 准时开抢";
    private final byte[] secretBytes;

    public SignedTicketCodec(String hmacSecret) {
        if (hmacSecret == null || hmacSecret.length() < 16) {
            throw new IllegalArgumentException("hmacSecret must be at least 16 characters");
        }
        this.secretBytes = hmacSecret.getBytes(StandardCharsets.UTF_8);
    }

    public boolean isStatelessFailedTicket(String ticketId) {
        return ticketId != null && ticketId.startsWith(FAILED_PREFIX);
    }

    /**
     * Parses a winning ticket ID strictly as a positive 64-bit numeric TSID (no {@code T-} prefix allowed, F2).
     */
    public OptionalLong parseWinningTicketId(String ticketId) {
        if (ticketId == null || !WINNING_TSID_PATTERN.matcher(ticketId).matches()) {
            return OptionalLong.empty();
        }
        try {
            long parsed = Long.parseLong(ticketId);
            return parsed > 0 ? OptionalLong.of(parsed) : OptionalLong.empty();
        } catch (NumberFormatException ex) {
            return OptionalLong.empty();
        }
    }

    /**
     * Signs a non-winning failure payload into a compact stateless {@code F1.<payload>.<hmac>} ticket
     * without writing to MySQL, Redis, or MQ.
     */
    public String signFailedTicket(
            String userId,
            long campaignId,
            String skuId,
            BusinessErrorCode failCode,
            String failMessage,
            Instant createdAt) {
        String effectiveMessage = (failMessage == null || failMessage.isBlank()) ? failCode.defaultMessage() : failMessage;
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeByte(0); // Legacy text starts with a printable base64 character.
            out.writeUTF(userId);
            out.writeUTF(skuId);
            out.writeLong(campaignId);
            out.writeLong(createdAt.toEpochMilli());
            out.writeLong(ThreadLocalRandom.current().nextLong());
            int code = FAILURE_CODES.indexOf(failCode);
            out.writeByte(code + 1);
            if (code < 0) out.writeUTF(failCode.name());
            if (effectiveMessage.equals(failCode.defaultMessage())) {
                out.writeByte(0);
            } else if (failCode == BusinessErrorCode.ACTIVITY_NOT_STARTED && effectiveMessage.startsWith(LEGACY_START_TIME_PREFIX)) {
                Instant start = Instant.parse(effectiveMessage.substring(LEGACY_START_TIME_PREFIX.length()));
                out.writeByte(1);
                out.writeLong(start.getEpochSecond());
                out.writeInt(start.getNano());
            } else if (failCode == BusinessErrorCode.ACTIVITY_NOT_STARTED && isSpecStartTimeMessage(effectiveMessage)) {
                Instant start = parseSpecStartTime(effectiveMessage);
                out.writeByte(3);
                out.writeLong(start.getEpochSecond());
                out.writeInt(start.getNano());
            } else {
                out.writeByte(2);
                out.writeUTF(effectiveMessage);
            }
        } catch (IOException ex) {
            throw new UncheckedIOException("Cannot encode failed purchase ticket", ex);
        }
        byte[] payload = buffer.toByteArray();
        if (payload.length > 172 && FAILURE_CODES.contains(failCode)
                && (effectiveMessage.equals(failCode.defaultMessage())
                        || effectiveMessage.startsWith(LEGACY_START_TIME_PREFIX)
                        || isSpecStartTimeMessage(effectiveMessage))) {
            payload = encodeOwnerBound(userId, campaignId, skuId, failCode, effectiveMessage, createdAt);
        }
        String encodedPayload = B64_ENC.encodeToString(payload);
        String signingInput = FAILED_PREFIX + encodedPayload;
        byte[] mac = computeTruncatedHmac(signingInput);
        return signingInput + "." + B64_ENC.encodeToString(mac);
    }

    /**
     * Verifies and decodes a stateless failed ticket. Returns {@link Optional#empty()} on any forgery or corruption.
     */
    public Optional<PurchaseTicketView> verifyAndDecodeFailedTicket(String ticketId) {
        return verifyAndDecodeFailedTicket(ticketId, null);
    }

    /** Authenticates an owner-bound compact ticket, including the SKU when its UTF-8 form would exceed the URL budget. */
    public Optional<PurchaseTicketView> verifyAndDecodeFailedTicket(String ticketId, String requestUserId) {
        if (!isStatelessFailedTicket(ticketId)) {
            return Optional.empty();
        }
        int lastDot = ticketId.lastIndexOf('.');
        if (lastDot <= FAILED_PREFIX.length() || lastDot >= ticketId.length() - 1) {
            return Optional.empty();
        }
        String signingInput = ticketId.substring(0, lastDot);
        String encodedMac = ticketId.substring(lastDot + 1);
        String encodedPayload = signingInput.substring(FAILED_PREFIX.length());
        try {
            byte[] providedMac = B64_DEC.decode(encodedMac);
            byte[] expectedMac = computeTruncatedHmac(signingInput);
            if (!MessageDigest.isEqual(providedMac, expectedMac)) {
                return Optional.empty();
            }
            byte[] payload = B64_DEC.decode(encodedPayload);
            if (payload.length > 0 && payload[0] == 0) {
                return Optional.of(decodeBinary(ticketId, payload));
            }
            if (payload.length > 0 && payload[0] == 1) {
                if (requestUserId == null) return Optional.empty();
                return Optional.of(decodeOwnerBound(ticketId, requestUserId, payload));
            }
            String rawPayload = new String(payload, StandardCharsets.UTF_8);
            String[] parts = rawPayload.split("\\|", -1);
            if (parts.length != 6) {
                return Optional.empty();
            }
            String userId = new String(B64_DEC.decode(parts[0]), StandardCharsets.UTF_8);
            long campaignId = Long.parseLong(parts[1]);
            String skuId = new String(B64_DEC.decode(parts[2]), StandardCharsets.UTF_8);
            BusinessErrorCode failCode = BusinessErrorCode.valueOf(parts[3]);
            String failMessage = new String(B64_DEC.decode(parts[4]), StandardCharsets.UTF_8);
            Instant createdAt = Instant.ofEpochMilli(Long.parseLong(parts[5]));
            return Optional.of(PurchaseTicketView.failed(
                    ticketId, userId, campaignId, skuId, failCode, failMessage, createdAt, createdAt
            ));
        } catch (IllegalArgumentException | IOException ex) {
            return Optional.empty();
        }
    }

    // 172 payload bytes become at most 230 Base64URL characters. F1 framing plus the MAC occupy 26.
    // Binding to an authenticated owner digest leaves 128 bytes for all 64 Java UTF-16 SKU code units.
    private byte[] encodeOwnerBound(String user, long campaign, String sku, BusinessErrorCode code,
                                    String message, Instant created) {
        boolean hasLegacyStart = message.startsWith(LEGACY_START_TIME_PREFIX);
        boolean hasSpecStart = !hasLegacyStart && isSpecStartTimeMessage(message);
        boolean hasStart = hasLegacyStart || hasSpecStart;
        int flagBits = (hasLegacyStart ? 0x80 : 0) | (hasSpecStart ? 0x40 : 0);
        ByteBuffer bytes = ByteBuffer.allocate(34 + (hasStart ? 10 : 0) + 2 * sku.length());
        bytes.put((byte) 1).put(ownerDigest(user)).putLong(campaign).putLong(created.toEpochMilli());
        bytes.putInt(ThreadLocalRandom.current().nextInt());
        bytes.put((byte) (FAILURE_CODES.indexOf(code) | flagBits));
        if (hasStart) {
            Instant start = hasLegacyStart
                    ? Instant.parse(message.substring(LEGACY_START_TIME_PREFIX.length()))
                    : parseSpecStartTime(message);
            long seconds = start.getEpochSecond();
            bytes.putShort((short) (seconds >> 32)).putInt((int) seconds).putInt(start.getNano());
        }
        for (int i = 0; i < sku.length(); i++) bytes.putChar(sku.charAt(i));
        return bytes.array();
    }

    private PurchaseTicketView decodeOwnerBound(String ticket, String user, byte[] payload) throws IOException {
        if (payload.length < 36 || payload.length > 172) throw new IOException("Invalid compact payload");
        ByteBuffer bytes = ByteBuffer.wrap(payload);
        bytes.get();
        byte[] digest = new byte[12];
        bytes.get(digest);
        if (!MessageDigest.isEqual(ownerDigest(user), digest)) throw new DomainException(BusinessErrorCode.FORBIDDEN);
        long campaign = bytes.getLong();
        Instant created = Instant.ofEpochMilli(bytes.getLong());
        bytes.getInt(); // Per-request nonce.
        int flags = Byte.toUnsignedInt(bytes.get());
        int index = flags & 0x3f;
        if (index >= FAILURE_CODES.size()) throw new IOException("Unknown failure code");
        BusinessErrorCode code = FAILURE_CODES.get(index);
        String message = code.defaultMessage();
        if ((flags & 0xc0) != 0) {
            if (bytes.remaining() < 12) throw new IOException("Missing start time or SKU");
            long seconds = ((long) bytes.getShort() << 32) | Integer.toUnsignedLong(bytes.getInt());
            Instant start = Instant.ofEpochSecond(seconds, bytes.getInt());
            message = (flags & 0x40) != 0
                    ? SPEC_START_TIME_PREFIX + start + SPEC_START_TIME_SUFFIX
                    : LEGACY_START_TIME_PREFIX + start;
        }
        if (bytes.remaining() % 2 != 0 || bytes.remaining() > 128) throw new IOException("Invalid SKU length");
        return PurchaseTicketView.failed(ticket, user, campaign, bytes.asCharBuffer().toString(), code, message, created, created);
    }

    private static boolean isSpecStartTimeMessage(String message) {
        return message.startsWith(SPEC_START_TIME_PREFIX) && message.endsWith(SPEC_START_TIME_SUFFIX)
                && message.length() > SPEC_START_TIME_PREFIX.length() + SPEC_START_TIME_SUFFIX.length();
    }

    private static Instant parseSpecStartTime(String message) {
        return Instant.parse(message.substring(
                SPEC_START_TIME_PREFIX.length(),
                message.length() - SPEC_START_TIME_SUFFIX.length()));
    }

    private byte[] ownerDigest(String user) {
        return Arrays.copyOf(computeTruncatedHmac("F1-OWNER:" + user), 12);
    }

    private PurchaseTicketView decodeBinary(String ticketId, byte[] payload) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload, 1, payload.length - 1))) {
            String user = in.readUTF();
            String sku = in.readUTF();
            long campaign = in.readLong();
            Instant created = Instant.ofEpochMilli(in.readLong());
            in.readLong(); // Per-request nonce.
            int index = in.readUnsignedByte();
            if (index > FAILURE_CODES.size()) throw new IOException("Unknown failure code");
            BusinessErrorCode code = index == 0 ? BusinessErrorCode.valueOf(in.readUTF()) : FAILURE_CODES.get(index - 1);
            String message = switch (in.readUnsignedByte()) {
                case 0 -> code.defaultMessage();
                case 1 -> LEGACY_START_TIME_PREFIX + Instant.ofEpochSecond(in.readLong(), in.readInt());
                case 2 -> in.readUTF();
                case 3 -> SPEC_START_TIME_PREFIX + Instant.ofEpochSecond(in.readLong(), in.readInt()) + SPEC_START_TIME_SUFFIX;
                default -> throw new IOException("Unknown failure arguments");
            };
            if (in.read() != -1) throw new IOException("Unexpected failure arguments");
            return PurchaseTicketView.failed(ticketId, user, campaign, sku, code, message, created, created);
        }
    }

    private byte[] computeTruncatedHmac(String input) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secretBytes, HMAC_ALGORITHM));
            byte[] full = mac.doFinal(input.getBytes(StandardCharsets.UTF_8));
            return Arrays.copyOf(full, MAC_TRUNCATED_BYTES);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", ex);
        }
    }
}
