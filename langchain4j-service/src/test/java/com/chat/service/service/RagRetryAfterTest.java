package com.chat.service.service;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RagRetryAfterTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void parsesSeconds() {
        assertEquals(20_000L, RagRerankService.parseRetryAfterMillis("20", NOW));
        assertEquals(0L, RagRerankService.parseRetryAfterMillis("0", NOW));
        assertEquals(0L, RagRerankService.parseRetryAfterMillis("-5", NOW));
    }

    @Test
    void parsesHttpDateInFuture() {
        // 2026-01-01 是周四，RFC 1123 HTTP-date 格式
        assertEquals(30_000L,
                RagRerankService.parseRetryAfterMillis("Thu, 01 Jan 2026 00:00:30 GMT", NOW));
    }

    @Test
    void ignoresPastHttpDateAndInvalidValues() {
        assertEquals(0L,
                RagRerankService.parseRetryAfterMillis("Thu, 01 Jan 2026 00:00:00 GMT", NOW));
        assertEquals(0L,
                RagRerankService.parseRetryAfterMillis("Wed, 31 Dec 2025 23:59:00 GMT", NOW));
        assertEquals(0L, RagRerankService.parseRetryAfterMillis("not-a-date", NOW));
        assertEquals(0L, RagRerankService.parseRetryAfterMillis(null, NOW));
        assertEquals(0L, RagRerankService.parseRetryAfterMillis("  ", NOW));
    }

    @Test
    void clampsExcessiveCooldownToTenMinutes() {
        assertEquals(600_000L, RagRerankService.parseRetryAfterMillis("86400", NOW));
        assertEquals(600_000L,
                RagRerankService.parseRetryAfterMillis("Fri, 02 Jan 2026 00:00:00 GMT", NOW));
    }
}
