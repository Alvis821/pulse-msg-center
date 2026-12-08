package com.pulsemsg.chain;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.ratelimit.RateLimitRule;
import com.pulsemsg.ratelimit.RedisLuaRateLimiter;
import com.pulsemsg.ratelimit.UserRateLimitResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * Day 4/5 前置责任链单元测试（基于真实 Spring IoC 容器验证 @Order 排序、全链路短路与 429 频控拦截）。
 */
@SpringJUnitConfig(classes = {
        FilterChainExecutor.class,
        ParamRenderFilter.class,
        BlacklistFilter.class,
        UserRateLimitFilter.class,
        ObjectMapper.class
})
class FilterChainTest {

    @Autowired
    private FilterChainExecutor filterChainExecutor;

    @Autowired
    private BlacklistFilter blacklistFilter;

    @MockBean
    private RedisLuaRateLimiter redisLuaRateLimiter;

    @BeforeEach
    void setUp() {
        when(redisLuaRateLimiter.tryAcquireUserQuota(anyString(), anyString(), any(RateLimitRule.class)))
                .thenReturn(UserRateLimitResult.ALLOWED);
    }

    private MsgTemplate buildSmsTemplate(Integer status) {
        MsgTemplate tpl = new MsgTemplate();
        tpl.setTemplateCode("AUTH_LOGIN_CODE");
        tpl.setChannelType(1);
        tpl.setPriority(1);
        tpl.setStatus(status);
        tpl.setTitleTemplate(null);
        tpl.setContentTemplate("【PulseMsg】验证码 ${code}，优惠 ${amount}");
        tpl.setRateLimitRule("{\"windowSec\":60,\"maxCount\":1,\"dailyMax\":10}");
        return tpl;
    }

    @Test
    void shouldAssembleFiltersInOrderAnnotationSequence() {
        List<String> names = filterChainExecutor.getOrderedFilterNames();
        assertEquals(List.of("ParamRenderFilter", "BlacklistFilter", "UserRateLimitFilter"), names);
    }

    @Test
    void shouldRenderTemplateAndPassWithSpecialCharacters() {
        FilterContext ctx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13912345678")
                .params(Map.of("code", "889900", "amount", "$50\\立减"))
                .build();

        filterChainExecutor.execute(ctx);

        assertFalse(ctx.isBlocked());
        assertEquals("", ctx.getRenderedTitle());
        assertEquals("【PulseMsg】验证码 889900，优惠 $50\\立减", ctx.getRenderedContent());
    }

    @Test
    void shouldBlockWhenTemplateDisabledOrStatusNull() {
        FilterContext disabledCtx = FilterContext.builder()
                .template(buildSmsTemplate(0))
                .receiver("13912345678")
                .params(Map.of("code", "1234", "amount", "10"))
                .build();
        filterChainExecutor.execute(disabledCtx);
        assertTrue(disabledCtx.isBlocked());
        assertEquals(400, disabledCtx.getBlockCode());
        assertEquals("ParamRenderFilter", disabledCtx.getBlockedBy());

        FilterContext nullStatusCtx = FilterContext.builder()
                .template(buildSmsTemplate(null))
                .receiver("13912345678")
                .build();
        filterChainExecutor.execute(nullStatusCtx);
        assertTrue(nullStatusCtx.isBlocked());
        assertEquals(400, nullStatusCtx.getBlockCode());
    }

    @Test
    void shouldValidateReceiverFormatByChannel() {
        FilterContext badPhone = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("12345")
                .params(Map.of("code", "1234", "amount", "10"))
                .build();
        filterChainExecutor.execute(badPhone);
        assertTrue(badPhone.isBlocked());
        assertEquals(400, badPhone.getBlockCode());

        MsgTemplate emailTpl = buildSmsTemplate(1);
        emailTpl.setChannelType(2);
        emailTpl.setTitleTemplate("告警：${service}");
        emailTpl.setContentTemplate("服务 ${service} 异常");

        FilterContext badEmail = FilterContext.builder()
                .template(emailTpl)
                .receiver("not-an-email")
                .params(Map.of("service", "order-svc"))
                .build();
        filterChainExecutor.execute(badEmail);
        assertTrue(badEmail.isBlocked());
        assertEquals(400, badEmail.getBlockCode());

        FilterContext goodEmail = FilterContext.builder()
                .template(emailTpl)
                .receiver("ops@pulsemsg.com")
                .params(Map.of("service", "order-svc"))
                .build();
        filterChainExecutor.execute(goodEmail);
        assertFalse(goodEmail.isBlocked());
        assertEquals("告警：order-svc", goodEmail.getRenderedTitle());
        assertEquals("服务 order-svc 异常", goodEmail.getRenderedContent());
    }

    @Test
    void shouldBlockWhenPlaceholderParamMissing() {
        FilterContext ctx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13912345678")
                .params(Map.of("code", "123456"))
                .build();

        filterChainExecutor.execute(ctx);

        assertTrue(ctx.isBlocked());
        assertEquals(400, ctx.getBlockCode());
        assertEquals("缺少模板参数: amount", ctx.getBlockReason());
        assertEquals("ParamRenderFilter", ctx.getBlockedBy());
    }

    @Test
    void shouldBlockBlacklistedReceiverAndSupportDynamicToggle() {
        FilterContext defaultBlack = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13800000000")
                .params(Map.of("code", "111111", "amount", "5元"))
                .build();
        filterChainExecutor.execute(defaultBlack);
        assertTrue(defaultBlack.isBlocked());
        assertEquals(403, defaultBlack.getBlockCode());
        assertEquals("BlacklistFilter", defaultBlack.getBlockedBy());

        assertDoesNotThrow(() -> blacklistFilter.addBlacklist(null));
        assertDoesNotThrow(() -> blacklistFilter.removeBlacklist("   "));

        String tempPhone = "13799998888";
        blacklistFilter.addBlacklist(" " + tempPhone + " ");
        try {
            FilterContext blockedCtx = FilterContext.builder()
                    .template(buildSmsTemplate(1))
                    .receiver(tempPhone)
                    .params(Map.of("code", "111111", "amount", "5元"))
                    .build();
            filterChainExecutor.execute(blockedCtx);
            assertTrue(blockedCtx.isBlocked());
            assertEquals(403, blockedCtx.getBlockCode());
        } finally {
            blacklistFilter.removeBlacklist(tempPhone);
        }

        FilterContext unblockedCtx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver(tempPhone)
                .params(Map.of("code", "111111", "amount", "5元"))
                .build();
        filterChainExecutor.execute(unblockedCtx);
        assertFalse(unblockedCtx.isBlocked());
    }

    @Test
    void shouldBlockSensitiveWordInRenderedContent() {
        FilterContext ctx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13912345678")
                .params(Map.of("code", "123456", "amount", "兼职刷单返现"))
                .build();

        filterChainExecutor.execute(ctx);

        assertTrue(ctx.isBlocked());
        assertEquals(403, ctx.getBlockCode());
        assertEquals("BlacklistFilter", ctx.getBlockedBy());
        assertTrue(ctx.getBlockReason().contains("刷单"));
    }

    @Test
    void shouldShortCircuitDownstreamFilterWhenBlocked() {
        AtomicInteger downstreamCalls = new AtomicInteger(0);
        MessageFilter probeFilter = new MessageFilter() {
            @Override
            public String name() {
                return "ProbeRateLimitFilter";
            }

            @Override
            public void doFilter(FilterContext context) {
                downstreamCalls.incrementAndGet();
            }
        };

        FilterChainExecutor customChain = new FilterChainExecutor(
                List.of(new ParamRenderFilter(), new BlacklistFilter(), probeFilter)
        );

        FilterContext blackCtx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13800000000")
                .params(Map.of("code", "123456", "amount", "10元"))
                .build();

        customChain.execute(blackCtx);

        assertTrue(blackCtx.isBlocked());
        assertEquals("BlacklistFilter", blackCtx.getBlockedBy());
        assertEquals(0, downstreamCalls.get(), "命中黑名单后必须短路，下游频控过滤器不应被调用");
    }

    @Test
    void shouldBlockWith429WhenUserRateLimitExceeded() {
        // 1. 短窗口频控拦截
        when(redisLuaRateLimiter.tryAcquireUserQuota(anyString(), anyString(), any(RateLimitRule.class)))
                .thenReturn(UserRateLimitResult.SHORT_WINDOW_EXCEEDED);
        FilterContext shortCtx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13912345678")
                .params(Map.of("code", "123456", "amount", "10元"))
                .build();
        filterChainExecutor.execute(shortCtx);
        assertTrue(shortCtx.isBlocked());
        assertEquals(429, shortCtx.getBlockCode());
        assertEquals("UserRateLimitFilter", shortCtx.getBlockedBy());
        assertEquals(UserRateLimitResult.SHORT_WINDOW_EXCEEDED.getDefaultMessage(), shortCtx.getBlockReason());

        // 2. 24小时日上限拦截
        when(redisLuaRateLimiter.tryAcquireUserQuota(anyString(), anyString(), any(RateLimitRule.class)))
                .thenReturn(UserRateLimitResult.DAILY_LIMIT_EXCEEDED);
        FilterContext dailyCtx = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13912345678")
                .params(Map.of("code", "123456", "amount", "10元"))
                .build();
        filterChainExecutor.execute(dailyCtx);
        assertTrue(dailyCtx.isBlocked());
        assertEquals(429, dailyCtx.getBlockCode());
        assertEquals(UserRateLimitResult.DAILY_LIMIT_EXCEEDED.getDefaultMessage(), dailyCtx.getBlockReason());
    }
}
