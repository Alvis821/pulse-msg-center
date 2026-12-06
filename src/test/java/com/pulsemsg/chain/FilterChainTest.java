package com.pulsemsg.chain;

import com.pulsemsg.entity.MsgTemplate;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Day 4 前置责任链单元测试（基于真实 Spring IoC 容器验证 @Order 排序与全链路短路）。
 */
@SpringJUnitConfig(classes = {
        FilterChainExecutor.class,
        ParamRenderFilter.class,
        BlacklistFilter.class,
        UserRateLimitFilter.class
})
class FilterChainTest {

    @Autowired
    private FilterChainExecutor filterChainExecutor;

    @Autowired
    private BlacklistFilter blacklistFilter;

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

        // status 为 null 时不能抛 NPE，应正常拦截 400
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
        // 1. 短信手机号格式非法
        FilterContext badPhone = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("12345")
                .params(Map.of("code", "1234", "amount", "10"))
                .build();
        filterChainExecutor.execute(badPhone);
        assertTrue(badPhone.isBlocked());
        assertEquals(400, badPhone.getBlockCode());

        // 2. 邮件格式合法放行 & 非法拦截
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
                .params(Map.of("code", "123456")) // 缺少 amount
                .build();

        filterChainExecutor.execute(ctx);

        assertTrue(ctx.isBlocked());
        assertEquals(400, ctx.getBlockCode());
        assertEquals("缺少模板参数: amount", ctx.getBlockReason());
        assertEquals("ParamRenderFilter", ctx.getBlockedBy());
    }

    @Test
    void shouldBlockBlacklistedReceiverAndSupportDynamicToggle() {
        // 1. 默认黑名单 13800000000
        FilterContext defaultBlack = FilterContext.builder()
                .template(buildSmsTemplate(1))
                .receiver("13800000000")
                .params(Map.of("code", "111111", "amount", "5元"))
                .build();
        filterChainExecutor.execute(defaultBlack);
        assertTrue(defaultBlack.isBlocked());
        assertEquals(403, defaultBlack.getBlockCode());
        assertEquals("BlacklistFilter", defaultBlack.getBlockedBy());

        // 2. 动态增删 + null 安全保护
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
}
