package com.pulsemsg.chain;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 责任链节点 2：黑名单与敏感词拦截过滤器（@Order(20)）。
 *
 * <p>排在 ParamRenderFilter 之后（此时正文已渲染完成）、UserRateLimitFilter 之前（避免被拦消息白白扣减频控配额）。
 * 当前使用线程安全内存集合承载，便于测试与演示；线上海量规模可平滑替换为 Redis Set 与 DFA/AC 自动机。
 */
@Order(20)
@Component
public class BlacklistFilter implements MessageFilter {

    /** 接收人黑名单集合（ConcurrentHashMap.newKeySet() 保证高并发读写线程安全） */
    private final Set<String> blacklistedReceivers = ConcurrentHashMap.newKeySet();

    /** 违禁敏感词集合 */
    private final Set<String> sensitiveWords = ConcurrentHashMap.newKeySet();

    public BlacklistFilter() {
        // 预置默认测试数据，便于直接验收与单元测试
        blacklistedReceivers.add("13800000000");
        sensitiveWords.add("赌博");
        sensitiveWords.add("刷单");
        sensitiveWords.add("代开发票");
    }

    @Override
    public String name() {
        return "BlacklistFilter";
    }

    /**
     * 检查接收人是否命中黑名单，以及渲染后的标题与正文是否包含敏感词。
     *
     * <p>主要处理流程：
     * 1. 检查 context.getReceiver() 是否存在于 blacklistedReceivers 中，命中则 context.block(403, ..., name()) 并返回；
     * 2. 遍历 sensitiveWords，检查 renderedTitle 或 renderedContent 是否包含敏感词，命中则 context.block(403, ..., name()) 并返回；
     * 3. 均未命中则直接放行进入下一节点。
     *
     * @param context 单条消息责任链上下文
     */
    @Override
    public void doFilter(FilterContext context) {
        // 1. 接收人黑名单校验（判空后再查 ConcurrentHashMap 底层集合，避免传入 null 触发 NPE）
        String receiver = context.getReceiver();
        if (receiver != null && blacklistedReceivers.contains(receiver.trim())) {
            context.block(403, "接收人命中黑名单: " + receiver, name());
            return;
        }
        if (sensitiveWords.isEmpty()) {
            return;
        }

        // 2. 扫描已渲染的标题与正文，命中任一违禁敏感词立即拦截
        String renderedTitle = context.getRenderedTitle();
        String renderedContent = context.getRenderedContent();
        for (String sensitiveWord : sensitiveWords) {
            if (sensitiveWord == null || sensitiveWord.isBlank()) {
                continue;
            }
            boolean hitTitle = renderedTitle != null && renderedTitle.contains(sensitiveWord);
            boolean hitContent = renderedContent != null && renderedContent.contains(sensitiveWord);
            if (hitTitle || hitContent) {
                context.block(403, "消息内容包含敏感词: " + sensitiveWord, name());
                return;
            }
        }
    }

    /**
     * 动态添加接收人至黑名单（便于测试与运维动态拉黑）。
     *
     * @param receiver 接收人标识
     */
    public void addBlacklist(String receiver) {
        // ConcurrentHashMap.newKeySet() 禁止存入 null，先判空并去首尾空格后幂等写入
        if (receiver == null || receiver.isBlank()) {
            return;
        }
        blacklistedReceivers.add(receiver.trim());
    }

    /**
     * 将接收人从黑名单移除。
     *
     * @param receiver 接收人标识
     */
    public void removeBlacklist(String receiver) {
        // 先判空防 NPE，再按 trim 后的标识移除
        if (receiver == null || receiver.isBlank()) {
            return;
        }
        blacklistedReceivers.remove(receiver.trim());
    }
}
