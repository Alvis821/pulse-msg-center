package com.pulsemsg.chain;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;

/**
 * 消息前置责任链执行器。
 *
 * <p>利用 Spring 自动注入 List&lt;MessageFilter&gt;，容器会按各过滤器上的 @Order 数值从小到大自动排序，
 * 新增或调整过滤器顺序时无需修改本类代码（符合开闭原则）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class FilterChainExecutor {

    /** Spring 按 @Order 从小到大自动装配的过滤器链 */
    private final List<MessageFilter> filters;

    /**
     * 按顺序执行责任链中的所有过滤器，任一节点标记拦截后立即短路退出。
     *
     * <p>主要处理流程：
     * 1. 若 context 为 null，直接抛出 IllegalArgumentException；
     * 2. 按顺序遍历 filters，若循环前或某个 filter.doFilter(context) 执行后检测到 context.isBlocked() 为 true，
     *    打印 debug 日志（记录 blockedBy、receiver、blockCode、blockReason）并立即 break 短路；
     * 3. 全部节点放行后正常返回（此时 context.isBlocked() 为 false，且已完成模板渲染）。
     *
     * @param context 单条消息责任链上下文
     */
    public void execute(FilterContext context) {
        // 1. 入参校验与空链保护
        if (context == null) {
            throw new IllegalArgumentException("context must not be null");
        }
        if (filters == null) {
            return;
        }

        // 2. 按 @Order 顺序依次执行过滤器，任一节点标记拦截后立刻短路退出
        for (MessageFilter filter : filters) {
            if (context.isBlocked()) {
                break;
            }
            filter.doFilter(context);
            if (context.isBlocked()) {
                log.debug("责任链拦截短路: blockedBy={}, receiver={}, blockCode={}, blockReason={}",
                        context.getBlockedBy(),
                        context.getReceiver(),
                        context.getBlockCode(),
                        context.getBlockReason());
                break;
            }
        }
    }

    /**
     * 返回当前装配的过滤器名称列表（按执行顺序，便于启动自检与单元测试验证 @Order 排序）。
     *
     * <p>主要处理流程：
     * 1. 使用 Stream 将 filters 映射为各自的 filter.name() 列表返回。
     *
     * @return 按执行顺序排列的过滤器名称列表
     */
    public List<String> getOrderedFilterNames() {
        // 映射出各过滤器的名称列表，供启动自检与单测校验 @Order 装配顺序
        if (filters == null) {
            return Collections.emptyList();
        }
        return filters.stream()
                .map(MessageFilter::name)
                .toList();
    }
}
