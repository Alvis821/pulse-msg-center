package com.pulsemsg.chain;

/**
 * 消息发送前置责任链过滤器统一接口。
 *
 * <p>各具体过滤器实现本接口并标注 @Component 与 @Order，由 Spring 自动按顺序装配进 FilterChainExecutor。
 */
public interface MessageFilter {

    /**
     * 获取当前过滤器名称（用于拦截归因与日志排查）。
     *
     * @return 过滤器名称
     */
    String name();

    /**
     * 执行当前节点的校验或渲染加工逻辑。
     *
     * <p>若需阻断当前消息继续流转，调用 context.block(...) 标记拦截即可，
     * 不要用抛出异常代替正常的业务拦截（避免批量群发时单条拦截打断整批任务）。
     *
     * @param context 单条消息责任链上下文
     */
    void doFilter(FilterContext context);
}
