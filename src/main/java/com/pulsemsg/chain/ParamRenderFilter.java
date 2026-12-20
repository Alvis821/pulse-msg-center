package com.pulsemsg.chain;

import com.pulsemsg.common.enums.ChannelType;
import com.pulsemsg.entity.MsgTemplate;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 责任链节点 1：参数校验与模板占位符渲染过滤器（@Order(10)）。
 *
 * <p>排在链路最前面，先拦截禁用模板、非法接收人及缺失占位符参数的无效请求，
 * 避免无效流量浪费后续黑名单校验与 Redis 频控配额。
 */
@Order(10)
@Component
public class ParamRenderFilter implements MessageFilter {

    /** 匹配 ${varName} 占位符的预编译正则（避免每次渲染重复编译） */
    private static final Pattern PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{([^}]+)}");

    /** 简化的中国大陆手机号正则（1 开头 11 位数字） */
    private static final Pattern PHONE_PATTERN = Pattern.compile("^1\\d{10}$");

    /** 简化的邮箱格式正则 */
    private static final Pattern EMAIL_PATTERN = Pattern.compile("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$");

    @Override
    public String name() {
        return "ParamRenderFilter";
    }

    /**
     * 校验模板状态与接收人格式，并将标题/正文中的 ${var} 占位符替换为真实参数值。
     *
     * <p>主要处理流程：
     * 1. 校验 context.getTemplate() 不为 null，且 status == 1（禁用模板调用 context.block(400, ..., name()) 并返回）；
     * 2. 校验 context.getReceiver() 非空白，并调用 validateReceiverFormat 按渠道类型做基础格式校验；
     * 3. 调用 renderTemplate 分别渲染 template.getTitleTemplate() 与 template.getContentTemplate()；
     * 4. 若渲染过程中发现缺失必要占位符参数，标记拦截（400）并返回；
     * 5. 渲染成功后将结果写入 context.setRenderedTitle(...) 与 context.setRenderedContent(...)。
     *
     * @param context 单条消息责任链上下文
     */
    @Override
    public void doFilter(FilterContext context) {
        // 1. 校验模板存在且处于启用状态（用常量 equals 防止包装类 Integer 自动拆箱 NPE）
        MsgTemplate template = context.getTemplate();
        if (template == null) {
            context.block(400, "模板不存在", name());
            return;
        }
        if (!Integer.valueOf(1).equals(template.getStatus())) {
            context.block(400, "模板已禁用", name());
            return;
        }

        // 2. 校验接收人非空并统一去除首尾空白（防止加空格分裂频控 Key），再按渠道校验长度与格式
        String rawReceiver = context.getReceiver();
        if (rawReceiver == null || rawReceiver.isBlank()) {
            context.block(400, "接收人不能为空", name());
            return;
        }
        String receiver = rawReceiver.trim();
        context.setReceiver(receiver);
        if (receiver.length() > 128) {
            context.block(400, "接收人长度不能超过 128", name());
            return;
        }
        if (!validateReceiverFormat(template.getChannelType(), receiver)) {
            context.block(400, "接收人格式不合法: " + receiver, name());
            return;
        }

        // 3. 分别渲染标题与正文占位符，缺失必要参数时标记拦截
        String renderedTitle;
        String renderedContent;
        try {
            renderedTitle = renderTemplate(template.getTitleTemplate(), context.getParams());
            renderedContent = renderTemplate(template.getContentTemplate(), context.getParams());
        } catch (IllegalArgumentException e) {
            context.block(400, e.getMessage(), name());
            return;
        }

        // 4. 将渲染产物写回上下文，供下游敏感词校验与实际发送使用
        context.setRenderedTitle(renderedTitle);
        context.setRenderedContent(renderedContent);
    }

    /**
     * 按模板渠道类型对接收人标识做基础格式校验。
     *
     * <p>校验规则：
     * 1. MOCK_SMS(1)：需匹配 PHONE_PATTERN；
     * 2. EMAIL(2)：需匹配 EMAIL_PATTERN；
     * 3. WEBHOOK(3)：非空白字符串即可（允许传入自定义机器人标识或 URL）。
     *
     * @param channelType 渠道编码（1-Mock短信 2-邮件 3-Webhook）
     * @param receiver    接收人标识
     * @return 格式合法返回 true，否则返回 false
     */
    private boolean validateReceiverFormat(Integer channelType, String receiver) {
        // 1. 基础空值防御
        if (channelType == null || receiver == null || receiver.isBlank()) {
            return false;
        }
        // 2. 映射为强类型渠道枚举，未知渠道编码直接判非法
        ChannelType type;
        try {
            type = ChannelType.fromCode(channelType);
        } catch (IllegalArgumentException e) {
            return false;
        }
        // 3. 按渠道规则校验接收人格式
        return switch (type) {
            case MOCK_SMS -> PHONE_PATTERN.matcher(receiver).matches();
            case EMAIL -> EMAIL_PATTERN.matcher(receiver).matches();
            case WEBHOOK -> true;
        };
    }

    /**
     * 将模板文本中的 ${var} 占位符替换为 params 中对应的值。
     *
     * <p>主要处理流程：
     * 1. 若 rawTemplate 为 null 或空串，直接返回空串 ""；
     * 2. 使用 PLACEHOLDER_PATTERN.matcher(rawTemplate) 循环查找占位符并提取变量名 matcher.group(1)；
     * 3. 从 params 中取值：若 params 为 null 或对应值为 null，抛出 IllegalArgumentException("缺少模板参数: " + varName)；
     * 4. 使用 matcher.appendReplacement(sb, Matcher.quoteReplacement(value)) 防特殊字符（如 $、\）转义报错；
     * 5. 循环结束调用 matcher.appendTail(sb) 返回渲染后的完整文本。
     *
     * @param rawTemplate 原始模板字符串
     * @param params      占位符参数 Map
     * @return 渲染完成后的文本
     */
    private String renderTemplate(String rawTemplate, Map<String, String> params) {
        // 1. null 或空白模板归一化为空串 ""，避免写入 NOT NULL 数据库列时报错
        if (rawTemplate == null || rawTemplate.isBlank()) {
            return "";
        }
        // 2. 逐个扫描 ${varName} 占位符并替换为 params 中的对应值
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(rawTemplate);
        StringBuilder builder = new StringBuilder();
        while (matcher.find()) {
            String key = matcher.group(1);
            String value = (params == null) ? null : params.get(key);
            if (value == null) {
                throw new IllegalArgumentException("缺少模板参数: " + key);
            }
            // 使用 quoteReplacement 转义 $ 和 \，避免参数值包含金额符号等特殊字符时触发正则替换异常
            matcher.appendReplacement(builder, Matcher.quoteReplacement(value));
        }
        // 3. 拼接最后一个占位符之后的尾部文本
        matcher.appendTail(builder);
        return builder.toString();
    }
}
