package com.pulsemsg.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pulsemsg.cache.TemplateCacheService;
import com.pulsemsg.common.BizException;
import com.pulsemsg.dto.TemplateCreateReq;
import com.pulsemsg.dto.TemplateUpdateReq;
import com.pulsemsg.entity.MsgTemplate;
import com.pulsemsg.mapper.MsgTemplateMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.util.Iterator;
import java.util.Locale;
import java.util.Set;

@Service
@RequiredArgsConstructor
public class TemplateServiceImpl implements TemplateService {

    private static final Set<String> ALLOWED_RATE_LIMIT_FIELDS = Set.of("windowSec", "maxCount", "dailyMax");

    private final MsgTemplateMapper msgTemplateMapper;

    private final ObjectMapper objectMapper;

    private final TemplateCacheService templateCacheService;

    /**
     * 创建消息模板。
     *
     * <p>主要处理流程：
     * 1. 校验频控规则 rateLimitRule 是否为合法 JSON；
     * 2. 将请求 DTO 转换为 MsgTemplate 实体对象；
     * 3. 设置默认值：titleTemplate 为空字符串、status = 1、version = 1；
     * 4. 将模板信息持久化到 MySQL；
     * 5. 根据生成的主键重新查询数据库，返回完整的模板信息。
     *
     * <p>若 templateCode 已存在，由数据库唯一索引保证唯一性，
     * 插入失败后交由全局异常处理器转换为业务冲突响应。
     *
     * @param req 模板创建请求，包含模板编码、名称、渠道类型、
     *            优先级、标题模板、内容模板及频控规则
     * @return 创建成功后的消息模板实体，包含数据库生成的主键及时间字段
     * @throws BizException 频控规则不是合法 JSON 时抛出 400 业务异常
     */
    @Override
    public MsgTemplate create(TemplateCreateReq req){
        // 1. 若传了频控规则，先校验它是不是合法 JSON
        validRateLimitRule(req.getRateLimitRule());

        // 2. DTO 转 Entity，归一化模板编码为大写并补上业务默认值
        MsgTemplate entity = new MsgTemplate();
        BeanUtils.copyProperties(req, entity);
        if (StringUtils.hasText(entity.getTemplateCode())) {
            entity.setTemplateCode(normalizeCode(entity.getTemplateCode()));
        }
        if (entity.getTitleTemplate() == null) {
            entity.setTitleTemplate("");
        }
        entity.setStatus(1);
        entity.setVersion(1);

        // 3. 落库（若 templateCode 重复，MySQL 唯一索引抛 DuplicateKeyException，全局异常会转 409）
        msgTemplateMapper.insert(entity);

        // 4. 清除可能提前种下的空值防穿透缓存（防止刚创建完短时间内仍读到 404）
        templateCacheService.evict(entity.getTemplateCode());

        // 5. 回查一次，把数据库自动填充的 createdAt / updatedAt 带回来
        return msgTemplateMapper.selectById(entity.getId());
    }

    /**
     * 根据模板编码查询消息模板（走 Caffeine L1 + Redis L2 多级缓存）。
     *
     * <p>主要处理流程：
     * 1. 委托 TemplateCacheService 按 L1 -> L2 -> 分布式互斥锁回源 MySQL 顺序查询；
     * 2. 模板不存在时由缓存层写入空值哨兵并抛出 404 业务异常。
     *
     * @param templateCode 消息模板唯一编码
     * @return 查询到的消息模板实体
     * @throws BizException 模板不存在时抛出 404 业务异常
     */
    @Override
    public MsgTemplate getByCode(String templateCode){
        return templateCacheService.getByCode(templateCode);
    }

    /**
     * 分页查询消息模板列表。
     *
     * <p>使用 MyBatis-Plus 分页插件实现模板数据的分页查询，
     * 支持按照渠道类型 channelType 和模板状态 status 进行条件筛选。
     *
     * <p>查询条件均为可选条件：
     * 1. channelType 不为空时，按照渠道类型过滤；
     * 2. status 不为空时，按照模板启用状态过滤；
     * 3. 两个条件均为空时，查询所有模板。
     *
     * @param pageNum 当前页码，从 1 开始
     * @param pageSize 每页显示的数据条数
     * @param channelType 渠道类型筛选条件，为 null 时不限制渠道类型
     * @param status 模板状态筛选条件，为 null 时不限制模板状态
     * @return MyBatis-Plus 分页对象，包含当前页数据、总记录数及总页数等信息
     */
    @Override
    public Page<MsgTemplate> pageList(int pageNum, int pageSize, Integer channelType, Integer status){
        // 1. 防御性限制分页参数：页码至少为 1，单页上限 100（防止调用方传 10 万条把服务内存打爆）
        int safePageNum = Math.max(pageNum, 1);
        int safePageSize = Math.min(Math.max(pageSize, 1), 100);

        // 2. 动态拼装查询条件（首个 boolean 为 true 才拼入 SQL；两条件都传时命中联合索引 idx_channel_status）
        LambdaQueryWrapper<MsgTemplate> wrapper = new LambdaQueryWrapper<MsgTemplate>()
                .eq(channelType != null, MsgTemplate::getChannelType, channelType)
                .eq(status != null, MsgTemplate::getStatus, status)
                .orderByDesc(MsgTemplate::getId);

        // 3. 交给 MyBatis-Plus 分页插件执行（自动拦截拆成 1 条 COUNT + 1 条 LIMIT 查询）
        return msgTemplateMapper.selectPage(new Page<>(safePageNum, safePageSize), wrapper);
    }

    /**
     * 根据模板编码更新消息模板，采用局部更新和乐观锁机制。
     *
     * <p>主要处理流程：
     * 1. 将 templateCode 统一去空白转大写后回源 DB 查询原模板记录，不存在时抛出 404 异常；
     * 2. 校验非空 name / contentTemplate 不得为空白字符串，并校验 rateLimitRule JSON 字段名、非负整数与短窗口配对完整性；
     * 3. 若请求传入期望 version，校验与库中版本一致（不一致抛 409 冲突）；若未传任何待更新字段，直接幂等返回原记录；
     * 4. 构造局部更新条件，仅更新请求中非 null 的字段，并使用 id 与 expectedVersion 实现乐观锁控制；
     * 5. 更新成功后将 version 加 1，并调用 Cache-Aside 失效 L2/L1 多级缓存；
     * 6. 根据主键重新查询并返回更新后的模板信息。
     *
     * <p>若数据库受影响行数为 0，说明模板可能已被其他线程修改，
     * 或更新条件不再满足，抛出 409 并发修改异常。
     *
     * @param templateCode 待更新模板的唯一编码
     * @param req 模板更新请求，包含需要修改的模板字段，
     *            未传入的字段保持原值
     * @return 更新成功后的消息模板实体
     * @throws BizException 模板不存在时抛出 404 异常；
     *                      频控规则格式错误时抛出 400 异常；
     *                      乐观锁更新失败时抛出 409 异常
     */
    @Override
    public MsgTemplate updateByCode(String templateCode, TemplateUpdateReq req){
        String normalizedCode = normalizeCode(templateCode);
        if (!StringUtils.hasText(normalizedCode)) {
            throw new BizException(404, "模板不存在: " + templateCode);
        }
        // 1. 写操作直接回源 DB 查原记录（避免读取到可能短暂陈旧的缓存版本号）
        MsgTemplate old = msgTemplateMapper.selectOne(
                new LambdaQueryWrapper<MsgTemplate>()
                        .eq(MsgTemplate::getTemplateCode, normalizedCode)
        );
        if (old == null) {
            throw new BizException(404, "模板不存在: " + normalizedCode);
        }
        if (req == null) {
            return old;
        }
        if (req.getName() != null && !StringUtils.hasText(req.getName())) {
            throw new BizException(400, "模板名称不能为空白字符串");
        }
        if (req.getContentTemplate() != null && !StringUtils.hasText(req.getContentTemplate())) {
            throw new BizException(400, "正文模板不能为空白字符串");
        }
        validRateLimitRule(req.getRateLimitRule());

        // 若前端显式传入期望 version，校验多端并发编辑冲突；未传则退化为防服务端同毫秒并发写
        Integer expectedVersion = req.getVersion() != null ? req.getVersion() : old.getVersion();
        if (!expectedVersion.equals(old.getVersion())) {
            throw new BizException(409, "模板版本冲突，当前最新 version=" + old.getVersion() + "，请刷新后重试");
        }

        boolean hasFieldToUpdate = req.getName() != null
                || req.getChannelType() != null
                || req.getPriority() != null
                || req.getTitleTemplate() != null
                || req.getContentTemplate() != null
                || req.getRateLimitRule() != null
                || req.getStatus() != null;
        if (!hasFieldToUpdate) {
            return old;
        }

        // 2. 构造局部更新 + 乐观锁条件（WHERE id = ? AND version = ?）
        LambdaUpdateWrapper<MsgTemplate> wrapper = new LambdaUpdateWrapper<MsgTemplate>()
                .eq(MsgTemplate::getId, old.getId())
                .eq(MsgTemplate::getVersion, expectedVersion)
                .set(req.getName() != null, MsgTemplate::getName, req.getName())
                .set(req.getChannelType() != null, MsgTemplate::getChannelType, req.getChannelType())
                .set(req.getPriority() != null, MsgTemplate::getPriority, req.getPriority())
                .set(req.getTitleTemplate() != null, MsgTemplate::getTitleTemplate, req.getTitleTemplate())
                .set(req.getContentTemplate() != null, MsgTemplate::getContentTemplate, req.getContentTemplate())
                .set(req.getRateLimitRule() != null, MsgTemplate::getRateLimitRule, req.getRateLimitRule())
                .set(req.getStatus() != null, MsgTemplate::getStatus, req.getStatus())
                .set(MsgTemplate::getVersion, expectedVersion + 1);

        // 3. 受影响行数为 0 说明期间被别的线程改过 version，乐观锁拦截
        int rows = msgTemplateMapper.update(null, wrapper);
        if (rows == 0) {
            throw new BizException(409, "模板被并发修改，请重试");
        }
        // 4. Cache-Aside：先更 DB 再删缓存（使用库中规范编码并经缓存层归一化，防大小写残留）
        templateCacheService.evict(old.getTemplateCode());
        return msgTemplateMapper.selectById(old.getId());
    }

    /**
     * 根据模板编码删除消息模板。
     *
     * <p>首先根据 templateCode 定位待删除的模板记录，
     * 若模板不存在，则抛出资源不存在异常。
     *
     * <p>找到对应记录后执行删除操作，并失效多级缓存，
     * 删除成功后不再允许通过该模板编码查询到此模板。
     *
     * @param templateCode 待删除模板的唯一编码
     * @throws BizException 模板不存在时抛出 404 业务异常
     */
    @Override
    public void deleteByCode(String templateCode){
        String normalizedCode = normalizeCode(templateCode);
        if (!StringUtils.hasText(normalizedCode)) {
            throw new BizException(404, "模板不存在: " + templateCode);
        }
        // 1. 按业务唯一键单条 SQL 删除（避免先 SELECT 再 DELETE 多一次 DB 往返）
        int rows = msgTemplateMapper.delete(
                new LambdaQueryWrapper<MsgTemplate>()
                        .eq(MsgTemplate::getTemplateCode, normalizedCode)
        );
        // 2. 受影响行数为 0 说明模板不存在，抛 404 交由全局异常处理
        if (rows == 0) throw new BizException(404, "模板不存在: " + normalizedCode);
        // 3. Cache-Aside：先删 DB 再删多级缓存
        templateCacheService.evict(normalizedCode);
    }

    /**
     * 校验消息模板中的频控规则 JSON 语法及字段类型/取值合法性。
     *
     * <p>处理规则：
     * 1. 当频控规则为 null 时，跳过校验；
     * 2. 当频控规则为空白字符串或非 JSON 对象时，抛出 400 业务异常；
     * 3. 仅允许 windowSec、maxCount、dailyMax 三个已知字段（防拼写错误导致频控静默失效），且非空字段必须为非负整数；
     * 4. 若启用短窗口频控，windowSec 与 maxCount 必须同时大于 0。
     *
     * @param rateLimitRule 频控规则 JSON 字符串
     * @throws BizException JSON 格式或频控字段非法时抛出 400 业务异常
     */
    private void validRateLimitRule(String rateLimitRule){
        // 1. 为 null 表示不配置（create）或不修改（updateByCode），直接放行
        if (rateLimitRule == null) return;
        // 2. 拦截 "" 或纯空格：MySQL 的 JSON 列允许 NULL，但写入空串会触发 Invalid JSON text 报 500
        if (!StringUtils.hasText(rateLimitRule)) {
            throw new BizException(400, "rateLimitRule 不能为空白字符串，不设置请省略或传 null");
        }
        JsonNode node;
        try {
            // 3. 解析为 JsonNode，强制要求必须是 JSON 对象 {...}
            node = objectMapper.readTree(rateLimitRule);
        } catch (JsonProcessingException e) {
            throw new BizException(400, "rateLimitRule 不是合法 JSON");
        }
        if (node == null || !node.isObject()) {
            throw new BizException(400, "rateLimitRule 必须是合法的 JSON 对象");
        }

        // 4. 校验字段名、非负整数类型以及短窗口配对完整性，防止坏配置入库后运行期反序列化异常绕过频控
        Iterator<String> fieldNames = node.fieldNames();
        while (fieldNames.hasNext()) {
            String field = fieldNames.next();
            if (!ALLOWED_RATE_LIMIT_FIELDS.contains(field)) {
                throw new BizException(400, "rateLimitRule 包含未知字段: " + field);
            }
            JsonNode val = node.get(field);
            if (val != null && !val.isNull()) {
                if (!val.isIntegralNumber() || !val.canConvertToInt() || val.intValue() < 0) {
                    throw new BizException(400, "rateLimitRule 字段 " + field + " 必须为非负整数");
                }
            }
        }
        int windowSec = node.path("windowSec").asInt(0);
        int maxCount = node.path("maxCount").asInt(0);
        if ((windowSec > 0) != (maxCount > 0)) {
            throw new BizException(400, "配置短窗口频控时 windowSec 与 maxCount 必须同时大于 0");
        }
    }

    private String normalizeCode(String templateCode) {
        if (templateCode == null || templateCode.isBlank()) {
            return "";
        }
        return templateCode.trim().toUpperCase(Locale.ROOT);
    }
}
