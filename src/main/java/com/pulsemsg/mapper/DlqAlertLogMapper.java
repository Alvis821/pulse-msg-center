package com.pulsemsg.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.pulsemsg.entity.DlqAlertLog;
import org.apache.ibatis.annotations.Mapper;

/**
 * 死信异常告警表 Mapper（对应 dlq_alert_log 表）。
 */
@Mapper
public interface DlqAlertLogMapper extends BaseMapper<DlqAlertLog> {
}
