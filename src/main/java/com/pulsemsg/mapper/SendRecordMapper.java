package com.pulsemsg.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.pulsemsg.entity.SendRecord;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface SendRecordMapper extends BaseMapper<SendRecord> {
}
