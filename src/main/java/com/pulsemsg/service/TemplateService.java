package com.pulsemsg.service;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.pulsemsg.dto.TemplateCreateReq;
import com.pulsemsg.dto.TemplateUpdateReq;
import com.pulsemsg.entity.MsgTemplate;

public interface TemplateService {

    MsgTemplate create(TemplateCreateReq req);

    MsgTemplate getByCode(String templateCode);

    Page<MsgTemplate> pageList(int pageNum, int pageSize, Integer channelType, Integer status);

    MsgTemplate updateByCode(String templateCode, TemplateUpdateReq req);

    void deleteByCode(String templateCode);


}
