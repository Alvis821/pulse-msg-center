package com.pulsemsg.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.pulsemsg.entity.SendTask;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface SendTaskMapper extends BaseMapper<SendTask> {

    /**
     * 原子递增批次主任务成功数，并在全部明细完成时自动推进任务终态（2-已完成 / 3-部分失败）。
     *
     * <p>使用 MySQL 行级原子自增避免多线程并发消费更新同一行时发生丢失更新（Lost Update）；
     * 注意 MySQL 单表 UPDATE 按从左到右顺序求值，后续 CASE 表达式读取的已是自增后的新 success_count。
     *
     * @param taskId 主任务 ID
     * @return 受影响行数
     */
    @Update("""
            UPDATE send_task
            SET success_count = success_count + 1,
                status = CASE
                    WHEN (success_count + fail_count) >= total_count
                         THEN (CASE WHEN fail_count = 0 THEN 2 ELSE 3 END)
                    ELSE 1
                END
            WHERE id = #{taskId}
            """)
    int incrementSuccessCount(@Param("taskId") Long taskId);

    /**
     * 原子递增批次主任务最终失败数，并在全部明细结束时推进为部分失败状态（3）。
     *
     * @param taskId 主任务 ID
     * @return 受影响行数
     */
    @Update("""
            UPDATE send_task
            SET fail_count = fail_count + 1,
                status = CASE
                    WHEN (success_count + fail_count) >= total_count THEN 3
                    ELSE 1
                END
            WHERE id = #{taskId}
            """)
    int incrementFailCount(@Param("taskId") Long taskId);

    /**
     * 死信人工重放时原子回退主任务失败数，并将任务状态回调为执行中（1），以便重放成功后准确收敛为已完成（2）。
     *
     * @param taskId 主任务 ID
     * @return 受影响行数
     */
    @Update("""
            UPDATE send_task
            SET fail_count = GREATEST(fail_count - 1, 0),
                status = 1
            WHERE id = #{taskId}
            """)
    int decrementFailCountOnReplay(@Param("taskId") Long taskId);
}
