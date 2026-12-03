package io.github.xxyopen.novel.dao.mapper;

import io.github.xxyopen.novel.dao.entity.UserReadHistory;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * <p>
 * 用户阅读历史 Mapper 接口
 * </p>
 *
 * @author xiongxiaoyang
 * @date 2022/05/11
 */
public interface UserReadHistoryMapper extends BaseMapper<UserReadHistory> {

    /**
     * 批量幂等 Upsert 用户阅读历史（时间戳防倒退）
     *
     * @param list 阅读历史列表
     * @return 受影响行数
     */
    int batchUpsert(@Param("list") List<UserReadHistory> list);

}
