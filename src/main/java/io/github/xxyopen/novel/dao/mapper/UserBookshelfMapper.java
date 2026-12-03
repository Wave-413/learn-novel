package io.github.xxyopen.novel.dao.mapper;

import io.github.xxyopen.novel.dao.entity.UserBookshelf;
import io.github.xxyopen.novel.dao.entity.UserReadHistory;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * <p>
 * 用户书架 Mapper 接口
 * </p>
 *
 * @author xiongxiaoyang
 * @date 2022/05/11
 */
public interface UserBookshelfMapper extends BaseMapper<UserBookshelf> {

    /**
     * 幂等加入或更新书架记录
     *
     * @param bookshelf 书架实体
     * @return 受影响行数
     */
    int upsertBookshelf(UserBookshelf bookshelf);

    /**
     * 批量同步已入书架书籍的最新阅读章节ID（时间戳防倒退）
     *
     * @param list 阅读进度列表
     * @return 受影响行数
     */
    int batchSyncPreContentId(@Param("list") List<UserReadHistory> list);

}
