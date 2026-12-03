-- =====================================================================
-- Day 15 ~ Day 16：核心慢 SQL 诊断与联合/覆盖索引优化脚本（MySQL 8.0 幂等可执行）
-- =====================================================================
-- 覆盖范围：
--   1. book_info：分类推荐覆盖索引、多条件筛选联合索引、作家作品列表索引
--   2. book_comment：作品最新评论索引、会员“我的评论”最左前缀修复索引
--   3. book_chapter：章节目录覆盖索引（配合代码侧仅 SELECT id, chapter_name, is_vip）
--   4. user_bookshelf / user_read_history：书架与阅读历史倒序分页索引
--
-- 冗余索引诊断说明（暂保留兼容脚本，生产环境确认无依赖后可择机清理）：
--   - 原表各处均存在 `UNIQUE KEY pk_id (id)`，与 `PRIMARY KEY (id)` 完全重复，写入时增加额外 B+Tree 维护开销；
--   - `book_chapter` 原有 `idx_bookId (book_id)` 已被 `uk_bookId_chapterNum (book_id, chapter_num)` 与新建覆盖索引的最左前缀覆盖；
--   - 可按需执行：ALTER TABLE book_chapter DROP INDEX idx_bookId;
-- =====================================================================

DROP PROCEDURE IF EXISTS sp_create_index_if_not_exists;

DELIMITER $$
CREATE PROCEDURE sp_create_index_if_not_exists(
    IN p_table_name VARCHAR(64),
    IN p_index_name VARCHAR(64),
    IN p_index_cols VARCHAR(255)
)
BEGIN
    DECLARE v_cnt INT DEFAULT 0;
    SELECT COUNT(1) INTO v_cnt
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = p_table_name
      AND index_name = p_index_name;

    IF v_cnt = 0 THEN
        SET @ddl = CONCAT('CREATE INDEX `', p_index_name, '` ON `', p_table_name, '` (', p_index_cols, ')');
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END $$
DELIMITER ;

-- 1. book_info 联合/覆盖索引
-- 1.1 同类推荐 & 分类最新更新：配合 SELECT id 消除回表，按 last_chapter_update_time 倒序消除 Using filesort
CALL sp_create_index_if_not_exists(
    'book_info',
    'idx_cat_updateTime_wordCount',
    '`category_id`, `last_chapter_update_time`, `word_count`'
);

-- 1.2 门户多条件筛选（searchBooks）：等值条件(work_direction, category_id, book_status)前置，范围/排序列(last_chapter_update_time)置后
CALL sp_create_index_if_not_exists(
    'book_info',
    'idx_dir_cat_status_updateTime',
    '`work_direction`, `category_id`, `book_status`, `last_chapter_update_time`'
);

-- 1.3 作家后台作品分页列表（listAuthorBooks）：消除全表扫描与 Using filesort
CALL sp_create_index_if_not_exists(
    'book_info',
    'idx_authorId_createTime',
    '`author_id`, `create_time`'
);

-- 2. book_comment 索引优化
-- 2.1 书籍详情页最新 5 条评论（listNewestComments）：按 book_id 定位后直接索引有序取前 5 条，消除 Using filesort
CALL sp_create_index_if_not_exists(
    'book_comment',
    'idx_bookId_createTime',
    '`book_id`, `create_time`'
);

-- 2.2 会员“我的评论”分页（listComments）：修复原 uk_bookId_userId 最左前缀失效导致的 ALL 全表扫描 + filesort
CALL sp_create_index_if_not_exists(
    'book_comment',
    'idx_userId_updateTime',
    '`user_id`, `update_time`'
);

-- 3. book_chapter 覆盖索引
-- 配合 BookServiceImpl.listChapters 仅查询 (id, chapter_name, is_vip)，实现 Using index 零回表且按 chapter_num 顺序扫
CALL sp_create_index_if_not_exists(
    'book_chapter',
    'idx_bookId_chapterNum_cover',
    '`book_id`, `chapter_num`, `chapter_name`, `is_vip`'
);

-- 4. user_bookshelf & user_read_history 索引
-- 优化书架与阅读历史按最近更新/阅读时间倒序分页，消除 Using filesort
CALL sp_create_index_if_not_exists(
    'user_bookshelf',
    'idx_userId_updateTime',
    '`user_id`, `update_time`'
);

CALL sp_create_index_if_not_exists(
    'user_read_history',
    'idx_userId_updateTime',
    '`user_id`, `update_time`'
);

DROP PROCEDURE IF EXISTS sp_create_index_if_not_exists;
