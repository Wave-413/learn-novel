package io.github.xxyopen.novel.manager.cache;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;

/**
 * Redis Pub/Sub 订阅器：接收集群节点发出的小说缓存失效广播，清理本机 Caffeine L1 缓存
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookInfoCacheEvictSubscriber implements MessageListener {

    private final BookInfoCacheManager bookInfoCacheManager;

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String payload = new String(message.getBody(), StandardCharsets.UTF_8).trim();
        if (!StringUtils.hasText(payload)) {
            return;
        }
        String bookIdPart = payload;
        int colonIdx = payload.indexOf(':');
        if (colonIdx > 0) {
            String senderInstanceId = payload.substring(0, colonIdx);
            if (bookInfoCacheManager.getInstanceId().equals(senderInstanceId)) {
                return;
            }
            bookIdPart = payload.substring(colonIdx + 1);
        }
        try {
            Long bookId = Long.parseLong(bookIdPart);
            bookInfoCacheManager.evictLocalBookInfoCache(bookId);
            log.info("收到 Redis Pub/Sub 缓存失效广播，已清理本地 Caffeine 缓存，bookId={}", bookId);
        } catch (NumberFormatException ex) {
            log.warn("忽略非法的小说缓存失效广播消息: {}", payload);
        }
    }

}
