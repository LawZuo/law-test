package test.law.seckill;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 用户秒杀去重缓存（模拟 Redis SETNX + EXPIRE）
 * key   = productId:userId
 * value = 过期时间戳（毫秒）
 * putIfAbsent 对应 Redis SETNX，过期时间戳 + 定时清理对应 EXPIRE。release 用于秒杀失败时释放占位，保证用户可重试。
 */
public class UserDedupCache {

    // 去重记录默认存活时间（模拟 Redis TTL，秒杀窗口期）
    private final long ttlMillis;

    // 定时清理过期 key
    private final ScheduledExecutorService cleaner;

    // 统计：被拦截的重复请求数
    private final AtomicLong blockedCount = new AtomicLong(0);

    // key -> 过期时间戳
    private final ConcurrentHashMap<String, Long> dedupMap = new ConcurrentHashMap<>();

    public UserDedupCache(long ttlMillis) {
        this.ttlMillis = ttlMillis;
        this.cleaner = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "dedup-cleaner");
            t.setDaemon(true); // 守护线程
            return t;
        });
        // 每隔 ttl/2 清理一次过期条目，避免全量扫描频繁
        long period = Math.max(ttlMillis / 2, 1000);
        this.cleaner.scheduleAtFixedRate(this::cleanExpired, period, period, TimeUnit.MILLISECONDS);
    }

    /**
     * 原子占位 等价于 Redis SETNX + EXPIRE
     * @param productId 商品Id
     * @param userId 用户Id
     * @return true 首次占位成功（可继续秒杀）；false 已存在（重复请求，拦截）
     */
    public boolean tryLock(Long productId, Long userId) {
        String key = productId + ":" + userId;
        long expireAt = System.currentTimeMillis() + ttlMillis;

        // putIfAbsent是原子操作，只有第一个线程才能写入成功
        Long prev = dedupMap.putIfAbsent(key, expireAt);

        // 首次秒杀
        if (prev == null) return true;
        // 已存在，可能过期了
        if (prev < System.currentTimeMillis()) {
            // 只有当前值仍是 prev 时才能替换，避免并发覆盖新写入的未过期记录
            if (dedupMap.replace(key, prev, expireAt)) {
                return true;
            }
        }
        // 重复秒杀
        blockedCount.incrementAndGet();
        return false;
    }

    /**
     * 秒杀失败时占位（库存不足等场景允许用户重试）
     * 下单成功则保留占位直到TTL过期，防止重复下单
     * @param productId 商品Id
     * @param userId 用户Id
     */
    public void release(Long productId, Long userId) {
        dedupMap.remove(productId + ":" + userId);
    }

    public long getBlockedCount() {
        return blockedCount.get();
    }

    public int size() {
        return dedupMap.size();
    }

    public void shutdown() {
        cleaner.shutdown();
    }

    private void cleanExpired() {
        long now = System.currentTimeMillis();
        // remove(key, value) 是原子操作，只有值匹配才删除，避免误删刚刷新过的记录
        dedupMap.entrySet().removeIf(e -> e.getValue() < now);
    }
}
