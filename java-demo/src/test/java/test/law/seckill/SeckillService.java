package test.law.seckill;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 秒杀服务：限流 + 库存扣减 + 异步下单
 */
@Slf4j
public class SeckillService {

    // 库存缓存结构
    private final StockCache stockCache;

    // 开关：秒杀开关
    private final AtomicBoolean seckillOpen = new AtomicBoolean(false);

    // 限流：信号量控制并发，模拟令牌
    private final Semaphore rateLimiter = new Semaphore(500, true);

    // 已生成订单计数器
    private final AtomicInteger orderCounter = new AtomicInteger(0);

    // 秒杀结果：订单号 -> 结果
    private final ConcurrentHashMap<String, Boolean> orderResult = new ConcurrentHashMap<>();

    // 异步下单线程池
    private final ThreadPoolExecutor orderExecutor;

    // 用户去重
    private final UserDedupCache userDedupCache;

    public SeckillService(StockCache stockCache, UserDedupCache userDedupCache) {
        this.stockCache = stockCache;
        this.userDedupCache = userDedupCache;

        // 核心线程数 = CPU核数； 最大线程数 = 2*CPU
        int cpu = Runtime.getRuntime().availableProcessors();
        this.orderExecutor = new ThreadPoolExecutor(
                cpu,
                cpu * 2,
                60L,
                TimeUnit.SECONDS,
                new LinkedBlockingDeque<>(1000), // 有界队列
                new ThreadFactory() {
                    private final AtomicInteger idx = new AtomicInteger(1);

                    @Override
                    public Thread newThread(Runnable r) {
                        Thread t = new Thread(r, "order-worker-" + idx.getAndDecrement());
                        t.setDaemon(false);
                        return t;
                    }
                },
                new ThreadPoolExecutor.CallerRunsPolicy() // 队列满时调用者执行，反正
        );
    }

    /**
     * 开启秒杀
     */
    public void openSeckill() {
        seckillOpen.set(true);
    }

    /**
     * 关闭秒杀
     */
    public void closeSeckill() {
        seckillOpen.set(false);
    }

    /**
     * 秒杀入口
     * @param productId 商品ID
     * @param userId 用户ID
     * @return 订单号，失败返回null
     */
    public String seckill(Long productId, Long userId) {
        // 1. 判断活动是否开启
        if (!seckillOpen.get()) {
            log.warn("[用户{}秒杀未开启]", userId);
            return null;
        }

        // 2. 限流：tryAcquire 不阻塞，拿不到令牌直接拒绝
        if (!rateLimiter.tryAcquire()) {
            log.warn("[用户{}] 被限流，请稍后重试", userId);
            return null;
        }

        // 3. 去重：防止同一用户重复秒杀
        if (!userDedupCache.tryLock(userId, productId)) {
            log.warn("[用户{}] 重复秒杀，已拦截", userId);
            return null;
        }

        // 4. CAS扣减库存
        boolean deducted = stockCache.deductStock(productId);
        if (!deducted) {
            // 库存不足，释放去重占位，允许用户后续重试
            userDedupCache.release(userId, productId);
            log.error("[用户{}]库存不足，秒杀失败", userId);
            return null;
        }

        // 生成订单，异步落库
        String orderNo = "ORDER-" + productId + "-" + userId + "-" + orderCounter.incrementAndGet();
        orderResult.put(orderNo, false); // 初始化处理中

        try {
            orderExecutor.execute(() -> {
                try {
                    Thread.sleep(200); // 模拟异步落库耗时
                    orderResult.put(orderNo, true);
                    log.info("用户{}下单成功，订单号：{}", userId, orderNo);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    orderResult.put(orderNo, false);
                    // 下单异常：回滚库存，释放占位
                    userDedupCache.release(userId, productId);
                }
            });
        } catch (RejectedExecutionException e) {
            // 处理异常
            log.info("[用户{}] 下单队列已满，回滚库存", userId);
            // 回滚库存（简化：实际需要补偿机制）
            stockCache.getStock(productId); // 占位
            return null;
        }

        return orderNo;
    }

    /**
     * 检查订单是否成功
     */
    public boolean isOrderSuccess(String orderNo) {
        Boolean result = orderResult.get(orderNo);
        return result != null && result;
    }

    /**
     * 关闭服务
     */
    public void shutdown() {
        orderExecutor.shutdown();
        userDedupCache.shutdown();
        try {
            if (!orderExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                orderExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            orderExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 获取商品库存
     * @param productId 商品ID
     * @return 库存数量
     */
    public int getStockCache(Long productId) {
        return stockCache.getStock(productId);
    }
}