package test.law.seckill;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * JUC秒杀服务
 * <p>
 * Q: 1000个用户同时抢购一件库存为100的商品，用户余额不足的10秒后自动取消订单，从排队中命中一位用户；
 * <p>
 * 核心链路：
 * Semaphore 限流 → ThreadPoolExecutor 执行 → AtomicInteger CAS 扣库存 →
 * ConcurrentHashMap 记录用户 → CountDownLatch 汇总结果
 */
@Slf4j
public class SeckillService {

    private final AtomicInteger counter; // 库存数量
    private final ConcurrentHashMap<Long, Boolean> buyers; // 已抢到用户
    private final ThreadPoolExecutor executor; // 有界线程池
    private final Semaphore semaphore; // 限制并发进入扣减逻辑

    /**
     * 初始化库存&最大
     * @param count
     * @param maxConcurrent
     */
    public SeckillService(int count, int maxConcurrent) {
        this.counter = new AtomicInteger(count);
        this.buyers = new ConcurrentHashMap<>();
        this.semaphore = new Semaphore(maxConcurrent);

        int cores = Runtime.getRuntime().availableProcessors();
        this.executor = new ThreadPoolExecutor(
                cores * 2, // 核心线程数
                cores * 4, // 最大线程
                60,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(count), //有界队列
                new ThreadFactory() {

                    private final AtomicInteger idx = new AtomicInteger(1);

                    @Override
                    public Thread newThread(Runnable r) {
                        Thread t = new Thread(r, "seckill-" + idx.getAndIncrement());
                        t.setDaemon(false);
                        return t;
                    }
                },
                new ThreadPoolExecutor.CallerRunsPolicy() // 满了让提交线程自己跑，天然降速
        );
    }

    /** 提交秒杀请求，返回 Future 便于批量汇总 */
    public Future<Boolean> submit(long userId) {
        return executor.submit(() -> trySeckill(userId));
    }

    public int remainingCounter() {
        return counter.get();
    }

    public void shutdown() {
        executor.shutdown();

        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }

    private boolean trySeckill(long userId) {
        // 1. 信号量限流：拿不到许可直接快速失败
        if (!semaphore.tryAcquire()) {
            return false;
        }

        try {
            // 2. 防重：同一用户只允许一次
            // putIfAbsent 返回 null 表示「首次插入」（新用户，应放行）；
            // 返回非 null 表示「已存在」（重复用户，应拒绝）。原判断写反，导致首次请求全被挡掉。
            if (buyers.putIfAbsent(userId, Boolean.TRUE) != null) {
                return false;
            }

            // 3. CAS扣库存：一步完成“校验 > 0 + 扣减”
            while (true) {
                int cur = counter.get();
                if (cur <= 0) { // 库存为 0 时也必须拒绝，否则会把库存扣成负数（超卖）
                    buyers.remove(userId); // 没抢到，释放占位
                    return false;
                }
                if (counter.compareAndSet(cur, cur - 1)) {
                    return true;
                }
            }
        } finally {
            semaphore.release();
        }
    }
}
