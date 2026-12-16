package test.law.seckill;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class SeckillMain {
    public static void main(String[] args) throws Exception {
        // 初始化：商品1，库存100
        StockCache stockCache = new StockCache();
        stockCache.initStock(1L, 100);

        // 去重记录 TTL = 5 秒（模拟秒杀窗口）
        UserDedupCache dedupCache = new UserDedupCache(5_000);

        SeckillService seckillService = new SeckillService(stockCache, dedupCache);
        seckillService.openSeckill();

        // 场景：200 个用户，每人并发发 5 个请求（模拟重复点击/多端）
        int userCount = 200;
        int reqPerUser = 5;
        int totalReq = userCount * reqPerUser;

        CountDownLatch startLatch = new CountDownLatch(1);   // 统一发令
        CountDownLatch endLatch = new CountDownLatch(totalReq);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);

        ExecutorService userPool = Executors.newFixedThreadPool(300);

        for (int i = 0; i < userCount; i++) {
            final long userId = i + 1;
            for (int r = 0; r < reqPerUser; r++) {
                userPool.execute(() -> {
                    try {
                        startLatch.await(); // 等待统一开抢
                        String orderNo = seckillService.seckill(1L, userId);
                        if (orderNo != null) {
                            successCount.incrementAndGet();
                        } else {
                            failCount.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        endLatch.countDown();
                    }
                });
            }
        }

        log.info("====== 秒杀开始 ======");
        long start = System.currentTimeMillis();
        startLatch.countDown(); // 发令
        endLatch.await();       // 等待所有用户完成
        long cost = System.currentTimeMillis() - start;

        // 等待异步下单完成
        Thread.sleep(2000);

        log.info("====== 秒杀结束 ======");
        log.info("耗时：{} ms", cost);
        log.info("成功抢到订单数：{}", successCount.get());
        log.info("失败用户数：{}", failCount.get());
        log.info("去重拦截数：{}", dedupCache.getBlockedCount());
        log.info("剩余库存：{}", stockCache.getStock(1L));
        log.info("已售数量：{}", stockCache.getSold(1L));

        userPool.shutdown();
        seckillService.shutdown();
    }
}
