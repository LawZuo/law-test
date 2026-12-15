package test.law.seckill;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class SeckillMain {
    public static void main(String[] args) throws Exception {
        // 初始化：商品1，库存100
        StockCache stockCache = new StockCache();
        stockCache.initStock(1L, 100);

        SeckillService seckillService = new SeckillService(stockCache);
        seckillService.openSeckill();

        // 模拟 1000 个用户并发秒杀
        int userCount = 1000;
        CountDownLatch startLatch = new CountDownLatch(1);   // 统一发令
        CountDownLatch endLatch = new CountDownLatch(userCount);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);

        ExecutorService userPool = Executors.newFixedThreadPool(200);

        for (int i = 0; i < userCount; i++) {
            final long userId = i + 1;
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

        System.out.println("====== 秒杀开始 ======");
        long start = System.currentTimeMillis();
        startLatch.countDown(); // 发令
        endLatch.await();       // 等待所有用户完成
        long cost = System.currentTimeMillis() - start;

        // 等待异步下单完成
        Thread.sleep(2000);

        System.out.println("====== 秒杀结束 ======");
        System.out.println("耗时：" + cost + " ms");
        System.out.println("成功抢到订单数：" + successCount.get());
        System.out.println("失败用户数：" + failCount.get());
        System.out.println("剩余库存：" + stockCache.getStock(1L));
        System.out.println("已售数量：" + stockCache.getSold(1L));

        userPool.shutdown();
        seckillService.shutdown();
    }
}
