package test.law.seckill;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;

@Slf4j
@SpringBootTest(classes = SeckillTest.class)
public class SeckillTest {

    @Test
    void SeckillTest() throws ExecutionException, InterruptedException {
        int initialStock = 100;
        int maxConcurrent = 200;
        int requestCount = 10_000;

        SeckillService service = new SeckillService(initialStock, maxConcurrent);

        CountDownLatch startGate = new CountDownLatch(1);   // 统一放行，制造瞬时洪峰
        CountDownLatch doneLatch = new CountDownLatch(requestCount);
        // callerPool 多线程并发写入，普通 ArrayList 非线程安全，会丢元素导致成功数统计失真
        List<Future<Boolean>> futures = Collections.synchronizedList(new ArrayList<>(requestCount));

        ExecutorService callerPool = Executors.newFixedThreadPool(500);
        for (int i = 0; i < requestCount; i++) {
            final long userId = i + 1L;   // 模拟不同用户
            callerPool.submit(() -> {
                try {
                    startGate.await();
                    futures.add(service.submit(userId));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        long begin = System.currentTimeMillis();
        startGate.countDown();               // 放行所有请求
        doneLatch.await();                   // 等所有提交完成
        callerPool.shutdown();

        int success = 0;
        for (Future<Boolean> f : futures) {
            if (Boolean.TRUE.equals(f.get())) success++;
        }
        long cost = System.currentTimeMillis() - begin;

        log.info("请求={} 成功={} 剩余库存={} 耗时={}ms", requestCount, success, service.remainingCounter(), cost);
        log.info("是否超卖: {}", (success > initialStock ? "是（异常）" : "否"));

        service.shutdown();
    }
}
