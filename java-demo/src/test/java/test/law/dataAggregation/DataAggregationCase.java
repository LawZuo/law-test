package test.law.dataAggregation;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 多任务数据汇总
 * 场景：首页数据常需聚合订单、商品、物流等多个下游接口
 */
@Slf4j
@SpringBootTest(classes = DataAggregationCase.class)
public class DataAggregationCase {

    /**
     * 使用CountDownLatch实现
     * 利用 CountDownLatch 可以让主线程等待所有并行查询任务完成后统一返回，显著降低总耗时
     * 短板：不能获取到任务处理结果
     */
    @Test
    void testCDL() {
        try {
            // 模拟汇总3个维度的数据
            int taskCount = 3;
            CountDownLatch downLatch = new CountDownLatch(taskCount);
            ExecutorService pool = Executors.newFixedThreadPool(taskCount);

            // 模拟3个数据请求
            for (int i = 0; i < taskCount; i++) {
                final int taskId = i;
                pool.execute(() -> {
                    try {
                        Thread.sleep( 1000); // 调用接口开销
                        log.info("资源{}获取完成", taskId);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        downLatch.countDown();
                    }
                });
            }

            log.info("主线程等待所有任务完成...");
            downLatch.await(); // 阻塞直至计数归零
            log.info("所有任务已完成...");
            pool.shutdown();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * CompletableFuture
     *
     * Q1: 超时与降级
     * latch.await(timeout) 返回 false 时不能直接抛异常，应该返回已拿到的部分数据 + 降级占位。
     * 配合 Future.cancel 或 CompletableFuture.orTimeout。
     *
     * Q2: 线程池隔离
     * 首页聚合接口调用多个下游，如果共用一个线程池，某个慢下游会拖垮整个池。
     * 按下游或按业务维度做线程池隔离，并设置合理的队列长度和拒绝策略。
     *
     * 解决方案：
     * CompletableFuture.allOf(...) 配合 exceptionally/handle 实现"全部完成 + 各自降级 + 整体超时"。
     */
    @Test
    void testCF() throws Exception {
        // 任务数量固定为 3，对应产品、订单、钱包三个下游
        int taskCount = 3;
        // 显式创建线程池，避免使用 ForkJoinPool.commonPool（线程数少，IO 阻塞会拖垮）
        ExecutorService pool = Executors.newFixedThreadPool(taskCount);

        try {
            // 记录起始时间，用于后续计算并行聚合总耗时
            long start = System.currentTimeMillis();
            // 提交产品查询任务：模拟耗时 2000ms，超时 4000ms，超时/异常时降级为空对象
            CompletableFuture<HomeData> product = taskEvent(
                    pool,
                    () -> getHomeData("产品", 2000),
                    HomeData.empty(),
                    4000
            );
            // 提交订单查询任务：模拟耗时 5500ms（小于超时，保证正常完成）
            CompletableFuture<HomeData> order = taskEvent(
                    pool,
                    () -> getHomeData("订单", 5000),
                    HomeData.empty(),
                    6000
            );
            // 提交钱包查询任务：模拟耗时 4000ms
            CompletableFuture<HomeData> wallet = taskEvent(
                    pool,
                    () -> getHomeData("钱包", 3000),
                    HomeData.empty(),
                    4000
            );

            // 等待三个任务全部完成，再把结果汇总成 TotalData
            // allOf 只保证完成，不提供结果，所以用 join 逐个取出（此时已完成，join 立即返回）
            TotalData res = CompletableFuture.allOf(product, order, wallet)
                    .thenApply(v -> new TotalData(product.join(), order.join(), wallet.join()))
                    .join();

            // 计算并行聚合的实际耗时
            long cost = System.currentTimeMillis() - start;
            log.info("总耗时: {}ms, Product: {}, Order: {}, Wallet: {}",
                    cost, res.product.getTask(), res.order.getTask(), res.wallet.getTask());

            // 断言并行耗时远小于串行总和（2000+5000+3000=10000ms），验证并行聚合生效
            assertTrue(cost < 5500);
            // 断言三个任务都正常返回，没有被降级为空对象
            assertEquals("获取产品数据", res.getProduct().getTask());
            assertEquals("获取订单数据", res.getOrder().getTask());
            assertEquals("获取钱包数据", res.getWallet().getTask());
        } finally {
            // 关闭线程池，避免测试结束后线程仍存活导致资源泄漏
            pool.shutdown();
            // 等待线程池中的任务终止，最多等 5 秒
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    // 汇总对象：持有三个下游的返回数据
    @Data
    @AllArgsConstructor
    static class TotalData {
        private HomeData product;
        private HomeData order;
        private HomeData wallet;
    }

    // 下游返回数据的简化模型
    @Data
    static class HomeData {
        private String task;

        // 降级时返回的空对象
        static HomeData empty() {
            return new HomeData();
        }
    }

    /**
     * 统一封装异步任务：并行执行 + 超时降级 + 异常降级
     *
     * @param pool        执行任务的线程池
     * @param dataFetcher 实际的下游调用逻辑（函数式接口，用 Lambda 传入）
     * @param fallback    超时或异常时的降级返回值
     * @param timeoutMs   单个任务的超时时间（毫秒）
     */
    private CompletableFuture<HomeData> taskEvent(
            ExecutorService pool,
            DataFetcher<HomeData> dataFetcher,
            HomeData fallback,
            long timeoutMs
    ) {
        return CompletableFuture
                // 异步提交任务到指定线程池
                .supplyAsync(dataFetcher::fetch, pool)
                // 超时未完成时，用降级值完成 Future，不抛异常
                .completeOnTimeout(fallback, timeoutMs, TimeUnit.MILLISECONDS)
                // 任务抛异常时，同样用降级值兜底
                .exceptionally(e -> fallback);
    }

    /**
     * 模拟下游查询：休眠指定毫秒后返回数据
     * @param d           下游名称，用于拼接返回内容
     * @param executeTime 模拟的执行耗时（毫秒）
     */
    private HomeData getHomeData(String d, long executeTime) {
        try {
            // 模拟下游接口耗时
            Thread.sleep(executeTime);
            // 获取数据
            HomeData h = new HomeData();
            h.setTask("获取" + d + "数据");
            return h;
        } catch (InterruptedException e) {
            // 恢复中断标志，让上层能感知线程被中断
            Thread.currentThread().interrupt();
            // 中断时返回空对象，走降级
            return HomeData.empty();
        }
    }

    // 函数式接口：把"调用哪个下游"抽象成可传递的行为
    @FunctionalInterface
    interface DataFetcher<T> {
        T fetch();
    }
}
