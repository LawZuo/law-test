package test.law.task;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * 订单超时管理器
 * （入队、提前移除、线程池消费）
 */
@Slf4j
public class OrderTimeoutManager {

    private final TimeUnit timeUnit = TimeUnit.SECONDS;

    private final Consumer<String> onCancelFallback;

    // 延迟阻塞队列
    private final DelayQueue<OrderDelayTask<String>> delayQueue = new DelayQueue<>();

    // 1个调度拉取线程
    private final ExecutorService PollerThread =  Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r);
        t.setDaemon(true);
        return t;
    });

    // 业务处理线程池
    private final ExecutorService workerPool = new ThreadPoolExecutor(
            4,
            8,
            60L,
            timeUnit,
            new LinkedBlockingQueue<>(1000),
            new ThreadPoolExecutor.CallerRunsPolicy()
    );

    private volatile boolean running = true;

    public OrderTimeoutManager(Consumer<String> onCancelFallback) {
        this.onCancelFallback = onCancelFallback;
        startConsumer();
    }

    /**
     * 下单后注册超时任务
     */
    public void addOrder(String orderId, long timeout) {
        delayQueue.put(new OrderDelayTask(orderId, timeout, timeUnit));
        log.info("[下单] 订单 {} 加入超时队列，{} {} 后未支付的订单将取消", orderId, timeout, timeUnit);
    }

    /**
     * 用户支付成功 / 主动取消时，移除延迟任务
     */
    public boolean removeOrder(String orderId) {
        // 利用重写的 equals 直接移除
        return delayQueue.remove(new OrderDelayTask(orderId, 0, timeUnit));
    }

    /**
     * 后台持续消费到期订单
     */
    private void startConsumer() {
        PollerThread.execute(() -> {
            while (running && !Thread.currentThread().isInterrupted()) {
                try {
                    // task() 会阻塞直到对头订单服务到期
                    OrderDelayTask task = delayQueue.take();
                    workerPool.execute(() -> cancelOrder((String) task.getPayload()));
                } catch (Exception e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
    }

    /**
     * 执行关闭逻辑
     */
    private void cancelOrder(String orderId) {
        // 实际生产中使用数据库条件更新保证并发安全（CAS 思想）：
        // UPDATE orders SET status = 'CANCELLED' WHERE order_id = ? AND status = 'UNPAID'
        this.onCancelFallback.accept(orderId);
        log.info("[超时关单] 订单 {} 已超时自动取消，释放库存！", orderId);
    }

    /**
     * 停机
     */
    public void shutdown() {
        running = false;
        PollerThread.shutdownNow();
        workerPool.shutdown();
    }
}
