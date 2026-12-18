package test.law.task;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.concurrent.TimeUnit;

/**
 * 定时任务
 * 场景：定期处理过期订单
 * <p>
 * 核心思路：
 * 1. 订单任务实现 Delayed 接口，按过期时间戳排序。
 * 2. 下单时放入 DelayQueue；用户提前支付时从队列 remove。
 * 3. 后台线程循环调用 queue.take()（未到期会自动挂起阻塞，到期瞬间唤醒执行取消逻辑）。
 */
@Slf4j
@SpringBootTest(classes = OrderTaskMain.class)
public class OrderTaskMain {

    @Test
    public void test() throws InterruptedException {
        OrderTimeoutManager manager = new OrderTimeoutManager(orderId -> {
            log.info("[回调触发] 订单超时自动关闭，释放库存，orderId = {}", orderId);
        });

        manager.addOrder("ORD_1001", 3);
        manager.addOrder("ORD_1002", 5);
        manager.addOrder("ORD_1003", 6);
        manager.addOrder("ORD_1004", 6);

        // 模拟 ORD_1001 在 1 秒后完成支付
        TimeUnit.SECONDS.sleep(1);
        if (manager.removeOrder("ORD_1001")) {
            log.info("[支付成功] 订单 ORD_1001 已支付，移出超时队列");
        }

        // 等待观察 ORD_1002 超时取消
        TimeUnit.SECONDS.sleep(5);
        manager.shutdown();
    }
}
