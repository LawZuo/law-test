package test.law.task;

import lombok.Getter;

import java.util.Objects;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;

/**
 * 定义延迟订单任务
 */
public class OrderDelayTask<T> implements Delayed {

    @Getter
    private final T payload;
    private final long expireTimeMillis;

    public OrderDelayTask(T payload, long delay, TimeUnit unit) {
        this.payload = payload;
        this.expireTimeMillis = System.currentTimeMillis() + unit.toMillis(delay);
    }

    /**
     * 剩余延迟时间：<= 0 时表示已到期，可被 take() 取出
     */
    @Override
    public long getDelay(TimeUnit unit) {
        long remaining = expireTimeMillis - System.currentTimeMillis();
        return unit.convert(remaining, TimeUnit.MILLISECONDS);
    }

    /**
     * 优先队列排队规则：越早过期的排在队头
     */
    @Override
    public int compareTo(Delayed o) {
        if (o == this) return 0;
        // 同类型直接比较底层差值，避免两次调用 nanoTime() 产生微小误差
        if (o instanceof OrderDelayTask<?> task) {
            long diff = this.expireTimeMillis - task.expireTimeMillis;
            return (diff < 0) ? -1 : (diff > 0) ? 1 : 0;
        }
        long diff = this.getDelay(TimeUnit.MILLISECONDS) - o.getDelay(TimeUnit.MILLISECONDS);
        return Long.compare(diff, 0);
    }

    // 重写 equals 和 hashCode，方便用户提前支付时按 payload 从队列中移除
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof OrderDelayTask task)) return false;
        return Objects.equals(payload, task.payload);
    }

    @Override
    public int hashCode() {
        return Objects.hash(payload);
    }
}
