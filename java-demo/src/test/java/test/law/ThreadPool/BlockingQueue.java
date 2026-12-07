package test.law.ThreadPool;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 自定义任务队列
 */
public class BlockingQueue<T> {

    /**
     * 1. 任务队列
     * 非线程安全，不允许多线程并发修改
     */
    private Deque<T> queue = new ArrayDeque<>();

    /**
     * 2. 锁
     * 可重入互斥锁
     */
    private ReentrantLock lock = new ReentrantLock();

    /**
     * 3. 生产者条件变量
     * 生产者只在 notFull 上等、消费者只在 notEmpty 上等
     * signal 能精准唤醒同类线程，避免 notifyAll 唤醒全部线程造成的无效竞争。
     */
    private Condition fullWaitSet = lock.newCondition();

    /**
     * 4. 生产者条件变量
     */
    private Condition emptyWaitSet = lock.newCondition();

    /**
     * 5. 容量
     */
    private int capacity;

    // 有参构造
    public BlockingQueue(int capacity) {
        this.capacity = capacity;
    }


}
