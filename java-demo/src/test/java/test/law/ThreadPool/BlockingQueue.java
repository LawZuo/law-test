package test.law.ThreadPool;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 自定义任务队列
 */
@Slf4j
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

    // 带超时的阻塞获取
    public T poll(long timeout, TimeUnit unit) {
        lock.lock();

        try {
            // 将timeout统一转为纳秒
            long nanos = unit.toNanos(timeout);

            while (queue.isEmpty()) {
                try {
                    // 返回是剩余时间
                    if (nanos <= 0) return null;
                    nanos = fullWaitSet.awaitNanos(nanos);
                }  catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
            T t = queue.removeFirst();
            fullWaitSet.signal();
            return t;
        } finally {
            lock.unlock();
        }
    }

    // 阻塞获取
    public T task() {
        lock.lock();

        try {
            while (queue.isEmpty()) {
                try {
                    emptyWaitSet.await();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }

            T t = queue.removeFirst();
            fullWaitSet.signal();
            return t;
        }  finally {
            lock.unlock();
        }
    }

    // 阻塞添加
    public void put(T task) {
        lock.lock();
        try {
            while (queue.size() == capacity) {
                try {
                    fullWaitSet.await();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
            queue.addLast(task);
            emptyWaitSet.signal();
        }  finally {
            lock.unlock();
        }
    }

    // 带超时时间阻塞添加
    public boolean offer(T task, long timeout, TimeUnit timeUnit) {
        lock.lock();

        try {
            long nanos = timeUnit.toNanos(timeout);
            while (queue.size() == capacity) {
                try {
                    if (nanos <= 0) return false;
                    log.info("等待加入任务队列 {} ...", task);
                    nanos = fullWaitSet.awaitNanos(nanos);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            log.info("加入任务队列 {}", task);
            queue.addLast(task);
            emptyWaitSet.signal();
            return true;
        }  finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    public void tryPut(RejectPolicy<T> rejectPolicy, T task) {
        lock.lock();

        try {
            // 判断队列是否满了
            if (queue.size() == capacity) {
                rejectPolicy.reject(this, task);
            } else {
                log.info("加入任务队列 {}", task);
                queue.addLast(task);
                emptyWaitSet.signal();
            }
        } finally {
            lock.unlock();
        }
    }

}
