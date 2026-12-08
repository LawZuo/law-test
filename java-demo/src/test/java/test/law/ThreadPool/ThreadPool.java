package test.law.ThreadPool;

import lombok.extern.slf4j.Slf4j;

import java.util.HashSet;
import java.util.concurrent.TimeUnit;

/**
 * 自定义线程池
 */
@Slf4j
public class ThreadPool {

    // 任务队列
    private BlockingQueue<Runnable> taskQueue;

    // 线程集合
    private HashSet<Worker> workers = new HashSet<>();

    // 核心线程数
    private int coreSize;

    // 获取任务时的超时时间
    private long timeout;

    // 时间单位
    private TimeUnit timeUnit;

    private RejectPolicy<Runnable> rejectPolicy;

    // 执行任务
    public void execute(Runnable task) {
        // 当任务数没有超过coreSize时，直接交给worker对象执行;
        // 如果任务数超过coreSize，加入任务队列暂存;

        synchronized (workers) {
            if (workers.size() < coreSize) {
                Worker worker = new Worker(task);
                log.info("Creating worker {} for task {}", worker, task);
                workers.add(worker);
                worker.start();
            } else {
                // 死等

                taskQueue.tryPut(rejectPolicy, task);
            }
        }
    }

    public ThreadPool(
            int coreSize,
            long timeout,
            TimeUnit timeUnit,
            int queueCapacity,
            RejectPolicy<Runnable> rejectPolicy
    ) {
        this.coreSize = coreSize;
        this.timeout = timeout;
        this.timeUnit = timeUnit;
        this.taskQueue = new BlockingQueue<>(queueCapacity);
        this.rejectPolicy = rejectPolicy;
    }


    class Worker extends Thread {

        private Runnable task;

        public Worker(
                Runnable task
        ) {
            this.task = task;
        }

        @Override
        public void run() {
            //  执行任务
            // 1. 当task不为空，执行任务
            // 2. 当task执行完毕，再接着从任务队列获取任务执行
            while (
                    task != null ||
                            (task = taskQueue.poll(timeout, timeUnit)) != null
            ) {
                try {
                    log.info("正在执行 {} ...", task);
                    task.run();
                } catch (Exception e) {
                    e.printStackTrace();
                }  finally {
                    task = null;
                }
            }
            synchronized (workers) {
                log.info("worker 被移除, {}", this);
                workers.remove(this);
            }
        }
    }
}
