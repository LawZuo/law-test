package test.law.ThreadPool;

import lombok.extern.slf4j.Slf4j;

import java.util.HashSet;
import java.util.concurrent.TimeUnit;

@Slf4j
public class Worker extends Thread {

    private Runnable task;
    private BlockingQueue<Runnable> taskQueue;
    private long timeout;
    private TimeUnit timeUnit;

    public Worker(
            Runnable task,
            BlockingQueue<Runnable> taskQueue,
            long timeout,
            TimeUnit unit,
            HashSet<Worker> workers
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
//        synchronized (workers) {
//
//        }
    }
}
