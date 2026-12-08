package test.law.ThreadPool;

/**
 * 拒绝策略
 */
@FunctionalInterface // 有且仅有一个抽象方法的接口
public interface RejectPolicy<T> {

    void reject(BlockingQueue<T> queue, T task);
}
