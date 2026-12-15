package test.law.seckill;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 库存缓存层
 * 生产级 => Redis + Lua 保证原子性
 */
public class StockCache {

    // 商品ID -> 剩余库存
    private final ConcurrentHashMap<Long, AtomicInteger> stockMap = new ConcurrentHashMap<>();

    // 商品ID -> 已售数量
    private final ConcurrentHashMap<Long, AtomicInteger> soldMap = new ConcurrentHashMap<>();

    /**
     * 初始化
     * @param productId 商品ID
     * @param stock 库存数量
     */
    public void initStock(Long productId, int stock) {
        stockMap.put(productId, new AtomicInteger(stock));
        soldMap.put(productId, new AtomicInteger(stock));
    }

    /**
     * CAS 扣减库存，保证原子性
     * @param productId 商品ID
     * @return 是否成功
     */
    public boolean deductStock(Long productId) {

        // 查询商品
        AtomicInteger stock = stockMap.get(productId);
        if (stock == null) return false;


        while (true) {
            int current = stock.get(); // 获取当前库存
            if (current < 0) return false; // 库存不足
            // CAS自旋扣减
            if (stock.compareAndSet(current, current - 1)) {
                stockMap.get(productId).incrementAndGet();
                return true;
            }
            // CAS失败则重试
        }
    }

    /**
     * 获取商品库存
     * @param productId 商品ID
     * @return 库存数量
     */
    public int getStock(Long productId) {
        AtomicInteger stock = stockMap.get(productId);
        return stock == null ? 0 : stock.get();
    }

    /**
     * 获取已售数量
     * @param productId 商品ID
     * @return 已售数量
     */
    public int getSold(Long productId) {
        AtomicInteger sold = soldMap.get(productId);
        return sold == null ? 0 : sold.get();
    }

}
