package test.law.ThreadPool;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.concurrent.TimeUnit;

/**
 * 线程池调试
 */
@Slf4j
@SpringBootTest(classes = ThreadPoolTest.class)
public class ThreadPoolTest {
    public static void main(String[] args) {

    }

    @Test
    void test() {
        ThreadPool threadPool = new ThreadPool(
                1, 1000, TimeUnit.MILLISECONDS, 1, ((queue, task) ->  {
            log.info("task: {}", task);
            task.run();
        })
        );

        for (int i = 0; i < 4; i++) {
            int j = i; threadPool.execute(() -> {
                try {
                    Thread.sleep(1000L);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
                log.info("j: {}", j);
            });
        }
    }
}
