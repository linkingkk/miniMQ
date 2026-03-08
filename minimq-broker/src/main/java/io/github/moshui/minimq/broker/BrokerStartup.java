package io.github.moshui.minimq.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Broker 启动类
 */
public class BrokerStartup {

    private static final Logger log = LoggerFactory.getLogger(BrokerStartup.class);

    public static void main(String[] args) {
        log.info("Starting miniMQ Broker...");

        try {
            // 创建并启动 Broker
            BrokerController controller = new BrokerController();
            controller.initialize();
            controller.start();

            // 注册关闭钩子
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutting down miniMQ Broker...");
                controller.shutdown();
            }));

            log.info("miniMQ Broker started successfully");
        } catch (Exception e) {
            log.error("Failed to start miniMQ Broker", e);
            System.exit(1);
        }
    }
}
