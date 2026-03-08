package io.github.moshui.minimq.client;

import io.github.moshui.minimq.common.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * 推送消费者
 */
public class PushConsumer {

    private static final Logger log = LoggerFactory.getLogger(PushConsumer.class);

    private final String groupName;
    private final String nacosServerAddr;
    private final ConsumerMode consumerMode;
    private final Map<String, MessageListener> topicListeners = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private PullConsumer pullConsumer;
    private volatile boolean running = false;

    public PushConsumer(String groupName, String nacosServerAddr, ConsumerMode consumerMode) {
        this.groupName = groupName;
        this.nacosServerAddr = nacosServerAddr;
        this.consumerMode = consumerMode;
    }

    public void subscribe(String topic, MessageListener listener) {
        topicListeners.put(topic, listener);
        log.info("Subscribed to topic: {}", topic);
    }

    public void start() throws Exception {
        pullConsumer = new PullConsumer(groupName, nacosServerAddr, consumerMode);
        pullConsumer.start();
        running = true;

        // 定时拉取消息
        for (String topic : topicListeners.keySet()) {
            scheduler.scheduleAtFixedRate(() -> {
                try {
                    pullAndConsume(topic);
                } catch (Exception e) {
                    log.error("Error pulling message for topic: {}", topic, e);
                }
            }, 0, 100, TimeUnit.MILLISECONDS);
        }

        log.info("PushConsumer started");
    }

    private void pullAndConsume(String topic) throws Exception {
        PullResult pullResult = pullConsumer.pull(topic, 32);

        if (pullResult.getPullStatus() == PullResult.PullStatus.FOUND && 
            pullResult.getMessageExtList() != null && 
            !pullResult.getMessageExtList().isEmpty()) {

            List<MessageExt> messages = pullResult.getMessageExtList();
            MessageListener listener = topicListeners.get(topic);

            if (listener != null) {
                try {
                    MessageListener.ConsumeResult result = listener.consume(messages);
                    if (result == MessageListener.ConsumeResult.SUCCESS) {
                        pullConsumer.updateOffset(topic, pullResult.getNextBeginOffset());
                    }
                } catch (Exception e) {
                    log.error("Error consuming message", e);
                }
            }
        }
    }

    public void shutdown() {
        running = false;
        scheduler.shutdown();
        if (pullConsumer != null) {
            pullConsumer.shutdown();
        }
        log.info("PushConsumer shutdown");
    }
}
