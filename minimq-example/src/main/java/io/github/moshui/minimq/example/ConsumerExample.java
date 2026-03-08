package io.github.moshui.minimq.example;

import io.github.moshui.minimq.client.PushConsumer;
import io.github.moshui.minimq.common.ConsumerMode;
import io.github.moshui.minimq.common.MessageExt;
import io.github.moshui.minimq.common.MessageListener;

import java.util.List;

/**
 * 消费者示例
 */
public class ConsumerExample {

    public static void main(String[] args) throws Exception {
        // 创建消费者（集群模式）
        PushConsumer consumer = new PushConsumer("ConsumerGroup1", "localhost:8848", ConsumerMode.CLUSTER);

        // 订阅 Topic
        consumer.subscribe("TestTopic", new MessageListener() {
            @Override
            public ConsumeResult consume(List<MessageExt> msgs) {
                for (MessageExt msg : msgs) {
                    System.out.println("Received: " + msg.getBodyStr() + 
                            ", offset: " + msg.getQueueOffset());
                }
                return ConsumeResult.SUCCESS;
            }
        });

        // 启动
        consumer.start();

        // 运行一段时间
        Thread.sleep(60000);

        // 关闭
        consumer.shutdown();
    }
}
