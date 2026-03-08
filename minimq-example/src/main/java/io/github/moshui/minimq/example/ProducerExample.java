package io.github.moshui.minimq.example;

import io.github.moshui.minimq.client.Producer;
import io.github.moshui.minimq.client.SendResult;
import io.github.moshui.minimq.common.Message;

/**
 * 生产者示例
 */
public class ProducerExample {

    public static void main(String[] args) throws Exception {
        // 创建生产者
        Producer producer = new Producer("ProducerGroup1", "localhost:8848");
        producer.start();

        // 发送消息
        for (int i = 0; i < 10; i++) {
            Message msg = new Message("TestTopic", "Hello miniMQ! Message: " + i);
            SendResult result = producer.send(msg);
            System.out.println("Send result: " + result.isSuccess() + 
                    ", messageId: " + result.getMessageId());
            Thread.sleep(100);
        }

        // 关闭
        producer.shutdown();
    }
}
