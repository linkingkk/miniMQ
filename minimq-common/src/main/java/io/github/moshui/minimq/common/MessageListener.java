package io.github.moshui.minimq.common;

/**
 * 消息监听器（Push 消费模式）
 */
public interface MessageListener {

    /**
     * 消费消息
     * @param msgs 消息列表
     * @return 消费结果
     */
    ConsumeResult consume(java.util.List<MessageExt> msgs);

    enum ConsumeResult {
        SUCCESS,  // 消费成功
        REQUEUE   // 消费失败，重新入队
    }
}
