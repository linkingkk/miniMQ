package io.github.moshui.minimq.common;

/**
 * 消费模式
 */
public enum ConsumerMode {
    
    /**
     * 集群消费：消息只会被一个消费者消费
     */
    CLUSTER,
    
    /**
     * 广播消费：消息会被所有消费者消费
     */
    BROADCAST
}
