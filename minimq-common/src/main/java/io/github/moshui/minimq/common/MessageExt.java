package io.github.moshui.minimq.common;

import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * 扩展消息（包含 Broker 信息）
 */
@Data
@EqualsAndHashCode(callSuper = true)
public class MessageExt extends Message {

    private static final long serialVersionUID = 1L;

    /**
     * Broker 名称
     */
    private String brokerName;

    /**
     * 队列 ID
     */
    private int queueId;

    /**
     * 队列偏移量
     */
    private long queueOffset;

    /**
     * 提交日志偏移量
     */
    private long commitLogOffset;

    /**
     * 消息大小
     */
    private int size;

    /**
     * 存储时间戳
     */
    private long storeTimestamp;

    /**
     * 出生时间戳（Producer 发送时）
     */
    private long bornTimestamp;

    /**
     * Broker 地址
     */
    private String brokerAddr;
}
