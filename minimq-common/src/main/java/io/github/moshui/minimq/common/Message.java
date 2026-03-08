package io.github.moshui.minimq.common;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 消息体
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Message implements Serializable {
    
    private static final long serialVersionUID = 1L;

    /**
     * 消息 ID（由 Broker 生成）
     */
    private String messageId;

    /**
     * Topic
     */
    private String topic;

    /**
     * 消息体
     */
    private byte[] body;

    /**
     * 用户属性
     */
    private Map<String, String> properties = new HashMap<>();

    /**
     * 存储偏移量（由 Broker 设置）
     */
    private long queueOffset;

    /**
     * 存储时间戳（由 Broker 设置）
     */
    private long storeTimestamp;

    public Message(String topic, byte[] body) {
        this.topic = topic;
        this.body = body;
    }

    public Message(String topic, String body) {
        this.topic = topic;
        this.body = body != null ? body.getBytes(java.nio.charset.StandardCharsets.UTF_8) : null;
    }

    public String getBodyStr() {
        return body != null ? new String(body, java.nio.charset.StandardCharsets.UTF_8) : null;
    }
}
