package io.github.moshui.minimq.broker;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 追加消息结果
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class AppendMessageResult {

    /**
     * 写入位置
     */
    private long wroteOffset;

    /**
     * 写入大小
     */
    private int wroteSize;

    /**
     * 队列偏移量
     */
    private long queueOffset;
}
