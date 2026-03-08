package io.github.moshui.minimq.common;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 拉取结果
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PullResult {

    /**
     * 拉取状态
     */
    private PullStatus pullStatus;

    /**
     * 下一次拉取的偏移量
     */
    private long nextBeginOffset;

    /**
     * 最小偏移量
     */
    private long minOffset;

    /**
     * 最大偏移量
     */
    private long maxOffset;

    /**
     * 消息列表
     */
    private List<MessageExt> messageExtList;

    public enum PullStatus {
        FOUND,           // 找到消息
        NO_NEW_MSG,      // 没有新消息
        NO_MATCHED_MSG,  // 没有匹配的消息
        OFFSET_ILLEGAL   // 偏移量非法
    }
}
