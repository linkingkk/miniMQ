package io.github.moshui.minimq.broker;

import lombok.Data;

/**
 * 消息存储结果
 */
@Data
public class PutMessageResult {

    private boolean success;
    private String remark;
    private AppendMessageResult appendMessageResult;

    public PutMessageResult() {
    }

    public PutMessageResult(boolean success, String remark) {
        this.success = success;
        this.remark = remark;
    }
}
