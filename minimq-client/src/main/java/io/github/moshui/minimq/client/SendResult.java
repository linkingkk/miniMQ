package io.github.moshui.minimq.client;

import lombok.Data;

/**
 * 发送结果
 */
@Data
public class SendResult {

    private boolean success;
    private String messageId;
    private String remark;
}
