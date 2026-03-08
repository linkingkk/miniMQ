package io.github.moshui.minimq.common;

import lombok.Data;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 远程命令（网络传输协议）
 */
@Data
public class RemotingCommand implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 请求类型
     */
    private short type;

    /**
     * 语言代码
     */
    private byte language = 0;

    /**
     * 版本
     */
    private byte version = Protocol.VERSION;

    /**
     * 不透明标识（用于请求 - 响应匹配）
     */
    private int opaque;

    /**
     * 标志位
     */
    private int flag;

    /**
     * 备注
     */
    private String remark;

    /**
     * 扩展字段
     */
    private Map<String, String> extFields = new HashMap<>();

    /**
     * 消息体
     */
    private byte[] body;

    public RemotingCommand() {
    }

    public RemotingCommand(short type) {
        this.type = type;
    }

    public static RemotingCommand createRequest(short type, byte[] body) {
        RemotingCommand cmd = new RemotingCommand(type);
        cmd.body = body;
        return cmd;
    }

    public static RemotingCommand createResponse(short type, String remark) {
        RemotingCommand cmd = new RemotingCommand(type);
        cmd.remark = remark;
        return cmd;
    }

    public boolean isResponse() {
        return (flag & 0x01) != 0;
    }

    public void markResponse() {
        this.flag |= 0x01;
    }
}
