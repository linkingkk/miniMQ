package io.github.moshui.minimq.common;

/**
 * 协议常量
 */
public class Protocol {

    /**
     * 魔法数字
     */
    public static final int MAGIC_CODE = 0x4D494E49; // "MINI"

    /**
     * 版本
     */
    public static final byte VERSION = 1;

    /**
     * 请求类型
     */
    public static class RequestType {
        public static final short SEND_MESSAGE = 1;
        public static final short PULL_MESSAGE = 2;
        public static final short ACK_MESSAGE = 3;
        public static final short HEART_BEAT = 4;
        public static final short GET_TOPIC_INFO = 5;
    }

    /**
     * 响应状态码
     */
    public static class ResponseCode {
        public static final short SUCCESS = 0;
        public static final short ERROR = 1;
        public static final short TOPIC_NOT_FOUND = 2;
        public static final short OFFSET_ILLEGAL = 3;
        public static final short NO_PERMISSION = 4;
    }

    /**
     * 默认端口
     */
    public static final int DEFAULT_PORT = 9876;

    /**
     * 默认超时时间（毫秒）
     */
    public static final int DEFAULT_TIMEOUT = 3000;
}
