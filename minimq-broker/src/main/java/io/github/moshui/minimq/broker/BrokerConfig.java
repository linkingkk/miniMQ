package io.github.moshui.minimq.broker;

import lombok.Data;

/**
 * Broker 配置
 */
@Data
public class BrokerConfig {

    /**
     * Broker 名称
     */
    private String brokerName = "DefaultBroker";

    /**
     * 集群名称
     */
    private String clusterName = "DefaultCluster";

    /**
     * 监听端口
     */
    private int port = 9876;

    /**
     * Nacos 服务器地址
     */
    private String nacosServerAddr = "localhost:8848";

    /**
     * 存储根目录
     */
    private String storePathRootDir = System.getProperty("user.home") + "/minimq/store";

    /**
     * CommitLog 目录
     */
    private String storePathCommitLog = System.getProperty("user.home") + "/minimq/store/commitlog";

    /**
     * ConsumeQueue 目录
     */
    private String storePathConsumeQueue = System.getProperty("user.home") + "/minimq/store/consumequeue";

    /**
     * 每个队列的最大消息数
     */
    private int maxMessageNumsPerQueue = 100000;

    /**
     * 刷新间隔（毫秒）
     */
    private int flushInterval = 1000;
}
