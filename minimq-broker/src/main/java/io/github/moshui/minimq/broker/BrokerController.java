package io.github.moshui.minimq.broker;

import io.github.moshui.minimq.common.BrokerInfo;
import io.github.moshui.minimq.common.NacosUtil;
import io.github.moshui.minimq.common.Protocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Broker 控制器
 */
public class BrokerController {

    private static final Logger log = LoggerFactory.getLogger(BrokerController.class);

    private final BrokerConfig brokerConfig;
    private final MessageStore messageStore;
    private final NettyServer nettyServer;
    private final AtomicLong brokerId;

    public BrokerController() {
        this.brokerConfig = new BrokerConfig();
        this.messageStore = new MessageStore(brokerConfig);
        this.nettyServer = new NettyServer(this);
        this.brokerId = new AtomicLong(System.currentTimeMillis() % 1000);
    }

    public void initialize() throws Exception {
        // 初始化消息存储
        messageStore.initialize();

        // 初始化 Nacos
        NacosUtil.init(brokerConfig.getNacosServerAddr());

        // 注册到 Nacos
        registerToNacos();
    }

    public void start() throws Exception {
        // 启动 Netty 服务器
        nettyServer.start(brokerConfig.getPort());
        log.info("Broker started on port {}", brokerConfig.getPort());
    }

    public void shutdown() {
        try {
            // 从 Nacos 注销
            deregisterFromNacos();

            // 关闭 Netty
            nettyServer.shutdown();

            // 关闭存储
            messageStore.shutdown();

            // 关闭 Nacos
            NacosUtil.shutdown();
        } catch (Exception e) {
            log.error("Error during shutdown", e);
        }
    }

    private void registerToNacos() throws Exception {
        String ip = InetAddress.getLocalHost().getHostAddress();
        int port = brokerConfig.getPort();
        String serviceName = "MiniMQService";

        BrokerInfo brokerInfo = BrokerInfo.builder()
                .brokerName(brokerConfig.getBrokerName())
                .brokerId(brokerId.get())
                .address(ip)
                .port(port)
                .master(true)
                .clusterName(brokerConfig.getClusterName())
                .build();

        // 使用 Nacos 注册，将 Broker 信息放入 metadata
        com.alibaba.nacos.api.naming.pojo.Instance instance = new com.alibaba.nacos.api.naming.pojo.Instance();
        instance.setIp(ip);
        instance.setPort(port);
        instance.setServiceName(serviceName);
        instance.addMetadata("brokerInfo", brokerInfo.getBrokerName() + "|" + 
                brokerInfo.getBrokerId() + "|" + brokerInfo.isMaster());

        NacosUtil.registerService(serviceName, ip, port, brokerConfig.getClusterName());
        log.info("Broker registered to Nacos: {}", brokerInfo);
    }

    private void deregisterFromNacos() {
        try {
            String ip = InetAddress.getLocalHost().getHostAddress();
            int port = brokerConfig.getPort();
            NacosUtil.deregisterService("MiniMQService", ip, port);
        } catch (Exception e) {
            log.error("Failed to deregister from Nacos", e);
        }
    }

    public BrokerConfig getBrokerConfig() {
        return brokerConfig;
    }

    public MessageStore getMessageStore() {
        return messageStore;
    }
}
