package io.github.moshui.minimq.common;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * Nacos 工具类（服务发现）
 */
public class NacosUtil {

    private static final Logger log = LoggerFactory.getLogger(NacosUtil.class);

    private static NamingService namingService;

    /**
     * 初始化 Nacos
     */
    public static void init(String serverAddr) throws NacosException {
        Properties properties = new Properties();
        properties.setProperty("serverAddr", serverAddr);
        namingService = NacosFactory.createNamingService(properties);
        log.info("Nacos initialized, serverAddr: {}", serverAddr);
    }

    /**
     * 注册服务
     */
    public static void registerService(String serviceName, String ip, int port, String clusterName) throws NacosException {
        namingService.registerInstance(serviceName, clusterName, ip, port);
        log.info("Service registered: {}:{}:{} to {}", serviceName, ip, port, clusterName);
    }

    /**
     * 获取服务实例列表
     */
    public static List<BrokerInfo> getBrokerList(String serviceName) throws NacosException {
        List<Instance> instances = namingService.getAllInstances(serviceName);
        return instances.stream().map(instance -> {
            String clusterName = instance.getClusterName();
            String[] parts = instance.getMetadata().get("brokerInfo").split("\\|");
            return BrokerInfo.builder()
                    .brokerName(parts[0])
                    .brokerId(Long.parseLong(parts[1]))
                    .address(instance.getIp())
                    .port(instance.getPort())
                    .master(Boolean.parseBoolean(parts[2]))
                    .clusterName(clusterName)
                    .build();
        }).collect(Collectors.toList());
    }

    /**
     * 注销服务
     */
    public static void deregisterService(String serviceName, String ip, int port) throws NacosException {
        namingService.deregisterInstance(serviceName, ip, port);
        log.info("Service deregistered: {}:{}", ip, port);
    }

    /**
     * 关闭
     */
    public static void shutdown() throws NacosException {
        if (namingService != null) {
            namingService.shutDown();
        }
    }
}
