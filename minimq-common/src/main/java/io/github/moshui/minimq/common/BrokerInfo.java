package io.github.moshui.minimq.common;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Broker 信息（用于服务发现）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BrokerInfo implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * Broker 名称
     */
    private String brokerName;

    /**
     * Broker ID（集群中唯一）
     */
    private long brokerId;

    /**
     * 地址
     */
    private String address;

    /**
     * 端口
     */
    private int port;

    /**
     * 是否 Master
     */
    private boolean master;

    /**
     * 集群名称
     */
    private String clusterName;

    public String getFullAddress() {
        return address + ":" + port;
    }
}
