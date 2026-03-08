package io.github.moshui.minimq.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.type.TypeReference;
import io.github.moshui.minimq.common.*;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 拉取消费者
 */
public class PullConsumer {

    private static final Logger log = LoggerFactory.getLogger(PullConsumer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final String groupName;
    private final String nacosServerAddr;
    private final ConsumerMode consumerMode;
    private EventLoopGroup group;
    private Bootstrap bootstrap;
    private volatile Channel channel;
    private final AtomicInteger opaqueGenerator = new AtomicInteger(0);
    private final Map<String, Long> topicOffsetTable = new ConcurrentHashMap<>();

    public PullConsumer(String groupName, String nacosServerAddr, ConsumerMode consumerMode) {
        this.groupName = groupName;
        this.nacosServerAddr = nacosServerAddr;
        this.consumerMode = consumerMode;
    }

    public void start() throws Exception {
        NacosUtil.init(nacosServerAddr);

        group = new NioEventLoopGroup();
        bootstrap = new Bootstrap();
        bootstrap.group(group)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        pipeline.addLast(new LengthFieldBasedFrameDecoder(16 * 1024 * 1024, 0, 4, 0, 4));
                        pipeline.addLast(new LengthFieldPrepender(4));
                        pipeline.addLast(new ByteArrayDecoder());
                        pipeline.addLast(new ClientHandler());
                    }
                });

        connectToBroker();
        log.info("PullConsumer started, mode: {}", consumerMode);
    }

    private void connectToBroker() throws Exception {
        List<BrokerInfo> brokers = NacosUtil.getBrokerList("MiniMQService");
        if (brokers.isEmpty()) {
            throw new IllegalStateException("No broker available");
        }

        BrokerInfo broker = brokers.get((int) (Math.random() * brokers.size()));
        log.info("Connecting to broker: {}", broker.getFullAddress());

        ChannelFuture future = bootstrap.connect(broker.getAddress(), broker.getPort()).sync();
        channel = future.channel();
    }

    public PullResult pull(String topic, int maxNums) throws Exception {
        if (channel == null || !channel.isActive()) {
            connectToBroker();
        }

        long offset = topicOffsetTable.computeIfAbsent(topic, k -> 0L);

        Map<String, String> extFields = Map.of(
                "topic", topic,
                "offset", String.valueOf(offset),
                "maxNums", String.valueOf(maxNums)
        );

        RemotingCommand request = RemotingCommand.createRequest(
                Protocol.RequestType.PULL_MESSAGE,
                null
        );
        request.setOpaque(opaqueGenerator.getAndIncrement());
        request.setExtFields(extFields);

        channel.writeAndFlush(objectMapper.writeValueAsBytes(request)).sync();

        // 简单实现：等待响应
        Thread.sleep(100);

        // 返回空结果（简化版）
        PullResult result = PullResult.builder()
                .pullStatus(PullResult.PullStatus.NO_NEW_MSG)
                .nextBeginOffset(offset)
                .build();
        return result;
    }

    public void updateOffset(String topic, long offset) {
        topicOffsetTable.put(topic, offset);
    }

    public void shutdown() {
        if (group != null) {
            group.shutdownGracefully();
        }
        try {
            NacosUtil.shutdown();
        } catch (Exception e) {
            log.error("Error shutting down Nacos", e);
        }
    }

    static class ByteArrayDecoder extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (msg instanceof io.netty.buffer.ByteBuf) {
                io.netty.buffer.ByteBuf buf = (io.netty.buffer.ByteBuf) msg;
                byte[] bytes = new byte[buf.readableBytes()];
                buf.readBytes(bytes);
                ctx.fireChannelRead(bytes);
            } else {
                ctx.fireChannelRead(msg);
            }
        }
    }

    class ClientHandler extends SimpleChannelInboundHandler<byte[]> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, byte[] data) {
            log.debug("Received response: {}", new String(data));
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Channel exception", cause);
            ctx.close();
        }
    }
}
