package io.github.moshui.minimq.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.moshui.minimq.common.*;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 消息生产者
 */
public class Producer {

    private static final Logger log = LoggerFactory.getLogger(Producer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final String groupName;
    private final String nacosServerAddr;
    private EventLoopGroup group;
    private Bootstrap bootstrap;
    private volatile Channel channel;
    private final AtomicInteger opaqueGenerator = new AtomicInteger(0);

    public Producer(String groupName, String nacosServerAddr) {
        this.groupName = groupName;
        this.nacosServerAddr = nacosServerAddr;
    }

    public void start() throws Exception {
        // 初始化 Nacos
        NacosUtil.init(nacosServerAddr);

        // 初始化 Netty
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

        // 连接 Broker
        connectToBroker();
        log.info("Producer started");
    }

    private void connectToBroker() throws Exception {
        List<BrokerInfo> brokers = NacosUtil.getBrokerList("MiniMQService");
        if (brokers.isEmpty()) {
            throw new IllegalStateException("No broker available");
        }

        // 随机选择一个 Broker
        BrokerInfo broker = brokers.get((int) (Math.random() * brokers.size()));
        log.info("Connecting to broker: {}", broker.getFullAddress());

        ChannelFuture future = bootstrap.connect(broker.getAddress(), broker.getPort()).sync();
        channel = future.channel();
    }

    public SendResult send(Message msg) throws Exception {
        if (channel == null || !channel.isActive()) {
            connectToBroker();
        }

        // 构建请求
        RemotingCommand request = RemotingCommand.createRequest(
                Protocol.RequestType.SEND_MESSAGE,
                objectMapper.writeValueAsBytes(msg)
        );
        request.setOpaque(opaqueGenerator.getAndIncrement());

        // 发送并等待响应
        channel.writeAndFlush(objectMapper.writeValueAsBytes(request)).sync();

        // 简单实现：等待响应（生产环境应该用 Future）
        Thread.sleep(100);

        SendResult result = new SendResult();
        result.setSuccess(true);
        result.setMessageId(msg.getMessageId());
        return result;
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
            // 处理响应（简化版）
            log.debug("Received response: {}", new String(data));
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Channel exception", cause);
            ctx.close();
        }
    }
}
