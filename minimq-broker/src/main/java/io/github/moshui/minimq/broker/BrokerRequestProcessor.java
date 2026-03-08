package io.github.moshui.minimq.broker;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.moshui.minimq.common.Message;
import io.github.moshui.minimq.common.Protocol;
import io.github.moshui.minimq.common.RemotingCommand;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

/**
 * Broker 请求处理器
 */
public class BrokerRequestProcessor extends SimpleChannelInboundHandler<ByteBuffer> {

    private static final Logger log = LoggerFactory.getLogger(BrokerRequestProcessor.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final BrokerController brokerController;

    public BrokerRequestProcessor(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuffer buffer) throws Exception {
        // 反序列化 RemotingCommand
        byte[] data = new byte[buffer.remaining()];
        buffer.get(data);

        RemotingCommand request = objectMapper.readValue(data, RemotingCommand.class);
        RemotingCommand response = processRequest(ctx, request);

        // 发送响应
        if (response != null) {
            response.markResponse();
            byte[] responseData = objectMapper.writeValueAsBytes(response);
            ctx.writeAndFlush(responseData);
        }
    }

    private RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        switch (request.getType()) {
            case Protocol.RequestType.SEND_MESSAGE:
                return handleSendMessage(ctx, request);
            case Protocol.RequestType.PULL_MESSAGE:
                return handlePullMessage(ctx, request);
            case Protocol.RequestType.HEART_BEAT:
                return handleHeartBeat(ctx, request);
            default:
                log.warn("Unknown request type: {}", request.getType());
                return RemotingCommand.createResponse(Protocol.ResponseCode.ERROR, "Unknown request type");
        }
    }

    private RemotingCommand handleSendMessage(ChannelHandlerContext ctx, RemotingCommand request) {
        try {
            // 反序列化消息
            Message message = objectMapper.readValue(request.getBody(), Message.class);

            // 存储消息
            PutMessageResult result = brokerController.getMessageStore().putMessage(message);

            if (result.isSuccess()) {
                RemotingCommand response = RemotingCommand.createResponse(Protocol.ResponseCode.SUCCESS, "OK");
                response.setBody(objectMapper.writeValueAsBytes(result));
                return response;
            } else {
                return RemotingCommand.createResponse(Protocol.ResponseCode.ERROR, result.getRemark());
            }
        } catch (Exception e) {
            log.error("Failed to handle send message", e);
            return RemotingCommand.createResponse(Protocol.ResponseCode.ERROR, e.getMessage());
        }
    }

    private RemotingCommand handlePullMessage(ChannelHandlerContext ctx, RemotingCommand request) {
        try {
            // 解析请求参数
            String topic = request.getExtFields().get("topic");
            long offset = Long.parseLong(request.getExtFields().get("offset"));
            int maxNums = Integer.parseInt(request.getExtFields().get("maxNums"));

            // 获取消息
            var messages = brokerController.getMessageStore().getMessage(topic, offset, maxNums);

            RemotingCommand response = RemotingCommand.createResponse(Protocol.ResponseCode.SUCCESS, "OK");
            response.setBody(objectMapper.writeValueAsBytes(messages));
            return response;
        } catch (Exception e) {
            log.error("Failed to handle pull message", e);
            return RemotingCommand.createResponse(Protocol.ResponseCode.ERROR, e.getMessage());
        }
    }

    private RemotingCommand handleHeartBeat(ChannelHandlerContext ctx, RemotingCommand request) {
        log.debug("Heartbeat from: {}", ctx.channel().remoteAddress());
        return RemotingCommand.createResponse(Protocol.ResponseCode.SUCCESS, "OK");
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Exception caught", cause);
        ctx.close();
    }
}
