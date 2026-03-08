package io.github.moshui.minimq.broker;

import io.github.moshui.minimq.common.Message;
import io.github.moshui.minimq.common.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 消息存储
 */
public class MessageStore {

    private static final Logger log = LoggerFactory.getLogger(MessageStore.class);

    private final BrokerConfig config;
    private final Map<String, QueueOffsetInfo> topicQueueTable;
    private final AtomicLong commitLogOffset;
    private RandomAccessFile commitLogFile;
    private FileChannel commitLogChannel;

    public MessageStore(BrokerConfig config) {
        this.config = config;
        this.topicQueueTable = new ConcurrentHashMap<>();
        this.commitLogOffset = new AtomicLong(0);
    }

    public void initialize() throws IOException {
        // 创建存储目录
        Files.createDirectories(Paths.get(config.getStorePathCommitLog()));
        Files.createDirectories(Paths.get(config.getStorePathConsumeQueue()));

        // 打开 CommitLog 文件
        String commitLogPath = config.getStorePathCommitLog() + "/00000000000000000000";
        commitLogFile = new RandomAccessFile(commitLogPath, "rw");
        commitLogChannel = commitLogFile.getChannel();

        log.info("MessageStore initialized, commitLog: {}", commitLogPath);
    }

    public void shutdown() {
        try {
            if (commitLogChannel != null) {
                commitLogChannel.close();
            }
            if (commitLogFile != null) {
                commitLogFile.close();
            }
        } catch (IOException e) {
            log.error("Error closing commit log", e);
        }
    }

    /**
     * 存储消息
     */
    public synchronized PutMessageResult putMessage(Message msg) {
        try {
            // 获取或创建 Topic 队列
            QueueOffsetInfo queueInfo = topicQueueTable.computeIfAbsent(msg.getTopic(), k -> {
                QueueOffsetInfo info = new QueueOffsetInfo();
                info.queueOffset = new AtomicLong(0);
                return info;
            });

            // 生成消息 ID
            String messageId = UUID.randomUUID().toString().replace("-", "");
            msg.setMessageId(messageId);

            // 构建消息
            byte[] body = msg.getBody();
            int bodyLength = body != null ? body.length : 0;
            String topic = msg.getTopic();
            byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);

            // 消息格式：[总长度][消息 ID 长度][消息 ID][Topic 长度][Topic][Body 长度][Body][QueueOffset][Timestamp]
            int totalSize = 4 + 4 + messageId.getBytes(StandardCharsets.UTF_8).length + 
                           4 + topicBytes.length + 4 + bodyLength + 8 + 8;

            ByteBuffer buffer = ByteBuffer.allocate(totalSize);
            buffer.putInt(totalSize);
            byte[] messageIdBytes = messageId.getBytes(StandardCharsets.UTF_8);
            buffer.putInt(messageIdBytes.length);
            buffer.put(messageIdBytes);
            buffer.putInt(topicBytes.length);
            buffer.put(topicBytes);
            buffer.putInt(bodyLength);
            if (body != null) {
                buffer.put(body);
            }
            long queueOffset = queueInfo.queueOffset.getAndIncrement();
            buffer.putLong(queueOffset);
            long timestamp = System.currentTimeMillis();
            buffer.putLong(timestamp);

            buffer.flip();

            // 写入 CommitLog
            long offset = commitLogOffset.getAndAdd(totalSize);
            commitLogChannel.position(offset);
            commitLogChannel.write(buffer);
            commitLogChannel.force(false);

            // 设置消息属性
            msg.setQueueOffset(queueOffset);
            msg.setStoreTimestamp(timestamp);

            PutMessageResult result = new PutMessageResult();
            result.setSuccess(true);
            result.setAppendMessageResult(new AppendMessageResult(offset, totalSize, queueOffset));
            return result;

        } catch (IOException e) {
            log.error("Failed to put message", e);
            PutMessageResult result = new PutMessageResult();
            result.setSuccess(false);
            result.setRemark(e.getMessage());
            return result;
        }
    }

    /**
     * 拉取消息
     */
    public List<MessageExt> getMessage(String topic, long offset, int maxNums) {
        QueueOffsetInfo queueInfo = topicQueueTable.get(topic);
        if (queueInfo == null) {
            return new ArrayList<>();
        }

        List<MessageExt> messages = new ArrayList<>();
        try {
            // 简单实现：从 CommitLog 开头扫描（生产环境应该用 ConsumeQueue 索引）
            commitLogChannel.position(0);
            ByteBuffer buffer = ByteBuffer.allocate(8192);
            long currentOffset = 0;
            int count = 0;

            while (commitLogChannel.read(buffer) > 0 && count < maxNums) {
                buffer.flip();
                while (buffer.remaining() >= 4) {
                    int totalSize = buffer.getInt();
                    if (buffer.remaining() < totalSize - 4) {
                        break;
                    }

                    // 读取消息
                    byte[] msgData = new byte[totalSize - 4];
                    buffer.get(msgData);
                    ByteBuffer msgBuffer = ByteBuffer.wrap(msgData);

                    int messageIdLen = msgBuffer.getInt();
                    byte[] messageIdBytes = new byte[messageIdLen];
                    msgBuffer.get(messageIdBytes);

                    int topicLen = msgBuffer.getInt();
                    byte[] topicBytes = new byte[topicLen];
                    msgBuffer.get(topicBytes);
                    String msgTopic = new String(topicBytes, StandardCharsets.UTF_8);

                    int bodyLen = msgBuffer.getInt();
                    byte[] body = new byte[bodyLen];
                    msgBuffer.get(body);

                    long queueOffset = msgBuffer.getLong();
                    long timestamp = msgBuffer.getLong();

                    // 匹配 Topic 和 Offset
                    if (msgTopic.equals(topic) && queueOffset >= offset) {
                        MessageExt msgExt = new MessageExt();
                        msgExt.setMessageId(new String(messageIdBytes, StandardCharsets.UTF_8));
                        msgExt.setTopic(msgTopic);
                        msgExt.setBody(body);
                        msgExt.setQueueOffset(queueOffset);
                        msgExt.setStoreTimestamp(timestamp);
                        msgExt.setCommitLogOffset(currentOffset);
                        messages.add(msgExt);
                        count++;
                        if (count >= maxNums) {
                            break;
                        }
                    }

                    currentOffset += totalSize;
                }
                buffer.clear();
            }
        } catch (IOException e) {
            log.error("Failed to get message", e);
        }

        return messages;
    }

    public long getMinOffset(String topic) {
        return 0;
    }

    public long getMaxOffset(String topic) {
        QueueOffsetInfo queueInfo = topicQueueTable.get(topic);
        return queueInfo != null ? queueInfo.queueOffset.get() : 0;
    }

    static class QueueOffsetInfo {
        AtomicLong queueOffset;
    }
}
