package org.example.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class SessionInfo {

    private static final Logger logger = LoggerFactory.getLogger(SessionInfo.class);

    // 当前会话 ID
    private final String sessionId;
    // 会话历史消息，按 user / assistant 成对追加
    private final List<Map<String, String>> messageHistory;
    // 会话创建时间
    private final long createTime;
    // 会话级锁，保证同一 session 的历史读写一致性
    private final ReentrantLock lock;
    // 最大保留历史窗口（按消息对计算）
    private final int maxWindowSize;

    public SessionInfo(String sessionId, int maxWindowSize) {
        this.sessionId = sessionId;
        this.messageHistory = new ArrayList<>();
        this.createTime = System.currentTimeMillis();
        this.lock = new ReentrantLock();
        this.maxWindowSize = maxWindowSize;
    }

    public void addMessage(String userQuestion, String aiAnswer) {
        lock.lock();
        try {
            // 先写入用户问题
            Map<String, String> userMsg = new HashMap<>();
            userMsg.put("role", "user");
            userMsg.put("content", userQuestion);
            messageHistory.add(userMsg);

            // 再写入助手回答，保证历史结构始终按“问答对”追加
            Map<String, String> assistantMsg = new HashMap<>();
            assistantMsg.put("role", "assistant");
            assistantMsg.put("content", aiAnswer);
            messageHistory.add(assistantMsg);

            // 超过窗口后，从最早的一组问答开始裁剪，避免上下文无限增长
            int maxMessages = maxWindowSize * 2;
            while (messageHistory.size() > maxMessages) {
                messageHistory.remove(0);
                if (!messageHistory.isEmpty()) {
                    messageHistory.remove(0);
                }
            }

            logger.debug("会话 {} 更新历史消息，当前消息对数: {}", sessionId, messageHistory.size() / 2);
        } finally {
            lock.unlock();
        }
    }

    public List<Map<String, String>> getHistory() {
        lock.lock();
        try {
            // 返回历史快照，避免调用方直接持有内部列表引用
            return new ArrayList<>(messageHistory);
        } finally {
            lock.unlock();
        }
    }

    public void clearHistory() {
        lock.lock();
        try {
            // 仅清空历史内容，不销毁 SessionInfo 实例本身
            messageHistory.clear();
            logger.info("会话 {} 历史消息已清空", sessionId);
        } finally {
            lock.unlock();
        }
    }

    public int getMessagePairCount() {
        lock.lock();
        try {
            return messageHistory.size() / 2;
        } finally {
            lock.unlock();
        }
    }

    public long getCreateTime() {
        return createTime;
    }
}
