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

    private final String sessionId;
    private final List<Map<String, String>> messageHistory;
    private final long createTime;
    private final ReentrantLock lock;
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
            Map<String, String> userMsg = new HashMap<>();
            userMsg.put("role", "user");
            userMsg.put("content", userQuestion);
            messageHistory.add(userMsg);

            Map<String, String> assistantMsg = new HashMap<>();
            assistantMsg.put("role", "assistant");
            assistantMsg.put("content", aiAnswer);
            messageHistory.add(assistantMsg);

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
            return new ArrayList<>(messageHistory);
        } finally {
            lock.unlock();
        }
    }

    public void clearHistory() {
        lock.lock();
        try {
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
