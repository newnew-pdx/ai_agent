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
    // 最近几轮的原始问答历史，仍然按 user / assistant 成对保留
    private final List<Map<String, String>> messageHistory;
    // 会话创建时间
    private final long createTime;
    // 会话级锁，保证同一 session 的历史读写一致性
    private final ReentrantLock lock;
    // 原始历史允许保留的最大消息对数，超过后转入摘要
    private final int maxWindowSize;
    // 由摘要流程维护的长期记忆，保存被压缩掉的早期信息
    private String conversationSummary;

    public SessionInfo(String sessionId, int maxWindowSize) {
        this.sessionId = sessionId;
        this.messageHistory = new ArrayList<>();
        this.createTime = System.currentTimeMillis();
        this.lock = new ReentrantLock();
        this.maxWindowSize = maxWindowSize;
        this.conversationSummary = "";
    }

    public void addMessage(String userQuestion, String aiAnswer) {
        lock.lock();
        try {
            // 继续沿用“问答对”结构存储，方便后续按轮次压缩
            Map<String, String> userMsg = new HashMap<>();
            userMsg.put("role", "user");
            userMsg.put("content", userQuestion);
            messageHistory.add(userMsg);

            Map<String, String> assistantMsg = new HashMap<>();
            assistantMsg.put("role", "assistant");
            assistantMsg.put("content", aiAnswer);
            messageHistory.add(assistantMsg);

            logger.debug("Session {} updated, message pairs: {}", sessionId, getMessagePairCountUnsafe());
        } finally {
            lock.unlock();
        }
    }

    public List<Map<String, String>> getHistory() {
        lock.lock();
        try {
            // 返回快照而不是内部引用，避免调用方在锁外修改原始历史
            List<Map<String, String>> snapshot = new ArrayList<>(messageHistory.size());
            for (Map<String, String> message : messageHistory) {
                snapshot.add(new HashMap<>(message));
            }
            return snapshot;
        } finally {
            lock.unlock();
        }
    }

    public void clearHistory() {
        lock.lock();
        try {
            messageHistory.clear();
            conversationSummary = "";
            logger.info("Session {} history cleared", sessionId);
        } finally {
            lock.unlock();
        }
    }

    public int getMessagePairCount() {
        lock.lock();
        try {
            return getMessagePairCountUnsafe();
        } finally {
            lock.unlock();
        }
    }

    public long getCreateTime() {
        return createTime;
    }

    public String getConversationSummary() {
        lock.lock();
        try {
            return conversationSummary;
        } finally {
            lock.unlock();
        }
    }

    public boolean needsSummaryCompression() {
        lock.lock();
        try {
            // 超过窗口后不再直接删前文，而是先交给摘要流程压缩
            return getMessagePairCountUnsafe() > maxWindowSize;
        } finally {
            lock.unlock();
        }
    }

    public List<Map<String, String>> getMessagesForSummary(int recentPairCountToKeep) {
        lock.lock();
        try {
            // 只抽取“准备被移出窗口”的旧消息，最近几轮原文继续保留
            int totalPairs = getMessagePairCountUnsafe();
            int pairsToSummarize = Math.max(0, totalPairs - recentPairCountToKeep);
            int messagesToSummarize = pairsToSummarize * 2;

            List<Map<String, String>> snapshot = new ArrayList<>(messagesToSummarize);
            for (int i = 0; i < messagesToSummarize; i++) {
                snapshot.add(new HashMap<>(messageHistory.get(i)));
            }
            return snapshot;
        } finally {
            lock.unlock();
        }
    }

    public void replaceSummaryAndTrimHistory(String newSummary, int recentPairCountToKeep) {
        lock.lock();
        try {
            // 摘要更新成功后，再裁剪掉已经被压缩进长期记忆的旧消息
            conversationSummary = newSummary == null ? "" : newSummary.trim();

            int totalPairs = getMessagePairCountUnsafe();
            int pairsToRemove = Math.max(0, totalPairs - recentPairCountToKeep);
            int messagesToRemove = pairsToRemove * 2;
            for (int i = 0; i < messagesToRemove && !messageHistory.isEmpty(); i++) {
                messageHistory.remove(0);
            }

            logger.info("Session {} summary updated, kept recent pairs: {}, current pairs: {}",
                    sessionId, recentPairCountToKeep, getMessagePairCountUnsafe());
        } finally {
            lock.unlock();
        }
    }

    private int getMessagePairCountUnsafe() {
        return messageHistory.size() / 2;
    }
}
