package org.example.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Service
public class SessionService {

    private static final Logger logger = LoggerFactory.getLogger(SessionService.class);

    // 超过这个窗口后，较早轮次会被压缩进摘要记忆
    private static final int MAX_WINDOW_SIZE = 6;
    // 每次压缩后仍然保留的最近原始问答对数
    private static final int RECENT_PAIR_COUNT_TO_KEEP = 4;

    // 进程内会话容器：key 为 sessionId，value 为当前会话上下文
    private final ConcurrentMap<String, SessionInfo> sessions = new ConcurrentHashMap<>();
    // 独立的摘要服务，负责把旧轮次压缩成长期记忆
    private final SessionSummaryService sessionSummaryService;

    public SessionService(SessionSummaryService sessionSummaryService) {
        this.sessionSummaryService = sessionSummaryService;
    }

    public SessionInfo getOrCreateSession(String sessionId) {
        String resolvedSessionId = sessionId;
        if (resolvedSessionId == null || resolvedSessionId.isEmpty()) {
            resolvedSessionId = UUID.randomUUID().toString();
        }
        return sessions.computeIfAbsent(resolvedSessionId, id -> new SessionInfo(id, MAX_WINDOW_SIZE));
    }

    public Optional<SessionInfo> getSession(String sessionId) {
        if (sessionId == null || sessionId.isEmpty()) {
            return Optional.empty();
        }
        return Optional.ofNullable(sessions.get(sessionId));
    }

    public void appendMessageAndSummarizeIfNeeded(SessionInfo session, String userQuestion, String aiAnswer) {
        // 先写入本轮原始问答，再判断是否需要把更早历史做摘要压缩
        session.addMessage(userQuestion, aiAnswer);

        if (!session.needsSummaryCompression()) {
            return;
        }

        // 只提取即将超窗的旧消息，避免把最近几轮的细节也一起压平
        List<Map<String, String>> messagesToCompress = session.getMessagesForSummary(RECENT_PAIR_COUNT_TO_KEEP);
        if (messagesToCompress.isEmpty()) {
            return;
        }

        // 以“旧摘要 + 待压缩历史”为输入，得到新的长期记忆
        String updatedSummary = sessionSummaryService.summarize(session.getConversationSummary(), messagesToCompress);
        session.replaceSummaryAndTrimHistory(updatedSummary, RECENT_PAIR_COUNT_TO_KEEP);
        logger.info("Session summary compression completed, recent pairs kept: {}", RECENT_PAIR_COUNT_TO_KEEP);
    }

    public boolean clearHistory(String sessionId) {
        Optional<SessionInfo> sessionOptional = getSession(sessionId);
        if (sessionOptional.isEmpty()) {
            return false;
        }

        sessionOptional.get().clearHistory();
        return true;
    }

    public boolean deleteSession(String sessionId) {
        if (sessionId == null || sessionId.isEmpty()) {
            return false;
        }
        return sessions.remove(sessionId) != null;
    }
}
