package org.example.service;

import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Service
public class SessionService {

    // 单个会话默认保留的历史消息对数窗口（1 对 = 1 条用户消息 + 1 条助手消息）
    private static final int MAX_WINDOW_SIZE = 6;

    // 进程内会话容器：key 为 sessionId，value 为当前会话上下文
    private final ConcurrentMap<String, SessionInfo> sessions = new ConcurrentHashMap<>();

    /**
     * 获取或创建会话。
     * 如果调用方没有传 sessionId，则由服务端生成一个新的会话 ID。
     */
    public SessionInfo getOrCreateSession(String sessionId) {
        String resolvedSessionId = sessionId;
        if (resolvedSessionId == null || resolvedSessionId.isEmpty()) {
            resolvedSessionId = UUID.randomUUID().toString();
        }
        return sessions.computeIfAbsent(resolvedSessionId, id -> new SessionInfo(id, MAX_WINDOW_SIZE));
    }

    /**
     * 按 sessionId 获取当前会话实例。
     * 这里只做查询，不会创建新会话。
     */
    public Optional<SessionInfo> getSession(String sessionId) {
        if (sessionId == null || sessionId.isEmpty()) {
            return Optional.empty();
        }
        return Optional.ofNullable(sessions.get(sessionId));
    }

    /**
     * 清空指定会话的历史内容，但保留 session 实例本身。
     * 适用于“继续使用同一个 sessionId，但不再携带旧上下文”的场景。
     */
    public boolean clearHistory(String sessionId) {
        Optional<SessionInfo> sessionOptional = getSession(sessionId);
        if (sessionOptional.isEmpty()) {
            return false;
        }

        sessionOptional.get().clearHistory();
        return true;
    }

    /**
     * 彻底删除指定会话。
     * 与 clearHistory 的区别是：这里会直接从 sessions 容器中移除该 sessionId 对应的实例。
     */
    public boolean deleteSession(String sessionId) {
        if (sessionId == null || sessionId.isEmpty()) {
            return false;
        }
        return sessions.remove(sessionId) != null;
    }
}
