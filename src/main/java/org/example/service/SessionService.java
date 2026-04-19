package org.example.service;

import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Service
public class SessionService {

    private static final int MAX_WINDOW_SIZE = 6;

    private final ConcurrentMap<String, SessionInfo> sessions = new ConcurrentHashMap<>();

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

    public boolean clearHistory(String sessionId) {
        Optional<SessionInfo> sessionOptional = getSession(sessionId);
        if (sessionOptional.isEmpty()) {
            return false;
        }

        sessionOptional.get().clearHistory();
        return true;
    }
}
