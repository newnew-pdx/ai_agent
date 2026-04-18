package org.example.controller;

import com.alibaba.cloud.ai.dashscope.api.DashScopeApi;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatModel;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatOptions;
import com.alibaba.cloud.ai.graph.NodeOutput;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.agent.ReactAgent;
import com.alibaba.cloud.ai.graph.streaming.OutputType;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;
import lombok.Setter;
import org.example.service.AiOpsService;
import org.example.service.ChatService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.TaskExecutor;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

@RestController
@RequestMapping("/api")
public class ChatController {

    private static final Logger logger = LoggerFactory.getLogger(ChatController.class);
    private static final int MAX_WINDOW_SIZE = 6;
    private static final long CHAT_STREAM_TIMEOUT_MS = 300000L;
    private static final long AI_OPS_TIMEOUT_MS = 600000L;

    @Autowired
    private AiOpsService aiOpsService;

    @Autowired
    private ChatService chatService;

    @Autowired
    private ToolCallbackProvider tools;

    @Autowired
    @Qualifier("streamingTaskExecutor")
    private TaskExecutor streamingTaskExecutor;

    private final Map<String, SessionInfo> sessions = new ConcurrentHashMap<>();

    @PostMapping("/chat")
    public ResponseEntity<ApiResponse<ChatResponse>> chat(@RequestBody ChatRequest request) {
        try {
            logger.info("收到对话请求 - SessionId: {}, Question: {}", request.getId(), request.getQuestion());

            if (request.getQuestion() == null || request.getQuestion().trim().isEmpty()) {
                logger.warn("问题内容为空");
                return ResponseEntity.ok(ApiResponse.success(ChatResponse.error("问题内容不能为空")));
            }

            SessionInfo session = getOrCreateSession(request.getId());
            List<Map<String, String>> history = session.getHistory();
            logger.info("会话历史消息对数: {}", history.size() / 2);

            DashScopeApi dashScopeApi = chatService.createDashScopeApi();
            DashScopeChatModel chatModel = chatService.createStandardChatModel(dashScopeApi);

            chatService.logAvailableTools();
            logger.info("开始 ReactAgent 对话（支持自动工具调用）");

            String systemPrompt = chatService.buildSystemPrompt(history);
            ReactAgent agent = chatService.createReactAgent(chatModel, systemPrompt);
            String fullAnswer = chatService.executeChat(agent, request.getQuestion());

            session.addMessage(request.getQuestion(), fullAnswer);
            logger.info("已更新会话历史 - SessionId: {}, 当前消息对数: {}",
                    request.getId(), session.getMessagePairCount());

            return ResponseEntity.ok(ApiResponse.success(ChatResponse.success(fullAnswer)));
        } catch (Exception e) {
            logger.error("对话失败", e);
            return ResponseEntity.ok(ApiResponse.success(ChatResponse.error(e.getMessage())));
        }
    }

    @PostMapping("/chat/clear")
    public ResponseEntity<ApiResponse<String>> clearChatHistory(@RequestBody ClearRequest request) {
        try {
            logger.info("收到清空会话历史请求 - SessionId: {}", request.getId());

            if (request.getId() == null || request.getId().isEmpty()) {
                return ResponseEntity.ok(ApiResponse.error("会话ID不能为空"));
            }

            SessionInfo session = sessions.get(request.getId());
            if (session != null) {
                session.clearHistory();
                return ResponseEntity.ok(ApiResponse.success("会话历史已清空"));
            }

            return ResponseEntity.ok(ApiResponse.error("会话不存在"));
        } catch (Exception e) {
            logger.error("清空会话历史失败", e);
            return ResponseEntity.ok(ApiResponse.error(e.getMessage()));
        }
    }

    @PostMapping(value = "/chat_stream", produces = "text/event-stream;charset=UTF-8")
    public SseEmitter chatStream(@RequestBody ChatRequest request) {
        SseEmitter emitter = new SseEmitter(CHAT_STREAM_TIMEOUT_MS);

        if (request.getQuestion() == null || request.getQuestion().trim().isEmpty()) {
            logger.warn("问题内容为空");
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error("问题内容不能为空"), MediaType.APPLICATION_JSON));
                emitter.complete();
            } catch (IOException e) {
                emitter.completeWithError(e);
            }
            return emitter;
        }

        if (!submitStreamingTask(emitter, () -> handleChatStream(request, emitter))) {
            return emitter;
        }

        return emitter;
    }

    @PostMapping(value = "/ai_ops", produces = "text/event-stream;charset=UTF-8")
    public SseEmitter aiOps() {
        SseEmitter emitter = new SseEmitter(AI_OPS_TIMEOUT_MS);

        if (!submitStreamingTask(emitter, () -> handleAiOps(emitter))) {
            return emitter;
        }

        return emitter;
    }

    @GetMapping("/chat/session/{sessionId}")
    public ResponseEntity<ApiResponse<SessionInfoResponse>> getSessionInfo(@PathVariable String sessionId) {
        try {
            logger.info("收到获取会话信息请求 - SessionId: {}", sessionId);

            SessionInfo session = sessions.get(sessionId);
            if (session != null) {
                SessionInfoResponse response = new SessionInfoResponse();
                response.setSessionId(sessionId);
                response.setMessagePairCount(session.getMessagePairCount());
                response.setCreateTime(session.getCreateTime());
                return ResponseEntity.ok(ApiResponse.success(response));
            }

            return ResponseEntity.ok(ApiResponse.error("会话不存在"));
        } catch (Exception e) {
            logger.error("获取会话信息失败", e);
            return ResponseEntity.ok(ApiResponse.error(e.getMessage()));
        }
    }

    private void handleChatStream(ChatRequest request, SseEmitter emitter) {
        try {
            logger.info("收到 ReactAgent 对话请求 - SessionId: {}, Question: {}", request.getId(), request.getQuestion());

            SessionInfo session = getOrCreateSession(request.getId());
            List<Map<String, String>> history = session.getHistory();
            logger.info("ReactAgent 会话历史消息对数: {}", history.size() / 2);

            DashScopeApi dashScopeApi = chatService.createDashScopeApi();
            DashScopeChatModel chatModel = chatService.createStandardChatModel(dashScopeApi);

            chatService.logAvailableTools();
            logger.info("开始 ReactAgent 流式对话（支持自动工具调用）");

            String systemPrompt = chatService.buildSystemPrompt(history);
            ReactAgent agent = chatService.createReactAgent(chatModel, systemPrompt);
            StringBuilder fullAnswerBuilder = new StringBuilder();

            Flux<NodeOutput> stream = agent.stream(request.getQuestion());
            stream.subscribe(
                    output -> handleStreamOutput(output, emitter, fullAnswerBuilder),
                    error -> handleStreamError(error, emitter),
                    () -> handleStreamComplete(request, emitter, session, fullAnswerBuilder)
            );
        } catch (Exception e) {
            logger.error("ReactAgent 对话初始化失败", e);
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error(e.getMessage()), MediaType.APPLICATION_JSON));
            } catch (IOException ex) {
                logger.error("发送错误消息失败", ex);
            }
            emitter.completeWithError(e);
        }
    }

    private void handleStreamOutput(NodeOutput output, SseEmitter emitter, StringBuilder fullAnswerBuilder) {
        try {
            if (!(output instanceof StreamingOutput streamingOutput)) {
                return;
            }

            OutputType type = streamingOutput.getOutputType();
            if (type == OutputType.AGENT_MODEL_STREAMING) {
                String chunk = streamingOutput.message().getText();
                if (chunk != null && !chunk.isEmpty()) {
                    fullAnswerBuilder.append(chunk);
                    emitter.send(SseEmitter.event()
                            .name("message")
                            .data(SseMessage.content(chunk), MediaType.APPLICATION_JSON));
                    logger.debug("发送流式内容: {}", chunk);
                }
            } else if (type == OutputType.AGENT_MODEL_FINISHED) {
                logger.info("模型输出完成");
            } else if (type == OutputType.AGENT_TOOL_FINISHED) {
                logger.info("工具调用完成: {}", output.node());
            } else if (type == OutputType.AGENT_HOOK_FINISHED) {
                logger.debug("Hook 执行完成: {}", output.node());
            }
        } catch (IOException e) {
            logger.error("发送流式消息失败", e);
            throw new RuntimeException(e);
        }
    }

    private void handleStreamError(Throwable error, SseEmitter emitter) {
        logger.error("ReactAgent 流式对话失败", error);
        try {
            emitter.send(SseEmitter.event()
                    .name("message")
                    .data(SseMessage.error(error.getMessage()), MediaType.APPLICATION_JSON));
        } catch (IOException ex) {
            logger.error("发送错误消息失败", ex);
        }
        emitter.completeWithError(error);
    }

    private void handleStreamComplete(ChatRequest request, SseEmitter emitter, SessionInfo session,
                                      StringBuilder fullAnswerBuilder) {
        try {
            String fullAnswer = fullAnswerBuilder.toString();
            logger.info("ReactAgent 流式对话完成 - SessionId: {}, 答案长度: {}",
                    request.getId(), fullAnswer.length());

            session.addMessage(request.getQuestion(), fullAnswer);
            logger.info("已更新会话历史 - SessionId: {}, 当前消息对数: {}",
                    request.getId(), session.getMessagePairCount());

            emitter.send(SseEmitter.event()
                    .name("message")
                    .data(SseMessage.done(), MediaType.APPLICATION_JSON));
            emitter.complete();
        } catch (IOException e) {
            logger.error("发送完成消息失败", e);
            emitter.completeWithError(e);
        }
    }

    private void handleAiOps(SseEmitter emitter) {
        try {
            logger.info("收到 AI 智能运维请求 - 启动多 Agent 协作流程");

            DashScopeApi dashScopeApi = chatService.createDashScopeApi();
            DashScopeChatModel chatModel = DashScopeChatModel.builder()
                    .dashScopeApi(dashScopeApi)
                    .defaultOptions(DashScopeChatOptions.builder()
                            .withModel(DashScopeChatModel.DEFAULT_MODEL_NAME)
                            .withTemperature(0.3)
                            .withMaxToken(8000)
                            .withTopP(0.9)
                            .build())
                    .build();

            ToolCallback[] toolCallbacks = tools.getToolCallbacks();

            emitter.send(SseEmitter.event()
                    .name("message")
                    .data(SseMessage.content("正在读取告警并拆解任务...\n"), MediaType.APPLICATION_JSON));

            Optional<OverAllState> overAllStateOptional = aiOpsService.executeAiOpsAnalysis(chatModel, toolCallbacks);
            if (overAllStateOptional.isEmpty()) {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error("多 Agent 编排未获取到有效结果"), MediaType.APPLICATION_JSON));
                emitter.complete();
                return;
            }

            OverAllState state = overAllStateOptional.get();
            logger.info("AI Ops 编排完成，开始提取最终报告...");

            Optional<String> finalReportOptional = aiOpsService.extractFinalReport(state);
            if (finalReportOptional.isPresent()) {
                String finalReportText = finalReportOptional.get();
                logger.info("提取到 Planner 最终报告，长度: {}", finalReportText.length());

                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.content("\n\n" + "=".repeat(60) + "\n"), MediaType.APPLICATION_JSON));
                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.content("告警分析报告\n\n"), MediaType.APPLICATION_JSON));

                int chunkSize = 50;
                for (int i = 0; i < finalReportText.length(); i += chunkSize) {
                    int end = Math.min(i + chunkSize, finalReportText.length());
                    String chunk = finalReportText.substring(i, end);
                    emitter.send(SseEmitter.event().name("message")
                            .data(SseMessage.content(chunk), MediaType.APPLICATION_JSON));
                }

                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.content("\n" + "=".repeat(60) + "\n\n"), MediaType.APPLICATION_JSON));
                logger.info("最终报告已完整输出");
            } else {
                logger.warn("未能提取到 Planner 最终报告");
                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.content("多 Agent 流程已完成，但未能生成最终报告。"), MediaType.APPLICATION_JSON));
            }

            emitter.send(SseEmitter.event().name("message").data(SseMessage.done(), MediaType.APPLICATION_JSON));
            emitter.complete();
            logger.info("AI Ops 多 Agent 编排完成");
        } catch (Exception e) {
            logger.error("AI Ops 多 Agent 协作失败", e);
            try {
                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.error("AI Ops 流程失败: " + e.getMessage()), MediaType.APPLICATION_JSON));
            } catch (IOException ex) {
                logger.error("发送错误消息失败", ex);
            }
            emitter.completeWithError(e);
        }
    }

    private boolean submitStreamingTask(SseEmitter emitter, Runnable task) {
        try {
            streamingTaskExecutor.execute(task);
            return true;
        } catch (TaskRejectedException e) {
            logger.warn("流式任务被拒绝，线程池已满", e);
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error("当前请求较多，请稍后再试"), MediaType.APPLICATION_JSON));
                emitter.complete();
            } catch (IOException ioException) {
                emitter.completeWithError(ioException);
            }
            return false;
        }
    }

    private SessionInfo getOrCreateSession(String sessionId) {
        if (sessionId == null || sessionId.isEmpty()) {
            sessionId = UUID.randomUUID().toString();
        }
        return sessions.computeIfAbsent(sessionId, SessionInfo::new);
    }

    private static class SessionInfo {
        private final String sessionId;
        private final List<Map<String, String>> messageHistory;
        private final long createTime;
        private final ReentrantLock lock;

        private SessionInfo(String sessionId) {
            this.sessionId = sessionId;
            this.messageHistory = new ArrayList<>();
            this.createTime = System.currentTimeMillis();
            this.lock = new ReentrantLock();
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

                int maxMessages = MAX_WINDOW_SIZE * 2;
                while (messageHistory.size() > maxMessages) {
                    messageHistory.remove(0);
                    if (!messageHistory.isEmpty()) {
                        messageHistory.remove(0);
                    }
                }

                logger.debug("会话 {} 更新历史消息，当前消息对数: {}",
                        sessionId, messageHistory.size() / 2);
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

    @Setter
    @Getter
    public static class ChatRequest {
        @JsonProperty("Id")
        @JsonAlias({"id", "ID"})
        private String id;

        @JsonProperty("Question")
        @JsonAlias({"question", "QUESTION"})
        private String question;
    }

    @Setter
    @Getter
    public static class ClearRequest {
        @JsonProperty("Id")
        @JsonAlias({"id", "ID"})
        private String id;
    }

    @Setter
    @Getter
    public static class SessionInfoResponse {
        private String sessionId;
        private int messagePairCount;
        private long createTime;
    }

    @Setter
    @Getter
    public static class ChatResponse {
        private boolean success;
        private String answer;
        private String errorMessage;

        public static ChatResponse success(String answer) {
            ChatResponse response = new ChatResponse();
            response.setSuccess(true);
            response.setAnswer(answer);
            return response;
        }

        public static ChatResponse error(String errorMessage) {
            ChatResponse response = new ChatResponse();
            response.setSuccess(false);
            response.setErrorMessage(errorMessage);
            return response;
        }
    }

    @Setter
    @Getter
    public static class SseMessage {
        private String type;
        private String data;

        public static SseMessage content(String data) {
            SseMessage message = new SseMessage();
            message.setType("content");
            message.setData(data);
            return message;
        }

        public static SseMessage error(String errorMessage) {
            SseMessage message = new SseMessage();
            message.setType("error");
            message.setData(errorMessage);
            return message;
        }

        public static SseMessage done() {
            SseMessage message = new SseMessage();
            message.setType("done");
            message.setData(null);
            return message;
        }
    }

    @Getter
    @Setter
    public static class ApiResponse<T> {
        private int code;
        private String message;
        private T data;

        public static <T> ApiResponse<T> success(T data) {
            ApiResponse<T> response = new ApiResponse<>();
            response.setCode(200);
            response.setMessage("success");
            response.setData(data);
            return response;
        }

        public static <T> ApiResponse<T> error(String message) {
            ApiResponse<T> response = new ApiResponse<>();
            response.setCode(500);
            response.setMessage(message);
            return response;
        }
    }
}
