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
import org.example.service.SessionInfo;
import org.example.service.SessionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.TaskExecutor;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@RestController
@RequestMapping("/api")
public class ChatController {

    private static final Logger logger = LoggerFactory.getLogger(ChatController.class);
    private static final long CHAT_STREAM_TIMEOUT_MS = 300000L;
    private static final long AI_OPS_TIMEOUT_MS = 600000L;

    @Autowired
    private AiOpsService aiOpsService;

    @Autowired
    private ChatService chatService;

    @Autowired
    private SessionService sessionService;

    @Autowired
    private ToolCallbackProvider tools;

    @Autowired
    @Qualifier("streamingTaskExecutor")
    private TaskExecutor streamingTaskExecutor;

    /**
     * 非流式对话入口。
     * 对话完成后不再直接裁剪旧历史，而是交给 sessionService 判断是否需要摘要压缩。
     */
    @PostMapping("/chat")
    public ResponseEntity<ApiResponse<ChatResponse>> chat(@RequestBody ChatRequest request) {
        try {
            logger.info("Received chat request - SessionId: {}, Question: {}", request.getId(), request.getQuestion());

            if (request.getQuestion() == null || request.getQuestion().trim().isEmpty()) {
                logger.warn("Question is empty");
                return ResponseEntity.ok(ApiResponse.success(ChatResponse.error("question cannot be empty")));
            }

            ChatExecutionContext context = prepareChatExecutionContext(request, false);
            String fullAnswer = chatService.executeChat(context.agent(), context.messages());

            sessionService.appendMessageAndSummarizeIfNeeded(context.session(), request.getQuestion(), fullAnswer);
            logger.info("Session updated - SessionId: {}, message pairs: {}",
                    request.getId(), context.session().getMessagePairCount());

            return ResponseEntity.ok(ApiResponse.success(ChatResponse.success(fullAnswer)));
        } catch (Exception e) {
            logger.error("Chat failed", e);
            return ResponseEntity.ok(ApiResponse.success(ChatResponse.error(e.getMessage())));
        }
    }

    @PostMapping("/chat/clear")
    public ResponseEntity<ApiResponse<String>> clearChatHistory(@RequestBody ClearRequest request) {
        try {
            logger.info("Received clear session request - SessionId: {}", request.getId());

            if (request.getId() == null || request.getId().isEmpty()) {
                return ResponseEntity.ok(ApiResponse.error("session id cannot be empty"));
            }

            if (sessionService.clearHistory(request.getId())) {
                return ResponseEntity.ok(ApiResponse.success("session history cleared"));
            }

            return ResponseEntity.ok(ApiResponse.error("session not found"));
        } catch (Exception e) {
            logger.error("Clear session failed", e);
            return ResponseEntity.ok(ApiResponse.error(e.getMessage()));
        }
    }

    @PostMapping("/chat/delete")
    public ResponseEntity<ApiResponse<String>> deleteSession(@RequestBody ClearRequest request) {
        try {
            logger.info("Received delete session request - SessionId: {}", request.getId());

            if (request.getId() == null || request.getId().isEmpty()) {
                return ResponseEntity.ok(ApiResponse.error("session id cannot be empty"));
            }

            if (sessionService.deleteSession(request.getId())) {
                return ResponseEntity.ok(ApiResponse.success("session deleted"));
            }

            return ResponseEntity.ok(ApiResponse.error("session not found"));
        } catch (Exception e) {
            logger.error("Delete session failed", e);
            return ResponseEntity.ok(ApiResponse.error(e.getMessage()));
        }
    }

    @PostMapping(value = "/chat_stream", produces = "text/event-stream;charset=UTF-8")
    public SseEmitter chatStream(@RequestBody ChatRequest request) {
        SseEmitter emitter = new SseEmitter(CHAT_STREAM_TIMEOUT_MS);

        if (request.getQuestion() == null || request.getQuestion().trim().isEmpty()) {
            logger.warn("Question is empty");
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error("question cannot be empty"), MediaType.APPLICATION_JSON));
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
            logger.info("Received get session request - SessionId: {}", sessionId);

            Optional<SessionInfo> sessionOptional = sessionService.getSession(sessionId);
            if (sessionOptional.isPresent()) {
                SessionInfo session = sessionOptional.get();
                SessionInfoResponse response = new SessionInfoResponse();
                response.setSessionId(sessionId);
                response.setMessagePairCount(session.getMessagePairCount());
                response.setCreateTime(session.getCreateTime());
                // 对外暴露当前的长期记忆，便于后续前端或调试接口观察摘要效果
                response.setConversationSummary(session.getConversationSummary());
                return ResponseEntity.ok(ApiResponse.success(response));
            }

            return ResponseEntity.ok(ApiResponse.error("session not found"));
        } catch (Exception e) {
            logger.error("Get session failed", e);
            return ResponseEntity.ok(ApiResponse.error(e.getMessage()));
        }
    }

    private void handleChatStream(ChatRequest request, SseEmitter emitter) {
        try {
            ChatExecutionContext context = prepareChatExecutionContext(request, true);
            StringBuilder fullAnswerBuilder = new StringBuilder();

            Flux<NodeOutput> stream = context.agent().stream(context.messages());
            stream.subscribe(
                    output -> handleStreamOutput(output, emitter, fullAnswerBuilder),
                    error -> handleStreamError(error, emitter),
                    () -> handleStreamComplete(request, emitter, context.session(), fullAnswerBuilder)
            );
        } catch (Exception e) {
            logger.error("Failed to initialize streaming chat", e);
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error(e.getMessage()), MediaType.APPLICATION_JSON));
            } catch (IOException ex) {
                logger.error("Failed to send error message", ex);
            }
            emitter.completeWithError(e);
        }
    }

    private ChatExecutionContext prepareChatExecutionContext(ChatRequest request, boolean streaming) {
        logger.info("Preparing ReactAgent chat - SessionId: {}, Question: {}", request.getId(), request.getQuestion());

        SessionInfo session = sessionService.getOrCreateSession(request.getId());
        List<Map<String, String>> history = session.getHistory();
        // 近期原始历史和长期摘要分开读取，后面按两层记忆一起注入给主模型
        String conversationSummary = session.getConversationSummary();
        logger.info("Session history pairs: {}, summary length: {}",
                history.size() / 2, conversationSummary == null ? 0 : conversationSummary.length());

        DashScopeApi dashScopeApi = chatService.createDashScopeApi();
        DashScopeChatModel chatModel = chatService.createStandardChatModel(dashScopeApi);

        chatService.logAvailableTools();
        if (streaming) {
            logger.info("Starting ReactAgent streaming chat");
        } else {
            logger.info("Starting ReactAgent chat");
        }

        List<Message> messages = chatService.buildConversationMessages(conversationSummary, history, request.getQuestion());
        String systemPrompt = chatService.buildSystemPrompt();
        ReactAgent agent = chatService.createReactAgent(chatModel, systemPrompt);
        return new ChatExecutionContext(session, messages, agent);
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
                    logger.debug("Sent stream chunk: {}", chunk);
                }
            } else if (type == OutputType.AGENT_MODEL_FINISHED) {
                logger.info("Model output finished");
            } else if (type == OutputType.AGENT_TOOL_FINISHED) {
                logger.info("Tool invocation finished: {}", output.node());
            } else if (type == OutputType.AGENT_HOOK_FINISHED) {
                logger.debug("Hook finished: {}", output.node());
            }
        } catch (IOException e) {
            logger.error("Failed to send stream message", e);
            throw new RuntimeException(e);
        }
    }

    private void handleStreamError(Throwable error, SseEmitter emitter) {
        logger.error("Streaming chat failed", error);
        try {
            emitter.send(SseEmitter.event()
                    .name("message")
                    .data(SseMessage.error(error.getMessage()), MediaType.APPLICATION_JSON));
        } catch (IOException ex) {
            logger.error("Failed to send stream error", ex);
        }
        emitter.completeWithError(error);
    }

    private void handleStreamComplete(ChatRequest request, SseEmitter emitter, SessionInfo session,
                                      StringBuilder fullAnswerBuilder) {
        try {
            String fullAnswer = fullAnswerBuilder.toString();
            logger.info("Streaming chat finished - SessionId: {}, answer length: {}",
                    request.getId(), fullAnswer.length());

            // 流式对话结束后与普通对话走同一套“写入 + 必要时摘要压缩”逻辑
            sessionService.appendMessageAndSummarizeIfNeeded(session, request.getQuestion(), fullAnswer);
            logger.info("Session updated - SessionId: {}, message pairs: {}",
                    request.getId(), session.getMessagePairCount());

            emitter.send(SseEmitter.event()
                    .name("message")
                    .data(SseMessage.done(), MediaType.APPLICATION_JSON));
            emitter.complete();
        } catch (IOException e) {
            logger.error("Failed to send completion message", e);
            emitter.completeWithError(e);
        }
    }

    private void handleAiOps(SseEmitter emitter) {
        try {
            logger.info("Received AI Ops request, starting multi-agent workflow");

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
                        .data(SseMessage.error("multi-agent workflow did not return a valid result"),
                                MediaType.APPLICATION_JSON));
                emitter.complete();
                return;
            }

            OverAllState state = overAllStateOptional.get();
            logger.info("AI Ops workflow finished, extracting final report");

            Optional<String> finalReportOptional = aiOpsService.extractFinalReport(state);
            if (finalReportOptional.isPresent()) {
                String finalReportText = finalReportOptional.get();
                logger.info("Extracted final report, length: {}", finalReportText.length());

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
                logger.info("Final report sent");
            } else {
                logger.warn("Failed to extract planner final report");
                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.content("multi-agent workflow finished, but no final report was generated"),
                                MediaType.APPLICATION_JSON));
            }

            emitter.send(SseEmitter.event().name("message").data(SseMessage.done(), MediaType.APPLICATION_JSON));
            emitter.complete();
            logger.info("AI Ops workflow completed");
        } catch (Exception e) {
            logger.error("AI Ops workflow failed", e);
            try {
                emitter.send(SseEmitter.event().name("message")
                        .data(SseMessage.error("AI Ops failed: " + e.getMessage()), MediaType.APPLICATION_JSON));
            } catch (IOException ex) {
                logger.error("Failed to send AI Ops error", ex);
            }
            emitter.completeWithError(e);
        }
    }

    private boolean submitStreamingTask(SseEmitter emitter, Runnable task) {
        try {
            streamingTaskExecutor.execute(task);
            return true;
        } catch (TaskRejectedException e) {
            logger.warn("Streaming task rejected because the pool is busy", e);
            try {
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(SseMessage.error("too many requests, please retry later"), MediaType.APPLICATION_JSON));
                emitter.complete();
            } catch (IOException ioException) {
                emitter.completeWithError(ioException);
            }
            return false;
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
        private String conversationSummary;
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

    private record ChatExecutionContext(SessionInfo session, List<Message> messages, ReactAgent agent) {
    }
}
