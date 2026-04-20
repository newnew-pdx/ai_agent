package org.example.service;

import com.alibaba.cloud.ai.dashscope.api.DashScopeApi;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatModel;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatOptions;
import com.alibaba.cloud.ai.graph.agent.ReactAgent;
import com.alibaba.cloud.ai.graph.exception.GraphRunnerException;
import org.example.agent.tool.DateTimeTools;
import org.example.agent.tool.InternalDocsTools;
import org.example.agent.tool.QueryLogsTools;
import org.example.agent.tool.QueryMetricsTools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.chat.messages.SystemMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class ChatService {

    private static final Logger logger = LoggerFactory.getLogger(ChatService.class);

    @Autowired
    private InternalDocsTools internalDocsTools;

    @Autowired
    private DateTimeTools dateTimeTools;

    @Autowired
    private QueryMetricsTools queryMetricsTools;

    @Autowired(required = false)
    private QueryLogsTools queryLogsTools;

    @Autowired
    private ToolCallbackProvider tools;

    @Value("${spring.ai.dashscope.api-key}")
    private String dashScopeApiKey;

    /**
     * 创建 DashScope API 实例
     */
    public DashScopeApi createDashScopeApi() {
        return DashScopeApi.builder()
                .apiKey(dashScopeApiKey)
                .build();
    }

    /**
     * 创建通用 ChatModel。
     * 这里给普通对话和摘要对话共用，避免参数配置分散在多个服务里。
     */
    public DashScopeChatModel createChatModel(DashScopeApi dashScopeApi, double temperature, int maxToken, double topP) {
        return DashScopeChatModel.builder()
                .dashScopeApi(dashScopeApi)
                .defaultOptions(DashScopeChatOptions.builder()
                        .withModel(DashScopeChatModel.DEFAULT_MODEL_NAME)
                        .withTemperature(temperature)
                        .withMaxToken(maxToken)
                        .withTopP(topP)
                        .build())
                .build();
    }

    public DashScopeChatModel createStandardChatModel(DashScopeApi dashScopeApi) {
        return createChatModel(dashScopeApi, 0.7, 2000, 0.9);
    }

    /**
     * 构建主对话的系统提示词。
     * 这里只放稳定角色设定和工具使用约束，不把 session 摘要混进这里。
     */
    public String buildSystemPrompt() {
        return """
                你是一个专业的智能助手，可以获取当前时间、查询内部文档知识库、查询 Prometheus 告警信息，并在需要时查询日志。
                当用户询问时间相关问题时，使用 getCurrentDateTime 工具。
                当用户需要查询公司内部文档、流程、最佳实践或技术指南时，使用 queryInternalDocs 工具。
                当用户需要查询 Prometheus 告警、监控指标或系统告警状态时，使用 queryPrometheusAlerts 工具。
                当用户需要查询腾讯云日志时，请调用对应的 MCP 日志查询能力，默认地域 ap-guangzhou，时间范围可优先考虑近一个月。
                请结合已有对话上下文回答当前问题。
                """;
    }

    public List<Message> buildConversationMessages(String conversationSummary, List<Map<String, String>> history,
                                                   String question) {
        List<Message> messages = new ArrayList<>();
        messages.add(new SystemMessage(buildSystemPrompt()));

        if (conversationSummary != null && !conversationSummary.isBlank()) {
            // 摘要记忆单独作为一条 system message 注入，优先承接被压缩掉的早期上下文
            messages.add(new SystemMessage("""
                    以下是当前会话中较早内容压缩出的长期记忆。
                    回答时请继承其中已经确认的信息，不要无谓重复追问用户。

                    %s
                    """.formatted(conversationSummary.trim())));
        }

        for (Map<String, String> historyMessage : history) {
            String role = historyMessage.get("role");
            String content = historyMessage.get("content");
            if (content == null || content.isEmpty()) {
                continue;
            }

            if ("user".equals(role)) {
                messages.add(new UserMessage(content));
            } else if ("assistant".equals(role)) {
                messages.add(new AssistantMessage(content));
            }
        }

        messages.add(new UserMessage(question));
        return messages;
    }

    public Object[] buildMethodToolsArray() {
        if (queryLogsTools != null) {
            return new Object[]{dateTimeTools, internalDocsTools, queryMetricsTools, queryLogsTools};
        }
        return new Object[]{dateTimeTools, internalDocsTools, queryMetricsTools};
    }

    public ToolCallback[] getToolCallbacks() {
        return tools.getToolCallbacks();
    }

    public void logAvailableTools() {
        ToolCallback[] toolCallbacks = tools.getToolCallbacks();
        logger.info("Available tools:");
        for (ToolCallback toolCallback : toolCallbacks) {
            logger.info(">>> {}", toolCallback.getToolDefinition().name());
        }
    }

    public ReactAgent createReactAgent(DashScopeChatModel chatModel, String systemPrompt) {
        return ReactAgent.builder()
                .name("intelligent_assistant")
                .model(chatModel)
                .systemPrompt(systemPrompt)
                .methodTools(buildMethodToolsArray())
                .tools(getToolCallbacks())
                .build();
    }

    public String executeChat(ReactAgent agent, List<Message> messages) throws GraphRunnerException {
        // 真正发起调用前，messages 已经包含系统提示、摘要记忆、近期原始历史和当前问题
        logger.info("Executing ReactAgent.call(messages)");
        var response = agent.call(messages);
        String answer = response.getText();
        logger.info("ReactAgent chat finished, answer length: {}", answer == null ? 0 : answer.length());
        return answer;
    }
}
