package org.example.service;

import com.alibaba.cloud.ai.dashscope.api.DashScopeApi;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.chat.messages.SystemMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class SessionSummaryService {

    private static final Logger logger = LoggerFactory.getLogger(SessionSummaryService.class);

    // 复用现有的模型创建能力，避免摘要链路再维护一套独立配置
    private final ChatService chatService;

    public SessionSummaryService(ChatService chatService) {
        this.chatService = chatService;
    }

    public String summarize(String existingSummary, List<Map<String, String>> messagesToCompress) {
        if (messagesToCompress == null || messagesToCompress.isEmpty()) {
            return existingSummary == null ? "" : existingSummary.trim();
        }

        try {
            // 摘要模型单独使用更低温度，尽量让长期记忆稳定可复用
            DashScopeApi dashScopeApi = chatService.createDashScopeApi();
            DashScopeChatModel summaryModel = chatService.createChatModel(dashScopeApi, 0.2, 1800, 0.8);

            List<Message> promptMessages = new ArrayList<>();
            promptMessages.add(new SystemMessage(buildSummarySystemPrompt()));
            promptMessages.add(new UserMessage(buildSummaryUserPrompt(existingSummary, messagesToCompress)));

            // 这里要求模型直接返回“更新后的完整摘要”，便于后续反复增量压缩
            String summary = summaryModel.call(new Prompt(promptMessages)).getResult().getOutput().getText();
            if (summary == null || summary.isBlank()) {
                logger.warn("Summary model returned empty content, using fallback summary");
                return buildFallbackSummary(existingSummary, messagesToCompress);
            }

            return summary.trim();
        } catch (Exception e) {
            logger.warn("Failed to update session summary, using fallback summary", e);
            return buildFallbackSummary(existingSummary, messagesToCompress);
        }
    }

    private String buildSummarySystemPrompt() {
        return """
                你是一个会话记忆压缩助手。
                你的任务是把较早的多轮对话压缩成后续对话可继续使用的长期记忆。

                输出要求：
                1. 只保留对后续继续对话真正有价值的信息。
                2. 不要编造，不要补充对话中没有明确出现的信息。
                3. 如果新对话内容推翻了旧结论，应保留最新有效结论。
                4. 输出使用简洁中文，采用固定结构。
                5. 控制在 220 字以内，避免冗长。

                请严格按以下结构输出：
                用户目标:
                - ...
                关键事实:
                - ...
                已完成事项:
                - ...
                待继续跟进:
                - ...
                """;
    }

    private String buildSummaryUserPrompt(String existingSummary, List<Map<String, String>> messagesToCompress) {
        StringBuilder builder = new StringBuilder();
        // 提示词里同时给出旧摘要和待压缩历史，让模型做增量整合而不是重新总结整段会话
        builder.append("以下是当前已有的会话长期记忆，如果为空表示这是第一次总结。\n");
        builder.append(existingSummary == null || existingSummary.isBlank() ? "无\n\n" : existingSummary.trim() + "\n\n");
        builder.append("以下是需要压缩进长期记忆的较早对话：\n");
        builder.append(renderTranscript(messagesToCompress));
        builder.append("\n请输出更新后的完整长期记忆，不要输出解释。");
        return builder.toString();
    }

    private String renderTranscript(List<Map<String, String>> messages) {
        StringBuilder builder = new StringBuilder();
        for (Map<String, String> message : messages) {
            String role = message.getOrDefault("role", "");
            String content = message.getOrDefault("content", "");
            if (content.isBlank()) {
                continue;
            }

            // 摘要模型看到的是标准化后的“用户/助手”转录文本，避免依赖内部结构细节
            String speaker = "assistant".equals(role) ? "助手" : "用户";
            builder.append(speaker).append(": ").append(content.trim()).append("\n");
        }
        return builder.toString();
    }

    private String buildFallbackSummary(String existingSummary, List<Map<String, String>> messagesToCompress) {
        // 模型调用失败时也保留一个最小可用摘要，避免旧信息完全丢失
        List<String> userHighlights = new ArrayList<>();
        List<String> assistantHighlights = new ArrayList<>();
        for (Map<String, String> message : messagesToCompress) {
            String role = message.getOrDefault("role", "");
            String content = normalizeSnippet(message.getOrDefault("content", ""));
            if (content.isBlank()) {
                continue;
            }
            if ("assistant".equals(role)) {
                assistantHighlights.add(content);
            } else {
                userHighlights.add(content);
            }
        }

        StringBuilder builder = new StringBuilder();
        if (existingSummary != null && !existingSummary.isBlank()) {
            builder.append(existingSummary.trim()).append("\n");
        }
        builder.append("用户目标:\n");
        builder.append("- ").append(firstOrDefault(userHighlights, "待补充")).append("\n");
        builder.append("关键事实:\n");
        builder.append("- ").append(firstOrDefault(assistantHighlights, firstOrDefault(userHighlights, "待补充"))).append("\n");
        builder.append("已完成事项:\n");
        builder.append("- 已压缩早期会话内容\n");
        builder.append("待继续跟进:\n");
        builder.append("- 结合最近几轮对话继续推进\n");
        return builder.toString().trim();
    }

    private String normalizeSnippet(String content) {
        String normalized = content == null ? "" : content.replaceAll("\\s+", " ").trim();
        if (normalized.length() <= 80) {
            return normalized;
        }
        return normalized.substring(0, 80) + "...";
    }

    private String firstOrDefault(List<String> values, String defaultValue) {
        return values.isEmpty() ? defaultValue : values.get(0);
    }
}
